"""Cloud-side Player that bridges Robot sensor telemetry to analyzed User streams.

Assumptions:
- One Player instance is shared by all Users connected to the same robot; it spawns when
  the first User joins and stops when the last User leaves or the Robot disconnects.
- Player acts as the WebRTC offerer toward both Robot (sensor, status) and each User
  (processed, status), and re-offers on link failure up to webrtc.max_link_recovery_attempts.
- Outbound Player status messages are published via local ROS 2 on /player/<robot_id>/status
  and fanned out over WebRTC, while incoming peer status is mirrored to /robot/<robot_id>/status.
"""

import asyncio
import functools
import json
from typing import Any

from aiortc import RTCDataChannel, RTCPeerConnection

from cloud_service.cloud_data_types import CloudServiceConfig
from cloud_service.sensor_analyzer import SensorAnalyzer
from common.data_transport.signaling import SignalingClient, SignalingConnection, SignalingMessageType
from common.data_transport.webrtc import AiortcTransport, WebRtcMetricsReporter
from common.helpers import logger
from common.ros_bridge import RosNodeRunner, RosTopicBridge
from common.system_config import SystemConfig


class PlayerSessionManager:
    def __init__(
        self,
        system_config: SystemConfig,
        cloud_config: CloudServiceConfig,
        robot_id: str,
        ros_node_runner: RosNodeRunner | None = None,
    ) -> None:
        self._system_config = system_config
        self._cloud_config = cloud_config
        self._robot_id = robot_id
        self._peer_id = f"player:{robot_id}"
        self._robot_peer_id = f"robot:{robot_id}"
        self._signaling_client = SignalingClient()
        self._transport = AiortcTransport(system_config.webrtc)
        self._metrics_reporter = WebRtcMetricsReporter(
            self._peer_id,
            self._transport,
            report_interval_s=system_config.webrtc.metrics_report_interval_s,
        )
        self._sensor_analyzer = SensorAnalyzer(cloud_config.sensor_analyzer)
        self._connection: SignalingConnection | None = None
        self._peers: dict[str, RTCPeerConnection] = {}
        self._processed_channels: dict[str, RTCDataChannel] = {}
        self._status_channels: dict[str, RTCDataChannel] = {}
        self._recovery_tasks: dict[str, asyncio.Task[None]] = {}
        self._recovery_attempts: dict[str, int] = {}
        self._owns_ros_runner = ros_node_runner is None
        self._ros_runner = ros_node_runner if ros_node_runner is not None else RosNodeRunner()
        self._ros_bridge: RosTopicBridge | None = None

    async def run(self) -> None:
        url = self._system_config.cloud_service.local_signaling_url
        logger.info(f"[{self._peer_id}] Starting player and connecting to {url}")
        if self._owns_ros_runner:
            self._ros_runner.start()
        ros_bridge = RosTopicBridge(self._ros_runner, f"player_{self._robot_id}", self._system_config.ros)
        self._ros_bridge = ros_bridge
        loop = asyncio.get_running_loop()
        ros_bridge.subscribe_diagnostic(
            self._system_config.ros_topics.sensor_topic(self._robot_id),
            loop,
            self._process_sensor_payload,
        )
        ros_bridge.subscribe_diagnostic(
            self._system_config.ros_topics.processed_topic(self._robot_id),
            loop,
            self._fanout_processed,
        )
        ros_bridge.subscribe_json(
            self._cloud_config.ros_topics.player_status_topic(self._robot_id),
            loop,
            self._broadcast_status_text,
        )
        try:
            async with self._signaling_client.connect(url) as connection:
                self._connection = connection
                await connection.send(
                    {
                        "type": SignalingMessageType.REGISTER_PLAYER,
                        "robot_id": self._robot_id,
                    }
                )
                await connection.receive(SignalingMessageType.REGISTERED)
                logger.info(f"[{self._peer_id}] Registered; connecting to {self._robot_peer_id}")
                await self._connect_to_robot(connection)
                await self._listen_signaling(connection)
        finally:
            self._connection = None
            self._cancel_all_recoveries()
            self._metrics_reporter.stop()
            await self._close_all_peers()
            ros_bridge.close()
            self._ros_bridge = None
            if self._owns_ros_runner:
                self._ros_runner.shutdown()
            logger.info(f"[{self._peer_id}] Player stopped")

    async def _connect_to_robot(self, connection: SignalingConnection) -> None:
        await self._close_peer(self._robot_peer_id)
        peer_label = f"{self._peer_id}->{self._robot_peer_id}"
        peer = self._transport.create_peer(
            peer_label,
            on_connected=functools.partial(self._on_peer_connected, self._robot_peer_id),
            on_failed=functools.partial(self._on_peer_failed, self._robot_peer_id),
        )
        self._peers[self._robot_peer_id] = peer

        sensor_label = self._system_config.ros_topics.sensor_topic(self._robot_id)
        status_label = self._system_config.ros_topics.status_topic(self._robot_id)

        self._transport.create_data_channel(
            peer=peer,
            label=sensor_label,
            peer_id=peer_label,
            on_message=lambda payload: self._handle_sensor_message(sensor_label, payload),
        )
        self._transport.create_data_channel(
            peer=peer,
            label=status_label,
            peer_id=peer_label,
            on_open=lambda channel: self._on_status_channel_open(self._robot_peer_id, channel),
            on_message=lambda payload: self._handle_status_message(self._robot_peer_id, status_label, payload),
        )

        offer_sdp = await self._transport.create_offer(peer, peer_label)
        await connection.send(
            {
                "type": SignalingMessageType.OFFER,
                "source_id": self._peer_id,
                "target_id": self._robot_peer_id,
                "robot_id": self._robot_id,
                "sdp": offer_sdp,
            }
        )

    async def _connect_to_user(self, connection: SignalingConnection, user_peer_id: str) -> None:
        await self._close_peer(user_peer_id)
        peer_label = f"{self._peer_id}->{user_peer_id}"
        peer = self._transport.create_peer(
            peer_label,
            on_connected=functools.partial(self._on_peer_connected, user_peer_id),
            on_failed=functools.partial(self._on_peer_failed, user_peer_id),
        )
        self._peers[user_peer_id] = peer

        processed_label = self._system_config.ros_topics.processed_topic(self._robot_id)
        status_label = self._system_config.ros_topics.status_topic(self._robot_id)

        self._transport.create_data_channel(
            peer=peer,
            label=processed_label,
            peer_id=peer_label,
            on_open=lambda channel: self._processed_channels.__setitem__(user_peer_id, channel),
        )
        self._transport.create_data_channel(
            peer=peer,
            label=status_label,
            peer_id=peer_label,
            on_open=lambda channel: self._on_status_channel_open(user_peer_id, channel),
            on_message=lambda payload: self._handle_status_message(user_peer_id, status_label, payload),
        )

        offer_sdp = await self._transport.create_offer(peer, peer_label)
        await connection.send(
            {
                "type": SignalingMessageType.OFFER,
                "source_id": self._peer_id,
                "target_id": user_peer_id,
                "robot_id": self._robot_id,
                "sdp": offer_sdp,
            }
        )

    async def _listen_signaling(self, connection: SignalingConnection) -> None:
        async for message in connection.iter_messages():
            message_type = message.get("type")
            if message_type == SignalingMessageType.ANSWER:
                source_id = message.get("source_id")
                answer_sdp = message.get("sdp")
                if not isinstance(source_id, str) or not isinstance(answer_sdp, str):
                    logger.warning(f"[{self._peer_id}] Ignoring malformed ANSWER: {message}")
                    continue
                peer = self._peers.get(source_id)
                if peer is not None:
                    await self._transport.apply_answer(peer, f"{self._peer_id}->{source_id}", answer_sdp)
            elif message_type == SignalingMessageType.USER_JOINED:
                user_peer_id = message.get("user_peer_id")
                if not isinstance(user_peer_id, str):
                    logger.warning(f"[{self._peer_id}] Ignoring malformed USER_JOINED: {message}")
                    continue
                await self._connect_to_user(connection, user_peer_id)
            elif message_type == SignalingMessageType.PEER_DISCONNECTED:
                source_id = message.get("source_id")
                if not isinstance(source_id, str):
                    logger.warning(f"[{self._peer_id}] Ignoring malformed PEER_DISCONNECTED: {message}")
                    continue
                self._cancel_recovery(source_id)
                await self._close_peer(source_id)
            elif message_type == SignalingMessageType.LINK_FAILED:
                source_id = message.get("source_id")
                if not isinstance(source_id, str):
                    logger.warning(f"[{self._peer_id}] Ignoring malformed LINK_FAILED: {message}")
                    continue
                failed_peer = self._peers.get(source_id)
                if failed_peer is not None:
                    self._on_peer_failed(source_id, failed_peer)
            elif message_type == SignalingMessageType.METRICS_CONTROL:
                self._metrics_reporter.set_enabled(bool(message.get("enabled", False)), connection)

    def _handle_sensor_message(self, sensor_label: str, raw_message: Any) -> None:
        payload_text = str(raw_message)
        logger.info(f"[{self._peer_id}] Received on {sensor_label}: {payload_text}")
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(sensor_label, payload_text)
        else:
            self._process_sensor_payload(payload_text)

    def _process_sensor_payload(self, raw_payload: str) -> None:
        try:
            processed = self._sensor_analyzer.analyze(raw_payload)
        except ValueError as error:
            logger.warning(f"[{self._peer_id}] Dropping malformed sensor payload: {error}")
            return
        encoded = json.dumps(processed)
        processed_label = self._system_config.ros_topics.processed_topic(self._robot_id)
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(processed_label, encoded)
        else:
            self._fanout_processed(encoded)

    def _fanout_processed(self, encoded: str) -> None:
        processed_label = self._system_config.ros_topics.processed_topic(self._robot_id)
        sent_count = 0
        for channel in list(self._processed_channels.values()):
            if channel.readyState == "open":
                channel.send(encoded)
                sent_count += 1
        if sent_count > 0:
            logger.info(f"[{self._peer_id}] Published on {processed_label} to {sent_count} user(s): {encoded}")

    def _on_status_channel_open(self, peer_key: str, channel: RTCDataChannel) -> None:
        self._status_channels[peer_key] = channel
        ready_payload = json.dumps(
            {
                "from": self._peer_id,
                "event": "player_ready",
                "robot_id": self._robot_id,
            }
        )
        if channel.readyState == "open":
            channel.send(ready_payload)
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(
                self._system_config.ros_topics.status_topic(self._robot_id), ready_payload
            )

    def _broadcast_status_text(self, text: str) -> None:
        encoded = json.dumps({"from": self._peer_id, "message": text})
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(self._system_config.ros_topics.status_topic(self._robot_id), encoded)
        sent_count = 0
        for channel in list(self._status_channels.values()):
            if channel.readyState == "open":
                channel.send(encoded)
                sent_count += 1
        if sent_count > 0:
            logger.info(f"[{self._peer_id}] Sent status to {sent_count} peer(s): {encoded}")

    def _handle_status_message(self, source_id: str, status_label: str, raw_message: Any) -> None:
        payload_text = str(raw_message)
        logger.info(f"[{self._peer_id}] Received on {status_label} from {source_id}: {payload_text}")
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(status_label, payload_text)

    def _on_peer_connected(self, peer_key: str, peer: RTCPeerConnection) -> None:
        if self._peers.get(peer_key) is peer:
            self._recovery_attempts.pop(peer_key, None)

    def _on_peer_failed(self, peer_key: str, failed_peer: RTCPeerConnection) -> None:
        if self._peers.get(peer_key) is not failed_peer:
            return
        existing = self._recovery_tasks.get(peer_key)
        if existing is not None and not existing.done():
            return
        task = asyncio.create_task(self._recover_peer(peer_key, failed_peer))
        self._recovery_tasks[peer_key] = task

    async def _recover_peer(self, peer_key: str, failed_peer: RTCPeerConnection) -> None:
        try:
            if self._peers.get(peer_key) is not failed_peer:
                return
            await self._close_peer(peer_key)
            attempt = self._recovery_attempts.get(peer_key, 0) + 1
            max_attempts = self._system_config.webrtc.max_link_recovery_attempts
            if attempt > max_attempts:
                logger.error(f"[{self._peer_id}] Giving up reconnecting {peer_key} after {max_attempts} attempts")
                return
            self._recovery_attempts[peer_key] = attempt
            logger.warning(
                f"[{self._peer_id}] Link to {peer_key} failed; re-offering (attempt {attempt}/{max_attempts})"
            )
            await asyncio.sleep(self._system_config.webrtc.link_recovery_delay_s)
            connection = self._connection
            if connection is None or connection.is_closed:
                return
            if peer_key == self._robot_peer_id:
                await self._connect_to_robot(connection)
            else:
                await self._connect_to_user(connection, peer_key)
        except (asyncio.CancelledError, ConnectionError):
            return
        finally:
            self._recovery_tasks.pop(peer_key, None)

    def _cancel_recovery(self, peer_key: str) -> None:
        self._recovery_attempts.pop(peer_key, None)
        task = self._recovery_tasks.pop(peer_key, None)
        if task is not None and not task.done():
            task.cancel()

    def _cancel_all_recoveries(self) -> None:
        for peer_key in list(self._recovery_tasks):
            self._cancel_recovery(peer_key)
        self._recovery_attempts.clear()

    async def _close_peer(self, peer_key: str) -> None:
        self._processed_channels.pop(peer_key, None)
        self._status_channels.pop(peer_key, None)
        peer = self._peers.pop(peer_key, None)
        if peer is not None:
            await peer.close()
            logger.info(f"[{self._peer_id}] Closed peer connection to {peer_key}")

    async def _close_all_peers(self) -> None:
        for peer_key in list(self._peers):
            await self._close_peer(peer_key)
