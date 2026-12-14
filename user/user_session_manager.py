"""User session manager exposing local ROS 2 controls and WebRTC peer connections.

Assumptions:
- One User process connects to one Robot at a time; connecting to a new robot cleanly
  closes the previous session first.
- Operators drive the User through container-local ROS 2 Trigger services (/user/list_robots,
  /user/connect/<robot_id>, /user/disconnect) or the target_robot ROS parameter.
- User acts as the WebRTC offerer to Robot (sensor, command, status) and answerer to Player
  (processed, status); a connect request resolves only after Robot's command channel and
  Player's processed and status channels are all open.
- Outbound User status updates are published on /user/status (configured in user_config.yaml)
  to avoid local ROS echo loops with incoming peer status mirrored onto /robot/<robot_id>/status.
"""

import asyncio
import functools
import json
from typing import Any

from aiortc import RTCDataChannel, RTCPeerConnection

from common.data_transport.signaling import SignalingClient, SignalingConnection, SignalingMessageType
from common.data_transport.webrtc import AiortcTransport, WebRtcMetricsReporter
from common.helpers import logger, run_with_graceful_shutdown
from common.ros_bridge import RosNodeRunner, RosTopicBridge, TriggerServiceResult
from common.system_config import SystemConfig
from common.system_data_types import RobotCommandType
from user.user_data_types import UserConfig


class UserSessionManager:
    def __init__(
        self,
        system_config: SystemConfig,
        user_config: UserConfig,
        user_id_override: str | None = None,
        ros_node_runner: RosNodeRunner | None = None,
    ) -> None:
        self._system_config = system_config
        self._user_config = user_config
        self._user_id = user_id_override or user_config.user_id
        self._peer_id = f"user:{self._user_id}"
        self._signaling_client = SignalingClient()
        self._transport = AiortcTransport(system_config.webrtc)
        self._metrics_reporter = WebRtcMetricsReporter(
            self._peer_id,
            self._transport,
            report_interval_s=system_config.webrtc.metrics_report_interval_s,
        )
        self._connection: SignalingConnection | None = None
        self._active_robot_id: str | None = None
        self._control_topics_robot_id: str | None = None
        self._peers: dict[str, RTCPeerConnection] = {}
        self._command_channel: RTCDataChannel | None = None
        self._status_channels: dict[str, RTCDataChannel] = {}
        self._open_connect_channels: set[tuple[str, str]] = set()
        self._recovery_tasks: dict[str, asyncio.Task[None]] = {}
        self._recovery_attempts: dict[str, int] = {}
        self._owns_ros_runner = ros_node_runner is None
        self._ros_runner = ros_node_runner if ros_node_runner is not None else RosNodeRunner()
        self._ros_bridge: RosTopicBridge | None = None
        self._connect_service_robot_ids: set[str] = set()
        self._connect_lock = asyncio.Lock()
        self._pending_robot_list: asyncio.Future[list[dict[str, Any]]] | None = None
        self._pending_connect: asyncio.Future[TriggerServiceResult] | None = None

    def run(self) -> None:
        try:
            stopped_cleanly = run_with_graceful_shutdown(self._run_session())
        except ConnectionError as error:
            raise SystemExit(f"{error}; exiting so the container restarts")
        if stopped_cleanly:
            logger.info(f"[{self._peer_id}] Stopped cleanly")
            return
        raise SystemExit("Connection to cloud lost; exiting so the container restarts")

    async def _run_session(self) -> None:
        url = self._system_config.cloud_service.signaling_url
        logger.info(f"[{self._peer_id}] Connecting to cloud at {url}")
        async with self._signaling_client.connect(url) as connection:
            await self._register_with_cloud(connection)
            self._connection = connection
            self._start_ros_interface()
            await connection.send({"type": SignalingMessageType.LIST_ROBOTS})
            try:
                await self._listen_signaling(connection)
            finally:
                await self._shutdown_session()

    async def _register_with_cloud(self, connection: SignalingConnection) -> None:
        await connection.send(
            {
                "type": SignalingMessageType.REGISTER_USER,
                "user_id": self._user_id,
            }
        )
        response = await connection.receive_any()
        if response.get("type") == SignalingMessageType.ERROR:
            raise SystemExit(f"[{self._peer_id}] Registration rejected: {response.get('detail')}")
        if response.get("type") != SignalingMessageType.REGISTERED:
            raise ValueError(f"Unexpected registration response: {response}")
        logger.info(
            f"[{self._peer_id}] Connected to cloud; ROS 2 services: "
            f"{self._user_config.ros_services.list_robots}, {self._user_config.ros_services.disconnect}"
        )

    def _start_ros_interface(self) -> None:
        if self._owns_ros_runner:
            self._ros_runner.start()
        ros_bridge = RosTopicBridge(self._ros_runner, f"user_{self._user_id}", self._system_config.ros)
        self._ros_bridge = ros_bridge
        loop = asyncio.get_running_loop()
        ros_bridge.register_trigger_service(
            self._user_config.ros_services.list_robots,
            loop,
            self._handle_list_robots_service,
        )
        ros_bridge.register_trigger_service(
            self._user_config.ros_services.disconnect,
            loop,
            self._handle_disconnect_service,
        )
        ros_bridge.register_string_parameter_handler(
            self._user_config.ros_parameters.target_robot,
            loop,
            self._handle_target_robot_param,
        )

    async def _shutdown_session(self) -> None:
        self._cancel_all_recoveries()
        self._metrics_reporter.stop()
        self._teardown_robot_topics(self._active_robot_id)
        self._active_robot_id = None
        self._open_connect_channels.clear()
        await self._close_all_peers()
        if self._ros_bridge is not None:
            self._ros_bridge.close()
            self._ros_bridge = None
        self._connect_service_robot_ids.clear()
        self._connection = None
        if self._owns_ros_runner:
            self._ros_runner.shutdown()

    async def _listen_signaling(self, connection: SignalingConnection) -> None:
        async for message in connection.iter_messages():
            await self._dispatch_signaling_message(connection, message)
        logger.info(f"[{self._peer_id}] Cloud WebSocket closed")

    async def _dispatch_signaling_message(
        self,
        connection: SignalingConnection,
        message: dict[str, Any],
    ) -> None:
        message_type = message.get("type")
        if message_type == SignalingMessageType.ROBOT_LIST:
            robots = message.get("robots", [])
            if isinstance(robots, list):
                self._handle_robot_list(robots)
        elif message_type == SignalingMessageType.SESSION_READY:
            robot_id = message.get("robot_id")
            robot_peer_id = message.get("robot_peer_id")
            if not isinstance(robot_id, str) or not isinstance(robot_peer_id, str):
                logger.warning(f"[{self._peer_id}] Ignoring malformed SESSION_READY: {message}")
                return
            await self._connect_to_robot(connection, robot_id, robot_peer_id)
        elif message_type == SignalingMessageType.OFFER:
            source_id = message.get("source_id")
            robot_id = message.get("robot_id")
            offer_sdp = message.get("sdp")
            if not isinstance(source_id, str) or not isinstance(robot_id, str) or not isinstance(offer_sdp, str):
                logger.warning(f"[{self._peer_id}] Ignoring malformed OFFER: {message}")
                return
            await self._handle_offer(connection, source_id, robot_id, offer_sdp)
        elif message_type == SignalingMessageType.ANSWER:
            source_id = message.get("source_id")
            answer_sdp = message.get("sdp")
            if not isinstance(source_id, str) or not isinstance(answer_sdp, str):
                logger.warning(f"[{self._peer_id}] Ignoring malformed ANSWER: {message}")
                return
            await self._handle_answer(source_id, answer_sdp)
        elif message_type == SignalingMessageType.PEER_DISCONNECTED:
            source_id = message.get("source_id")
            if not isinstance(source_id, str):
                logger.warning(f"[{self._peer_id}] Ignoring malformed PEER_DISCONNECTED: {message}")
                return
            self._cancel_recovery(source_id)
            await self._close_peer(source_id)
        elif message_type == SignalingMessageType.LINK_FAILED:
            source_id = message.get("source_id")
            if not isinstance(source_id, str):
                logger.warning(f"[{self._peer_id}] Ignoring malformed LINK_FAILED: {message}")
                return
            failed_peer = self._peers.get(source_id)
            if failed_peer is not None:
                self._on_peer_failed(source_id, failed_peer)
        elif message_type == SignalingMessageType.METRICS_CONTROL:
            self._metrics_reporter.set_enabled(bool(message.get("enabled", False)), connection)
        elif message_type == SignalingMessageType.ERROR:
            self._handle_cloud_error(str(message.get("detail", "Unknown cloud error")))

    async def _handle_answer(self, source_id: str, answer_sdp: str) -> None:
        peer = self._peers.get(source_id)
        if peer is not None:
            await self._transport.apply_answer(peer, f"{self._peer_id}->{source_id}", answer_sdp)

    def _handle_cloud_error(self, detail: str) -> None:
        logger.error(f"[{self._peer_id}] Cloud error: {detail}")
        if self._pending_connect is not None and not self._pending_connect.done():
            self._pending_connect.set_result(TriggerServiceResult(success=False, message=detail))

    def _handle_robot_list(self, robots: list[dict[str, Any]]) -> None:
        self._sync_connect_services(robots)
        self._display_robot_list(robots)
        if self._pending_robot_list is not None and not self._pending_robot_list.done():
            self._pending_robot_list.set_result(robots)

    def _sync_connect_services(self, robots: list[dict[str, Any]]) -> None:
        if self._ros_bridge is None:
            return
        online_robot_ids = {str(item["robot_id"]) for item in robots}
        loop = asyncio.get_running_loop()
        for robot_id in sorted(online_robot_ids - self._connect_service_robot_ids):
            service_name = self._user_config.ros_services.connect_service(robot_id)

            async def handle_connect(target_robot_id: str = robot_id) -> TriggerServiceResult:
                return await self._handle_connect_service(target_robot_id)

            self._ros_bridge.register_trigger_service(service_name, loop, handle_connect)
            self._connect_service_robot_ids.add(robot_id)
        for stale_robot_id in sorted(self._connect_service_robot_ids - online_robot_ids):
            self._ros_bridge.unregister_service(self._user_config.ros_services.connect_service(stale_robot_id))
            self._connect_service_robot_ids.discard(stale_robot_id)

    async def _handle_list_robots_service(self) -> TriggerServiceResult:
        if self._connection is None:
            return TriggerServiceResult(success=False, message="Not connected to cloud service")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[list[dict[str, Any]]] = loop.create_future()
        self._pending_robot_list = future
        await self._connection.send({"type": SignalingMessageType.LIST_ROBOTS})
        timeout_s = self._user_config.list_robots_timeout_s
        try:
            robots = await asyncio.wait_for(future, timeout=timeout_s)
        except TimeoutError:
            return TriggerServiceResult(
                success=False,
                message=f"Timed out waiting for robot list after {timeout_s:.0f}s",
            )
        finally:
            self._pending_robot_list = None
        return TriggerServiceResult(success=True, message=json.dumps(robots))

    async def _handle_connect_service(self, robot_id: str) -> TriggerServiceResult:
        async with self._connect_lock:
            if self._connection is None:
                return TriggerServiceResult(success=False, message="Not connected to cloud service")
            if self._active_robot_id is not None:
                await self._disconnect_active_robot()
            self._open_connect_channels.clear()
            loop = asyncio.get_running_loop()
            connect_future: asyncio.Future[TriggerServiceResult] = loop.create_future()
            self._pending_connect = connect_future
            await self._connection.send({"type": SignalingMessageType.CONNECT_ROBOT, "robot_id": robot_id})
            timeout_s = self._user_config.connect_timeout_s
            try:
                return await asyncio.wait_for(connect_future, timeout=timeout_s)
            except TimeoutError:
                await self._disconnect_active_robot()
                return TriggerServiceResult(
                    success=False,
                    message=f"Timed out connecting to {robot_id} after {timeout_s:.0f}s",
                )
            finally:
                self._pending_connect = None

    async def _handle_disconnect_service(self) -> TriggerServiceResult:
        async with self._connect_lock:
            if self._active_robot_id is None:
                return TriggerServiceResult(success=True, message="Not connected to any robot")
            disconnected_robot_id = await self._disconnect_active_robot()
            return TriggerServiceResult(success=True, message=f"Disconnected from {disconnected_robot_id}")

    async def _handle_target_robot_param(self, robot_id: str) -> TriggerServiceResult:
        target = robot_id.strip()
        if not target:
            return await self._handle_disconnect_service()
        return await self._handle_connect_service(target)

    async def _disconnect_active_robot(self) -> str:
        self._cancel_all_recoveries()
        robot_id = self._active_robot_id or ""
        self._active_robot_id = None
        self._open_connect_channels.clear()
        self._teardown_robot_topics(robot_id or None)
        if self._connection is not None and robot_id:
            await self._connection.send({"type": SignalingMessageType.DISCONNECT_ROBOT, "robot_id": robot_id})
        await self._close_all_peers()
        return robot_id

    async def _connect_to_robot(
        self,
        connection: SignalingConnection,
        robot_id: str,
        robot_peer_id: str,
    ) -> None:
        await self._close_peer_transport(robot_peer_id)
        self._active_robot_id = robot_id
        peer_label = f"{self._peer_id}->{robot_peer_id}"
        peer = self._transport.create_peer(
            peer_label,
            on_connected=functools.partial(self._on_peer_connected, robot_peer_id),
            on_failed=functools.partial(self._on_peer_failed, robot_peer_id),
        )
        self._peers[robot_peer_id] = peer
        self._attach_robot_channels(peer, peer_label, robot_id, robot_peer_id)
        offer_sdp = await self._transport.create_offer(peer, peer_label)
        await connection.send(
            {
                "type": SignalingMessageType.OFFER,
                "source_id": self._peer_id,
                "target_id": robot_peer_id,
                "robot_id": robot_id,
                "sdp": offer_sdp,
            }
        )

    def _attach_robot_channels(
        self,
        peer: RTCPeerConnection,
        peer_label: str,
        robot_id: str,
        robot_peer_id: str,
    ) -> None:
        sensor_label = self._system_config.ros_topics.sensor_topic(robot_id)
        command_label = self._system_config.ros_topics.command_topic(robot_id)
        status_label = self._system_config.ros_topics.status_topic(robot_id)

        self._transport.create_data_channel(
            peer=peer,
            label=sensor_label,
            peer_id=peer_label,
            on_message=lambda payload: self._handle_incoming_topic(robot_peer_id, sensor_label, payload),
        )
        self._transport.create_data_channel(
            peer=peer,
            label=command_label,
            peer_id=peer_label,
            on_open=lambda channel: self._on_command_channel_open(robot_id, channel),
        )
        self._transport.create_data_channel(
            peer=peer,
            label=status_label,
            peer_id=peer_label,
            on_open=lambda channel: self._status_channels.__setitem__(robot_peer_id, channel),
            on_message=lambda payload: self._handle_incoming_topic(robot_peer_id, status_label, payload),
        )

    def _on_command_channel_open(self, robot_id: str, channel: RTCDataChannel) -> None:
        self._command_channel = channel
        self._setup_control_topics(robot_id)
        self._mark_connect_channel_open(robot_id, f"robot:{robot_id}", channel.label)

    def _mark_connect_channel_open(self, robot_id: str, peer_key: str, channel_label: str) -> None:
        self._open_connect_channels.add((peer_key, channel_label))
        self._maybe_complete_connect(robot_id)

    def _required_connect_channels(self, robot_id: str) -> set[tuple[str, str]]:
        topics = self._system_config.ros_topics
        return {
            (f"robot:{robot_id}", topics.command_topic(robot_id)),
            (f"player:{robot_id}", topics.processed_topic(robot_id)),
            (f"player:{robot_id}", topics.status_topic(robot_id)),
        }

    def _maybe_complete_connect(self, robot_id: str) -> None:
        if self._active_robot_id != robot_id:
            return
        if self._pending_connect is None or self._pending_connect.done():
            return
        if not self._required_connect_channels(robot_id).issubset(self._open_connect_channels):
            return
        command_topic = self._system_config.ros_topics.command_topic(robot_id)
        self._pending_connect.set_result(
            TriggerServiceResult(
                success=True,
                message=(
                    f"Connected to {robot_id}; active control topics: "
                    f"/{command_topic}, {self._user_config.ros_topics.cmd_vel}, "
                    f"{self._user_config.ros_topics.status}"
                ),
            )
        )

    def _setup_control_topics(self, robot_id: str) -> None:
        if self._ros_bridge is None:
            return
        self._teardown_robot_topics()
        loop = asyncio.get_running_loop()
        command_topic = self._system_config.ros_topics.command_topic(robot_id)

        def on_local_command(encoded: str) -> None:
            self._forward_command_to_webrtc(robot_id, encoded)

        self._ros_bridge.subscribe_json(command_topic, loop, on_local_command)
        self._ros_bridge.subscribe_twist(self._user_config.ros_topics.cmd_vel, loop, self._handle_twist_command)
        self._ros_bridge.subscribe_json(self._user_config.ros_topics.status, loop, self._send_status)
        self._control_topics_robot_id = robot_id

    def _teardown_robot_topics(self, robot_id: str | None = None) -> None:
        target_robot_id = robot_id or self._control_topics_robot_id
        self._control_topics_robot_id = None
        if self._ros_bridge is None or target_robot_id is None:
            return
        topics = self._system_config.ros_topics
        self._ros_bridge.unsubscribe(topics.command_topic(target_robot_id))
        self._ros_bridge.unsubscribe(self._user_config.ros_topics.cmd_vel)
        self._ros_bridge.unsubscribe(self._user_config.ros_topics.status)
        self._ros_bridge.unpublish(topics.sensor_topic(target_robot_id))
        self._ros_bridge.unpublish(topics.processed_topic(target_robot_id))
        self._ros_bridge.unpublish(topics.status_topic(target_robot_id))

    async def _handle_offer(
        self,
        connection: SignalingConnection,
        source_id: str,
        robot_id: str,
        offer_sdp: str,
    ) -> None:
        await self._close_peer_transport(source_id)
        peer_label = f"{self._peer_id}<-{source_id}"
        peer = self._transport.create_peer(
            peer_label,
            on_connected=functools.partial(self._on_peer_connected, source_id),
            on_failed=functools.partial(self._on_peer_failed, source_id),
        )
        self._peers[source_id] = peer
        processed_label = self._system_config.ros_topics.processed_topic(robot_id)
        status_label = self._system_config.ros_topics.status_topic(robot_id)

        def on_channel(channel: RTCDataChannel) -> None:
            self._attach_incoming_channel(channel, peer_label, source_id, robot_id, processed_label, status_label)

        self._transport.on_data_channel(peer, peer_label, on_channel)
        answer_sdp = await self._transport.create_answer(peer, peer_label, offer_sdp)
        await connection.send(
            {
                "type": SignalingMessageType.ANSWER,
                "source_id": self._peer_id,
                "target_id": source_id,
                "robot_id": robot_id,
                "sdp": answer_sdp,
            }
        )

    def _attach_incoming_channel(
        self,
        channel: RTCDataChannel,
        peer_label: str,
        source_id: str,
        robot_id: str,
        processed_label: str,
        status_label: str,
    ) -> None:
        if channel.label == processed_label:
            channel.on(
                "message",
                lambda payload: self._handle_incoming_topic(source_id, processed_label, payload),
            )
            self._track_incoming_channel_ready(robot_id, source_id, channel)
        elif channel.label == status_label:
            self._status_channels[source_id] = channel
            channel.on(
                "message",
                lambda payload: self._handle_incoming_topic(source_id, status_label, payload),
            )
            self._track_incoming_channel_ready(robot_id, source_id, channel)
        else:
            logger.warning(f"[{peer_label}] Ignoring unexpected channel: {channel.label}")

    def _track_incoming_channel_ready(self, robot_id: str, source_id: str, channel: RTCDataChannel) -> None:
        if channel.readyState == "open":
            self._mark_connect_channel_open(robot_id, source_id, channel.label)
            return
        channel.on("open", lambda: self._mark_connect_channel_open(robot_id, source_id, channel.label))

    def _handle_incoming_topic(self, source_id: str, label: str, raw_message: Any) -> None:
        if self._active_robot_id is None:
            return
        payload_text = str(raw_message)
        logger.info(f"[{self._peer_id}] Received on {label} (from {source_id}): {payload_text}")
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(label, payload_text)

    def _handle_twist_command(self, linear_x: float, angular_z: float) -> None:
        if self._active_robot_id is None:
            return
        if linear_x == 0.0 and angular_z == 0.0:
            payload: dict[str, Any] = {"command": RobotCommandType.STOP}
        else:
            payload = {
                "command": RobotCommandType.SET_MOTORS,
                "left": max(-1.0, min(1.0, linear_x - angular_z)),
                "right": max(-1.0, min(1.0, linear_x + angular_z)),
            }
        self._forward_command_to_webrtc(self._active_robot_id, json.dumps(payload))

    def _forward_command_to_webrtc(self, robot_id: str, encoded: str) -> None:
        if robot_id != self._active_robot_id:
            return
        channel = self._command_channel
        if channel is None or channel.readyState != "open":
            logger.warning(f"[{self._peer_id}] Command channel for {robot_id} is not open")
            return
        channel.send(encoded)
        logger.info(f"[{self._peer_id}] Sent on {channel.label}: {encoded}")

    def _send_status(self, text: str) -> None:
        payload = json.dumps({"from": self._peer_id, "message": text})
        if self._ros_bridge is not None and self._active_robot_id is not None:
            self._ros_bridge.publish_diagnostic(
                self._system_config.ros_topics.status_topic(self._active_robot_id),
                payload,
            )
        sent_count = 0
        for channel in list(self._status_channels.values()):
            if channel.readyState == "open":
                channel.send(payload)
                sent_count += 1
        if sent_count > 0:
            logger.info(f"[{self._peer_id}] Sent status to {sent_count} peer(s): {payload}")

    def _display_robot_list(self, robots: list[dict[str, Any]]) -> None:
        if not robots:
            logger.info(f"[{self._peer_id}] Online robots: none")
            return
        formatted = ", ".join(
            f"{item['robot_id']} (status={item['status']}, player={'yes' if item['has_player'] else 'no'})"
            for item in robots
        )
        logger.info(f"[{self._peer_id}] Online robots: {formatted}")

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
            robot_id = self._active_robot_id
            await self._close_peer_transport(peer_key)
            connection = self._connection
            if robot_id is None or connection is None or connection.is_closed:
                return
            if peer_key == f"player:{robot_id}":
                logger.warning(f"[{self._peer_id}] Link to {peer_key} failed; requesting re-offer from Player")
                await connection.send(
                    {
                        "type": SignalingMessageType.LINK_FAILED,
                        "source_id": self._peer_id,
                        "target_id": peer_key,
                        "robot_id": robot_id,
                    }
                )
                return
            if peer_key != f"robot:{robot_id}":
                return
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
            if self._active_robot_id != robot_id or self._connection is None or self._connection.is_closed:
                return
            await self._connect_to_robot(self._connection, robot_id, peer_key)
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

    async def _close_peer_transport(self, peer_key: str) -> None:
        if self._active_robot_id is not None and peer_key == f"robot:{self._active_robot_id}":
            self._command_channel = None
        self._status_channels.pop(peer_key, None)
        self._open_connect_channels = {item for item in self._open_connect_channels if item[0] != peer_key}
        peer = self._peers.pop(peer_key, None)
        if peer is not None:
            await peer.close()
            logger.info(f"[{self._peer_id}] Closed peer connection to {peer_key}")

    async def _close_peer(self, peer_key: str) -> None:
        if self._active_robot_id is not None and peer_key == f"robot:{self._active_robot_id}":
            robot_id = self._active_robot_id
            self._command_channel = None
            self._active_robot_id = None
            self._teardown_robot_topics(robot_id)
        await self._close_peer_transport(peer_key)

    async def _close_all_peers(self) -> None:
        self._command_channel = None
        for peer_key in list(self._peers):
            await self._close_peer(peer_key)
