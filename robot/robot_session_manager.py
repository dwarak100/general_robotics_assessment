"""Robot edge session manager bridging SimulatedJetBot, local ROS 2, and WebRTC peers.

Assumptions:
- One Robot process runs per robot identity and connects outbound to Cloud over WebSocket
  so edge devices behind NAT do not need inbound listening ports.
- Robot acts as the WebRTC answerer for both Player and User offers; if a link fails, it
  closes the peer and notifies the offerer with LINK_FAILED to trigger a re-offer.
- Losing the cloud WebSocket exits non-zero so Docker restarts the container to reconnect
  (restart: on-failure), while SIGTERM/SIGINT shuts down cleanly with exit code 0.
- turtlesim is launched lazily only while at least one User is connected and is optional
  in headless environments without an X11 display.
"""

import asyncio
import functools
import json
from typing import Any

from aiortc import RTCDataChannel, RTCPeerConnection

from common.data_transport.signaling import SignalingClient, SignalingConnection, SignalingMessageType
from common.data_transport.webrtc import AiortcTransport, WebRtcMetricsReporter
from common.helpers import logger, run_until_either_ends, run_with_graceful_shutdown
from common.ros_bridge import RosNodeRunner, RosTopicBridge
from common.system_config import SystemConfig
from common.system_data_types import RobotCommandType
from robot.robot_data_types import RobotConfig
from robot.simulator import SensorSimulator, SimulatedJetBot, TurtlesimLauncher


class RobotSessionManager:
    def __init__(
        self,
        system_config: SystemConfig,
        robot_config: RobotConfig,
        robot_id_override: str | None = None,
        ros_node_runner: RosNodeRunner | None = None,
    ) -> None:
        self._system_config = system_config
        self._robot_config = robot_config
        self._robot_id = robot_id_override or robot_config.robot_id
        self._peer_id = f"robot:{self._robot_id}"
        self._signaling_client = SignalingClient()
        self._transport = AiortcTransport(system_config.webrtc)
        self._metrics_reporter = WebRtcMetricsReporter(
            self._peer_id,
            self._transport,
            report_interval_s=system_config.webrtc.metrics_report_interval_s,
        )
        self._robot = SimulatedJetBot(robot_config.simulator)
        self._sensor_simulator = SensorSimulator(self._robot, sensor_period_s=robot_config.sensor_period_s)
        self._connection: SignalingConnection | None = None
        self._peers: dict[str, RTCPeerConnection] = {}
        self._sensor_channels: dict[str, RTCDataChannel] = {}
        self._status_channels: dict[str, RTCDataChannel] = {}
        self._connected_users: set[str] = set()
        self._turtlesim_launcher = TurtlesimLauncher()
        self._owns_ros_runner = ros_node_runner is None
        self._ros_runner = ros_node_runner if ros_node_runner is not None else RosNodeRunner()
        self._ros_bridge: RosTopicBridge | None = None

    def run(self) -> None:
        try:
            stopped_cleanly = run_with_graceful_shutdown(self._run_session())
        except ConnectionError as error:
            raise SystemExit(f"{error}; exiting so the container restarts")
        if stopped_cleanly:
            logger.info(f"[{self._robot_id}] Stopped cleanly")
            return
        raise SystemExit("Connection to cloud lost; exiting so the container restarts")

    async def _run_session(self) -> None:
        url = self._system_config.cloud_service.signaling_url
        logger.info(f"[{self._robot_id}] Connecting to cloud at {url}")
        async with self._signaling_client.connect(url) as connection:
            logger.info(f"[{self._robot_id}] WebSocket connected; registering")
            await connection.send(
                {
                    "type": SignalingMessageType.REGISTER_ROBOT,
                    "robot_id": self._robot_id,
                }
            )
            response = await connection.receive_any()
            if response.get("type") == SignalingMessageType.ERROR:
                raise SystemExit(f"[{self._robot_id}] Registration rejected: {response.get('detail')}")
            if response.get("type") != SignalingMessageType.REGISTERED:
                raise ValueError(f"Unexpected registration response: {response}")
            logger.info(f"[{self._robot_id}] Registered with cloud; starting heartbeats and awaiting sessions")
            sensor_label = self._system_config.ros_topics.sensor_topic(self._robot_id)
            command_label = self._system_config.ros_topics.command_topic(self._robot_id)
            if self._owns_ros_runner:
                self._ros_runner.start()
            ros_bridge = RosTopicBridge(self._ros_runner, f"robot_{self._robot_id}", self._system_config.ros)
            self._ros_bridge = ros_bridge
            loop = asyncio.get_running_loop()
            ros_bridge.subscribe_diagnostic(sensor_label, loop, self._broadcast_sensor)
            ros_bridge.subscribe_json(command_label, loop, self._execute_command)
            try:
                self._connection = connection
                await run_until_either_ends(
                    self._heartbeat_loop(connection),
                    self._sensor_simulator.publish_loop(
                        lambda reading: ros_bridge.publish_diagnostic(sensor_label, reading),
                        is_active=lambda: not connection.is_closed,
                    ),
                    self._listen_signaling(connection),
                )
            finally:
                self._connection = None
                self._metrics_reporter.stop()
                await self._close_all_peers()
                ros_bridge.close()
                self._ros_bridge = None
                if self._owns_ros_runner:
                    self._ros_runner.shutdown()

    async def _heartbeat_loop(self, connection: SignalingConnection) -> None:
        while not connection.is_closed:
            await asyncio.sleep(self._robot_config.heartbeat_interval_s)
            if connection.is_closed:
                break
            await connection.send(
                {
                    "type": SignalingMessageType.HEARTBEAT,
                    "robot_id": self._robot_id,
                }
            )
            logger.debug(f"[{self._robot_id}] Heartbeat sent")

    async def _listen_signaling(self, connection: SignalingConnection) -> None:
        async for message in connection.iter_messages():
            message_type = message.get("type")
            if message_type == SignalingMessageType.OFFER:
                source_id = message.get("source_id")
                offer_sdp = message.get("sdp")
                if not isinstance(source_id, str) or not isinstance(offer_sdp, str):
                    logger.warning(f"[{self._robot_id}] Ignoring malformed OFFER: {message}")
                    continue
                await self._handle_offer(connection, source_id, offer_sdp)
            elif message_type == SignalingMessageType.PEER_DISCONNECTED:
                source_id = message.get("source_id")
                if not isinstance(source_id, str):
                    logger.warning(f"[{self._robot_id}] Ignoring malformed PEER_DISCONNECTED: {message}")
                    continue
                await self._close_peer(source_id)
            elif message_type == SignalingMessageType.METRICS_CONTROL:
                self._metrics_reporter.set_enabled(bool(message.get("enabled", False)), connection)
            elif message_type == SignalingMessageType.ERROR:
                logger.error(f"[{self._robot_id}] Cloud error: {message.get('detail')}")
        logger.info(f"[{self._robot_id}] Cloud WebSocket closed")

    async def _handle_offer(self, connection: SignalingConnection, source_id: str, offer_sdp: str) -> None:
        await self._close_peer(source_id)
        peer_label = f"{self._peer_id}<-{source_id}"
        peer = self._transport.create_peer(
            peer_label,
            on_failed=functools.partial(self._on_peer_failed, source_id),
        )
        self._peers[source_id] = peer

        sensor_label = self._system_config.ros_topics.sensor_topic(self._robot_id)
        command_label = self._system_config.ros_topics.command_topic(self._robot_id)
        status_label = self._system_config.ros_topics.status_topic(self._robot_id)

        def on_channel(channel: RTCDataChannel) -> None:
            if channel.label == sensor_label:
                self._sensor_channels[source_id] = channel
            elif channel.label == command_label:
                channel.on("message", lambda payload: self._handle_command(source_id, command_label, payload))
                if source_id.startswith("user:"):
                    self._connected_users.add(source_id)
                    self._turtlesim_launcher.start()
            elif channel.label == status_label:
                self._status_channels[source_id] = channel
                channel.on("message", lambda payload: self._handle_status(source_id, status_label, payload))
            else:
                logger.warning(f"[{peer_label}] Ignoring unexpected channel: {channel.label}")

        self._transport.on_data_channel(peer, peer_label, on_channel)
        answer_sdp = await self._transport.create_answer(peer, peer_label, offer_sdp)
        await connection.send(
            {
                "type": SignalingMessageType.ANSWER,
                "source_id": self._peer_id,
                "target_id": source_id,
                "robot_id": self._robot_id,
                "sdp": answer_sdp,
            }
        )

    def _broadcast_sensor(self, payload: str) -> None:
        sent_count = 0
        for channel in list(self._sensor_channels.values()):
            if channel.readyState == "open":
                channel.send(payload)
                sent_count += 1
        if sent_count > 0:
            sensor_label = self._system_config.ros_topics.sensor_topic(self._robot_id)
            logger.info(f"[{self._robot_id}] Sent on {sensor_label} to {sent_count} peer(s): {payload}")

    def _broadcast_status(self, status_payload: dict[str, Any]) -> None:
        encoded = json.dumps(status_payload)
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(self._system_config.ros_topics.status_topic(self._robot_id), encoded)
        for channel in list(self._status_channels.values()):
            if channel.readyState == "open":
                channel.send(encoded)

    def _handle_command(self, source_id: str, label: str, raw_message: Any) -> None:
        payload_text = str(raw_message)
        logger.info(f"[{self._robot_id}] Received on {label} from {source_id}: {payload_text}")
        if self._ros_bridge is not None:
            self._ros_bridge.publish_json(label, payload_text)
        else:
            self._execute_command(payload_text)

    def _execute_command(self, raw_message: str) -> None:
        try:
            payload = json.loads(raw_message)
            command_name = str(payload["command"]).lower()
            command = RobotCommandType(command_name)
            speed = float(payload.get("speed", 1.0))
            left_speed = float(payload.get("left", 0.0))
            right_speed = float(payload.get("right", 0.0))
        except (ValueError, KeyError, TypeError) as error:
            logger.warning(f"[{self._robot_id}] Ignoring invalid command {raw_message!r}: {error}")
            return

        match command:
            case RobotCommandType.FORWARD:
                self._robot.forward(speed)
            case RobotCommandType.BACKWARD:
                self._robot.backward(speed)
            case RobotCommandType.LEFT:
                self._robot.left(speed)
            case RobotCommandType.RIGHT:
                self._robot.right(speed)
            case RobotCommandType.STOP:
                self._robot.stop()
            case RobotCommandType.SET_MOTORS:
                self._robot.set_motors(left_speed, right_speed)

        state = self._robot.read_sensor_state()
        self._publish_turtlesim_velocity()
        logger.info(f"[{self._robot_id}] Executed {command.value} -> state={state}")
        self._broadcast_status(
            {
                "from": self._peer_id,
                "event": "command_executed",
                "command": command.value,
                "state": state,
            }
        )

    def _publish_turtlesim_velocity(self) -> None:
        if self._ros_bridge is None:
            return
        linear_x, angular_z = self._robot.compute_velocity()
        self._ros_bridge.publish_twist(self._robot_config.ros_topics.turtlesim_cmd_vel, linear_x, angular_z)

    def _handle_status(self, source_id: str, label: str, raw_message: Any) -> None:
        payload_text = str(raw_message)
        logger.info(f"[{self._robot_id}] Received on {label} from {source_id}: {payload_text}")
        if self._ros_bridge is not None:
            self._ros_bridge.publish_diagnostic(label, payload_text)

    def _on_peer_failed(self, source_id: str, failed_peer: RTCPeerConnection) -> None:
        if self._peers.get(source_id) is not failed_peer:
            return
        asyncio.create_task(self._handle_peer_failed(source_id, failed_peer))

    async def _handle_peer_failed(self, source_id: str, failed_peer: RTCPeerConnection) -> None:
        if self._peers.get(source_id) is not failed_peer:
            return
        logger.warning(f"[{self._robot_id}] WebRTC link to {source_id} failed; closing peer and requesting re-offer")
        await self._close_peer(source_id)
        connection = self._connection
        if connection is not None and not connection.is_closed:
            await connection.send(
                {
                    "type": SignalingMessageType.LINK_FAILED,
                    "source_id": self._peer_id,
                    "target_id": source_id,
                    "robot_id": self._robot_id,
                }
            )

    async def _close_peer(self, source_id: str) -> None:
        self._sensor_channels.pop(source_id, None)
        self._status_channels.pop(source_id, None)
        if source_id in self._connected_users:
            self._connected_users.discard(source_id)
            if not self._connected_users:
                await self._turtlesim_launcher.stop()
        peer = self._peers.pop(source_id, None)
        if peer is not None:
            await peer.close()
            logger.info(f"[{self._robot_id}] Closed peer connection to {source_id}")

    async def _close_all_peers(self) -> None:
        self._connected_users.clear()
        await self._turtlesim_launcher.stop()
        for source_id in list(self._peers):
            await self._close_peer(source_id)
