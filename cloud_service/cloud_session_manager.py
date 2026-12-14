"""Cloud signaling server, robot registry, heartbeat watchdog, and Player lifecycle manager.

Assumptions:
- Robot and session state are held in memory; a cloud restart drops active sessions and
  edge containers reconnect automatically.
- WebSocket signaling uses plain ws:// without authentication on a trusted local network;
  production deployments should terminate TLS (wss://) and authenticate peer tokens.
- Each Player spawns on demand when the first User connects to a robot and runs as an
  in-process asyncio.Task using the same WebSocket protocol as external peers, so moving
  Players to separate processes or containers requires no protocol change.
- Admission control caps concurrent Players via player.max_players to protect host memory
  and CPU on a single cloud node.
"""

import asyncio
import functools
import time
from typing import Any

from cloud_service.cloud_data_types import CloudServiceConfig, RobotRegistryEntry
from cloud_service.player_session_manager import PlayerSessionManager
from common.data_transport.signaling import SIGNALING_PATH, SignalingConnection, SignalingMessageType, SignalingServer
from common.helpers import logger
from common.ros_bridge import RosNodeRunner
from common.system_config import SystemConfig
from common.system_data_types import RobotStatus, RobotSummary


class CloudSessionManager:
    def __init__(
        self,
        system_config: SystemConfig,
        cloud_config: CloudServiceConfig,
        ros_node_runner: RosNodeRunner | None = None,
    ) -> None:
        self._system_config = system_config
        self._cloud_config = cloud_config
        self._server = SignalingServer(
            host=system_config.cloud_service.listen_host,
            port=system_config.cloud_service.port,
            path=SIGNALING_PATH,
            on_connection=self._serve_client,
            on_start=self._start_heartbeat_watchdog,
            on_shutdown=self._shutdown_cloud,
            heartbeat_s=cloud_config.heartbeat.ws_heartbeat_s,
        )
        self._connections: dict[str, SignalingConnection] = {}
        self._robots: dict[str, RobotRegistryEntry] = {}
        self._player_tasks: dict[str, asyncio.Task[None]] = {}
        self._player_ready_events: dict[str, asyncio.Event] = {}
        self._robot_users: dict[str, set[str]] = {}
        self._user_robots: dict[str, set[str]] = {}
        self._monitors: set[SignalingConnection] = set()
        self._latest_metrics: dict[str, list[dict[str, Any]]] = {}
        self._heartbeat_watchdog_task: asyncio.Task[None] | None = None
        self._owns_ros_runner = ros_node_runner is None
        self._ros_runner = ros_node_runner if ros_node_runner is not None else RosNodeRunner()

    def run(self) -> None:
        self._ros_runner.start()
        try:
            self._server.run()
        finally:
            if self._owns_ros_runner:
                self._ros_runner.shutdown()

    async def start(self) -> int:
        if self._owns_ros_runner:
            self._ros_runner.start()
        return await self._server.start()

    async def stop(self) -> None:
        await self._server.stop()

    async def _serve_client(self, connection: SignalingConnection) -> None:
        logger.info(f"WebSocket connected from {connection.remote}")
        try:
            first_message = await connection.receive_any()
        except (ConnectionError, ValueError) as error:
            logger.warning(f"Closing connection from {connection.remote}: {error}")
            return

        message_type = first_message.get("type")
        if message_type == SignalingMessageType.REGISTER_ROBOT:
            robot_id = await self._require_field(connection, first_message, "robot_id")
            if robot_id is not None:
                await self._serve_robot(connection, robot_id)
        elif message_type == SignalingMessageType.REGISTER_USER:
            user_id = await self._require_field(connection, first_message, "user_id")
            if user_id is not None:
                await self._serve_user(connection, user_id)
        elif message_type == SignalingMessageType.REGISTER_PLAYER:
            robot_id = await self._require_field(connection, first_message, "robot_id")
            if robot_id is not None:
                await self._serve_player(connection, robot_id)
        elif message_type == SignalingMessageType.REGISTER_MONITOR:
            await self._serve_monitor(connection)
        else:
            await self._send_error(connection, f"Unknown registration message type: {message_type}")

    async def _serve_robot(self, connection: SignalingConnection, robot_id: str) -> None:
        if robot_id in self._robots:
            await self._send_error(connection, f"Robot '{robot_id}' is already registered")
            return
        peer_id = f"robot:{robot_id}"
        self._connections[peer_id] = connection
        self._robots[robot_id] = RobotRegistryEntry(
            robot_id=robot_id,
            peer_id=peer_id,
            status=RobotStatus.ONLINE,
            last_heartbeat_at=time.monotonic(),
        )
        self._robot_users.setdefault(robot_id, set())
        await connection.send({"type": SignalingMessageType.REGISTERED, "robot_id": robot_id})
        if self._monitors:
            await connection.send({"type": SignalingMessageType.METRICS_CONTROL, "enabled": True})
        await self._broadcast_robot_list()
        logger.info(f"[{robot_id}] Robot registered (online robots: {len(self._robots)})")
        try:
            async for message in connection.iter_messages():
                await self._handle_robot_message(robot_id, message)
        finally:
            await self._cleanup_robot(robot_id, peer_id, connection)

    async def _serve_user(self, connection: SignalingConnection, user_id: str) -> None:
        peer_id = f"user:{user_id}"
        if peer_id in self._connections:
            await self._send_error(connection, f"User '{user_id}' is already connected")
            return
        self._connections[peer_id] = connection
        self._user_robots[peer_id] = set()
        await connection.send({"type": SignalingMessageType.REGISTERED, "user_id": user_id})
        if self._monitors:
            await connection.send({"type": SignalingMessageType.METRICS_CONTROL, "enabled": True})
        logger.info(f"[{peer_id}] User registered")
        try:
            async for message in connection.iter_messages():
                await self._handle_user_message(peer_id, connection, message)
        finally:
            await self._cleanup_user(peer_id, connection)

    async def _serve_player(self, connection: SignalingConnection, robot_id: str) -> None:
        peer_id = f"player:{robot_id}"
        self._connections[peer_id] = connection
        await connection.send({"type": SignalingMessageType.REGISTERED, "robot_id": robot_id})
        if self._monitors:
            await connection.send({"type": SignalingMessageType.METRICS_CONTROL, "enabled": True})
        ready_event = self._player_ready_events.get(robot_id)
        if ready_event is not None:
            ready_event.set()
        logger.info(f"[{peer_id}] Player registered with signaling server")
        try:
            async for message in connection.iter_messages():
                if message.get("type") == SignalingMessageType.METRICS_REPORT:
                    await self._handle_metrics_report(peer_id, message)
                else:
                    await self._relay_signaling(message)
        finally:
            if self._connections.get(peer_id) is connection:
                self._connections.pop(peer_id, None)
            await self._drop_reporter_metrics(peer_id)
            logger.info(f"[{peer_id}] Player WebSocket closed")

    async def _handle_robot_message(self, robot_id: str, message: dict[str, Any]) -> None:
        message_type = message.get("type")
        if message_type == SignalingMessageType.HEARTBEAT:
            entry = self._robots.get(robot_id)
            if entry is not None:
                entry.last_heartbeat_at = time.monotonic()
            logger.debug(f"[{robot_id}] Heartbeat received")
        elif message_type == SignalingMessageType.METRICS_REPORT:
            await self._handle_metrics_report(f"robot:{robot_id}", message)
        elif message_type in {
            SignalingMessageType.OFFER,
            SignalingMessageType.ANSWER,
            SignalingMessageType.LINK_FAILED,
        }:
            await self._relay_signaling(message)

    async def _handle_user_message(
        self,
        user_peer_id: str,
        connection: SignalingConnection,
        message: dict[str, Any],
    ) -> None:
        message_type = message.get("type")
        if message_type == SignalingMessageType.LIST_ROBOTS:
            summaries = self._build_robot_summaries()
            await connection.send({"type": SignalingMessageType.ROBOT_LIST, "robots": summaries})
        elif message_type == SignalingMessageType.CONNECT_ROBOT:
            robot_id = await self._require_field(connection, message, "robot_id")
            if robot_id is not None:
                await self._connect_user_to_robot(user_peer_id, connection, robot_id)
        elif message_type == SignalingMessageType.DISCONNECT_ROBOT:
            robot_id = await self._require_field(connection, message, "robot_id")
            if robot_id is not None:
                await self._disconnect_user_from_robot(user_peer_id, robot_id)
        elif message_type == SignalingMessageType.METRICS_REPORT:
            await self._handle_metrics_report(user_peer_id, message)
        elif message_type in {
            SignalingMessageType.OFFER,
            SignalingMessageType.ANSWER,
            SignalingMessageType.LINK_FAILED,
        }:
            await self._relay_signaling(message)

    async def _connect_user_to_robot(
        self,
        user_peer_id: str,
        user_connection: SignalingConnection,
        robot_id: str,
    ) -> None:
        if robot_id not in self._robots:
            await self._send_error(user_connection, f"Robot '{robot_id}' is not connected")
            return
        try:
            await self._ensure_player_running(robot_id)
        except RuntimeError as error:
            await self._send_error(user_connection, str(error))
            return

        player_peer_id = f"player:{robot_id}"
        player_connection = self._connections.get(player_peer_id)
        if player_connection is None:
            await self._send_error(user_connection, f"Player for '{robot_id}' is unavailable")
            return

        self._robot_users.setdefault(robot_id, set()).add(user_peer_id)
        self._user_robots.setdefault(user_peer_id, set()).add(robot_id)

        await player_connection.send(
            {
                "type": SignalingMessageType.USER_JOINED,
                "user_peer_id": user_peer_id,
                "robot_id": robot_id,
            }
        )
        await user_connection.send(
            {
                "type": SignalingMessageType.SESSION_READY,
                "robot_id": robot_id,
                "player_peer_id": player_peer_id,
                "robot_peer_id": f"robot:{robot_id}",
            }
        )
        logger.info(f"[{user_peer_id}] Session started with robot '{robot_id}' and '{player_peer_id}'")

    async def _ensure_player_running(self, robot_id: str) -> None:
        ready_timeout_s = self._cloud_config.player.ready_timeout_s
        existing_task = self._player_tasks.get(robot_id)
        if existing_task is not None and not existing_task.done():
            ready_event = self._player_ready_events.get(robot_id)
            if ready_event is not None:
                await self._await_player_ready(
                    robot_id, existing_task, ready_event, ready_timeout_s, stop_on_fail=False
                )
            return

        active_count = sum(1 for task in self._player_tasks.values() if not task.done())
        if active_count >= self._cloud_config.player.max_players:
            raise RuntimeError(f"Max players limit ({self._cloud_config.player.max_players}) reached")

        self._ros_runner.start()
        ready_event = asyncio.Event()
        self._player_ready_events[robot_id] = ready_event
        player = PlayerSessionManager(
            system_config=self._system_config,
            cloud_config=self._cloud_config,
            robot_id=robot_id,
            ros_node_runner=self._ros_runner,
        )
        task = asyncio.create_task(player.run())
        self._player_tasks[robot_id] = task
        task.add_done_callback(functools.partial(self._on_player_task_done, robot_id))
        logger.info(f"[cloud_service] Spawned player task for '{robot_id}' (active players: {active_count + 1})")
        await self._await_player_ready(robot_id, task, ready_event, ready_timeout_s, stop_on_fail=True)

    async def _await_player_ready(
        self,
        robot_id: str,
        task: asyncio.Task[None],
        ready_event: asyncio.Event,
        ready_timeout_s: float,
        stop_on_fail: bool,
    ) -> None:
        ready_waiter = asyncio.create_task(ready_event.wait())
        _, pending = await asyncio.wait(
            [ready_waiter, task],
            timeout=ready_timeout_s,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for pending_task in pending:
            if pending_task is ready_waiter:
                pending_task.cancel()
                await asyncio.gather(pending_task, return_exceptions=True)
        if not ready_event.is_set():
            if stop_on_fail:
                await self._stop_player(robot_id)
            raise RuntimeError(f"Player for '{robot_id}' failed to start within {ready_timeout_s:.0f}s")

    def _on_player_task_done(self, robot_id: str, finished_task: asyncio.Task[None]) -> None:
        if self._player_tasks.get(robot_id) is finished_task:
            self._player_tasks.pop(robot_id, None)
            self._player_ready_events.pop(robot_id, None)
        if not finished_task.cancelled():
            error = finished_task.exception()
            if error is not None:
                logger.error(f"[cloud_service] Player task for '{robot_id}' exited with error: {error}")

    def _is_player_running(self, robot_id: str) -> bool:
        task = self._player_tasks.get(robot_id)
        return task is not None and not task.done()

    def _build_robot_summaries(self) -> list[dict[str, Any]]:
        return [
            RobotSummary(
                robot_id=entry.robot_id,
                status=entry.status,
                has_player=self._is_player_running(entry.robot_id),
            ).model_dump()
            for entry in self._robots.values()
        ]

    async def _broadcast_robot_list(self) -> None:
        payload = {"type": SignalingMessageType.ROBOT_LIST, "robots": self._build_robot_summaries()}
        for peer_id, connection in list(self._connections.items()):
            if not peer_id.startswith("user:"):
                continue
            try:
                await connection.send(payload)
            except ConnectionError:
                pass

    async def _require_field(
        self,
        connection: SignalingConnection,
        message: dict[str, Any],
        field_name: str,
    ) -> str | None:
        raw_value = message.get(field_name)
        if not isinstance(raw_value, str) or not raw_value.strip():
            await self._send_error(connection, f"Missing required field '{field_name}'")
            return None
        return raw_value

    async def _relay_signaling(self, message: dict[str, Any]) -> None:
        target_id = str(message.get("target_id", ""))
        target = self._connections.get(target_id)
        if target is None:
            logger.warning(f"Cannot relay {message.get('type')} to unknown target '{target_id}'")
            return
        await target.send(message)

    async def _cleanup_robot(
        self,
        robot_id: str,
        peer_id: str,
        connection: SignalingConnection | None = None,
    ) -> None:
        if connection is not None and self._connections.get(peer_id) is not connection:
            return
        self._connections.pop(peer_id, None)
        entry = self._robots.pop(robot_id, None)
        if entry is not None:
            entry.status = RobotStatus.OFFLINE
        await self._drop_reporter_metrics(peer_id)
        connected_users = self._robot_users.pop(robot_id, set())
        for user_peer_id in connected_users:
            self._user_robots.get(user_peer_id, set()).discard(robot_id)
            await self._notify_peer_disconnected(user_peer_id, peer_id)
        await self._stop_player(robot_id)
        await self._broadcast_robot_list()
        logger.info(f"[{robot_id}] Robot disconnected and cleaned up")

    async def _disconnect_user_from_robot(self, user_peer_id: str, robot_id: str) -> None:
        self._user_robots.get(user_peer_id, set()).discard(robot_id)
        users = self._robot_users.get(robot_id)
        if users is not None:
            users.discard(user_peer_id)
        await self._notify_peer_disconnected(f"robot:{robot_id}", user_peer_id)
        await self._notify_peer_disconnected(f"player:{robot_id}", user_peer_id)
        if not users:
            await self._stop_player(robot_id)
        logger.info(f"[{user_peer_id}] Disconnected from robot '{robot_id}'")

    async def _cleanup_user(
        self,
        user_peer_id: str,
        connection: SignalingConnection | None = None,
    ) -> None:
        if connection is not None and self._connections.get(user_peer_id) is not connection:
            return
        self._connections.pop(user_peer_id, None)
        await self._drop_reporter_metrics(user_peer_id)
        connected_robots = self._user_robots.pop(user_peer_id, set())
        for robot_id in connected_robots:
            await self._disconnect_user_from_robot(user_peer_id, robot_id)
        logger.info(f"[{user_peer_id}] User disconnected and cleaned up")

    async def _notify_peer_disconnected(self, target_id: str, disconnected_peer_id: str) -> None:
        target = self._connections.get(target_id)
        if target is not None:
            await target.send(
                {
                    "type": SignalingMessageType.PEER_DISCONNECTED,
                    "source_id": disconnected_peer_id,
                }
            )

    async def _stop_player(self, robot_id: str) -> None:
        self._player_ready_events.pop(robot_id, None)
        task = self._player_tasks.pop(robot_id, None)
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            logger.info(f"[cloud_service] Stopped player task for '{robot_id}'")

    async def _start_heartbeat_watchdog(self) -> None:
        if self._heartbeat_watchdog_task is None or self._heartbeat_watchdog_task.done():
            self._heartbeat_watchdog_task = asyncio.create_task(self._heartbeat_watchdog_loop())

    async def _heartbeat_watchdog_loop(self) -> None:
        interval_s = self._cloud_config.heartbeat.check_interval_s
        while True:
            await asyncio.sleep(interval_s)
            await self._evict_stale_robots()

    async def _evict_stale_robots(self) -> None:
        now = time.monotonic()
        timeout_s = self._cloud_config.heartbeat.timeout_s
        stale_robot_ids = [
            robot_id for robot_id, entry in list(self._robots.items()) if now - entry.last_heartbeat_at > timeout_s
        ]
        for robot_id in stale_robot_ids:
            await self._expire_robot(robot_id)

    async def _expire_robot(self, robot_id: str) -> None:
        entry = self._robots.get(robot_id)
        if entry is None:
            return
        entry.status = RobotStatus.OFFLINE
        peer_id = entry.peer_id
        connection = self._connections.get(peer_id)
        logger.warning(f"[{robot_id}] Heartbeat timed out; marking offline and closing stale connection")
        await self._cleanup_robot(robot_id, peer_id, connection)
        if connection is not None:
            await connection.close(b"Heartbeat timeout")

    async def _shutdown_cloud(self) -> None:
        if self._heartbeat_watchdog_task is not None and not self._heartbeat_watchdog_task.done():
            self._heartbeat_watchdog_task.cancel()
            await asyncio.gather(self._heartbeat_watchdog_task, return_exceptions=True)
            self._heartbeat_watchdog_task = None
        await self._stop_all_players()

    async def _stop_all_players(self) -> None:
        for robot_id in list(self._player_tasks):
            await self._stop_player(robot_id)
        if self._owns_ros_runner:
            self._ros_runner.shutdown()

    async def _send_error(self, connection: SignalingConnection, detail: str) -> None:
        logger.warning(f"Signaling error for {connection.remote}: {detail}")
        await connection.send({"type": SignalingMessageType.ERROR, "detail": detail})

    async def _serve_monitor(self, connection: SignalingConnection) -> None:
        was_empty = not self._monitors
        self._monitors.add(connection)
        await connection.send({"type": SignalingMessageType.REGISTERED})
        await self._send_metrics_snapshot(connection)
        if was_empty:
            await self._broadcast_metrics_control(True)
        logger.info(f"[cloud_service] Monitor connected (active monitors: {len(self._monitors)})")
        try:
            async for _ in connection.iter_messages():
                pass
        finally:
            self._monitors.discard(connection)
            if not self._monitors:
                self._latest_metrics.clear()
                await self._broadcast_metrics_control(False)
            logger.info(f"[cloud_service] Monitor disconnected (active monitors: {len(self._monitors)})")

    async def _handle_metrics_report(self, peer_id: str, message: dict[str, Any]) -> None:
        if not self._monitors:
            return
        reporter_id = str(message.get("reporter_id", peer_id))
        channels = message.get("channels", [])
        if isinstance(channels, list):
            self._latest_metrics[reporter_id] = channels
            await self._broadcast_metrics_snapshot()

    async def _drop_reporter_metrics(self, reporter_id: str) -> None:
        if self._latest_metrics.pop(reporter_id, None) is not None:
            await self._broadcast_metrics_snapshot()

    async def _broadcast_metrics_control(self, enabled: bool) -> None:
        payload = {"type": SignalingMessageType.METRICS_CONTROL, "enabled": enabled}
        for connection in list(self._connections.values()):
            try:
                await connection.send(payload)
            except ConnectionError:
                pass

    async def _broadcast_metrics_snapshot(self) -> None:
        for monitor in list(self._monitors):
            await self._send_metrics_snapshot(monitor)

    async def _send_metrics_snapshot(self, monitor: SignalingConnection) -> None:
        try:
            await monitor.send(
                {
                    "type": SignalingMessageType.METRICS_SNAPSHOT,
                    "reporters": self._latest_metrics,
                }
            )
        except ConnectionError:
            self._monitors.discard(monitor)
