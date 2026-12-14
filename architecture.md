# Architecture

## ROS 2 container isolation

ROS 2 traffic never leaves its container, even under `network_mode: host` ([docker-compose.yml](docker-compose.yml)).
All cross-container data moves over WebSocket or WebRTC.

1. **Private Unix socket.**
   - `rmw_zenohd` listens only on `unixsock-stream//tmp/rmw_zenohd.sock` with no TCP or UDP port ([docker_entrypoint.sh](scripts/docker_entrypoint.sh#L19-L20)).
   - Each container has its own `/tmp` directory, so other containers cannot connect to it.
2. **Pinned client endpoint.**
   - `ZENOH_CONFIG_OVERRIDE` forces every ROS 2 process in the container to connect only to `/tmp/rmw_zenohd.sock` ([Dockerfile](Dockerfile#L24-L28)).
3. **No multicast or DDS discovery.**
   - `RMW_IMPLEMENTATION=rmw_zenoh_cpp` replaces DDS ([Dockerfile](Dockerfile#L24)).
   - `scouting/multicast/enabled=false` stops Zenoh nodes and routers from discovering peers on the host or LAN ([Dockerfile](Dockerfile#L28), [docker_entrypoint.sh](scripts/docker_entrypoint.sh#L19)).

**Local single-host note:** [docker-compose.yml](docker-compose.yml) sets `ROS_DOMAIN_ID` to `1` (`cloud_service`), `2` (`robot`), and `3` (`user`) only so each container's `ros2` CLI daemon binds a separate localhost port when running one container per service on one host.
For extra same-type containers on one host, pass `--no-daemon` to `ros2` CLI commands or assign a unique `ROS_DOMAIN_ID`.

---

## Assumptions

- **Network.**
  We tested this stack in Docker on Linux and macOS across three machines on one local network.
  To run across the internet or NAT, add STUN or TURN servers in [config/system_config.yaml](config/system_config.yaml).
- **Security.**
  WebRTC encrypts peer-to-peer data with DTLS.
  WebSocket signaling uses plain `ws://` with no authentication on a trusted local network.
  Add TLS and peer authentication for production use.
- **In-process Player.**
  Cloud Service keeps robot state in memory and runs each Player as an `asyncio` task on one CPU core.
  This fits low-bandwidth JSON data at 1 Hz in a proof of concept, not camera or LiDAR streams.
  Each Player uses the same WebSocket protocol as Robot and User.
  You can move each Player to its own container with no protocol change.
- **Transport split.**
  WebRTC carries all sensor, processed, command, and status data between containers.
  WebSocket carries only registration, heartbeats, WebRTC signaling, and optional metrics when a monitor connects.
  Operators control the User container through local ROS 2 services, parameters, and topics.
- **Sessions and simulator.**
  One User connects to one Robot at a time.
  Multiple Users can share one Robot and its single Player.
  The Player starts when the first User connects and stops when the last User leaves.
  The Robot uses a JetBot-style Python simulator and opens `turtlesim` as an optional GUI.
- **Dependencies.**
  Python dependencies are declared in [pyproject.toml](pyproject.toml) and locked in [uv.lock](uv.lock) rather than an unpinned `requirements.txt`, and are installed with `uv` during the Docker build.

---

## Requirement 1: Robot startup and heartbeats

> "When a robot starts, it pings the cloud server and starts sending heartbeat messages."

![Requirement 1: Robot startup and heartbeats](docs/diagrams/req1_robot_boot_heartbeat.svg)

No WebRTC channels.
No Player tasks.
One WebSocket on `/ws` carries every message below:

1. **Start container.**
   - Start local Zenoh router `rmw_zenohd` ([docker_entrypoint.sh](scripts/docker_entrypoint.sh)).
   - Load `config/system_config.yaml` and `config/robot_config.yaml`, then start `RobotSessionManager` ([main.py](main.py#L52-L65)).
2. **Register once.**
   - Robot opens `ws://<host>:<port>/ws` and sends `register_robot` ([robot_session_manager.py](robot/robot_session_manager.py#L72-L88)).
   - Cloud rejects duplicate robot IDs ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L102-L104)).
   - If the ID is new, Cloud sets status to `online`, records `last_heartbeat_at`, sends `registered`, and pushes an updated `robot_list` to connected users ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L105-L118)).
3. **Send heartbeats and local sensors.**
   - Robot sends `heartbeat` every 5 s on the same socket ([robot_session_manager.py](robot/robot_session_manager.py#L117-L128)).
   - Cloud updates `last_heartbeat_at` on each heartbeat ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L164-L170)).
   - Robot publishes sensor readings at 1 Hz to local ROS 2 only ([sensor_simulator.py](robot/simulator/sensor_simulator.py#L19-L29)).
4. **Recover or stop cleanly.**
   - If `docker compose stop` sends `SIGTERM`, Robot cancels its tasks, shuts down ROS 2, and exits with code 0 ([robot_session_manager.py](robot/robot_session_manager.py#L62-L70)).
   - If the cloud is unreachable or drops, Robot exits non-zero and Docker starts it again via `restart: on-failure` ([docker-compose.yml](docker-compose.yml#L34)).

---

## Requirement 2: Cloud maintains robot connection and status

> "The cloud service should maintain connection and status of this robot."

![Requirement 2: Cloud maintains robot connection and status](docs/diagrams/req2_cloud_status_tracking.svg)

`CloudSessionManager` tracks every connected robot in three in-memory maps (`_robots`, `_connections`, `_robot_users`) and monitors liveness with a periodic heartbeat watchdog:

1. **Store live state on registration.**
   - Cloud creates a `RobotRegistryEntry` with `status = online` and monotonic `last_heartbeat_at` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L105-L113)).
   - Cloud binds the open WebSocket under `robot:<robot_id>` for future signaling relay and broadcasts `robot_list` to connected users ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L105-L117)).
2. **Track health and report status.**
   - Each `heartbeat` updates `last_heartbeat_at` in `_robots` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L164-L170)).
   - A background watchdog checks `_robots` every `heartbeat.check_interval_s` (2 s) and evicts any robot silent longer than `heartbeat.timeout_s` (15 s) by marking it `offline`, cleaning up its session, and closing the stale WebSocket ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L418-L447)).
   - When a user requests `list_robots` or when a robot joins or leaves, Cloud serializes each entry as a `RobotSummary` with `robot_id`, `status`, and `has_player` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L314-L332)).
3. **Cascade cleanup on disconnect or timeout.**
   - When the robot WebSocket closes or times out, `_cleanup_robot` marks the entry `offline` and removes the robot from `_robots` and `_connections` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L354-L366)).
   - Cloud notifies all connected users with `peer_disconnected`, stops the robot's `Player` task if one is running, and pushes an updated `robot_list` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L367-L373)).

---

## Requirement 3: User connects, lists robots, and requests a robot

> "User connects to cloud server and can list connected robots and connect to one of the robots."

![Requirement 3: User discovery and connect](docs/diagrams/req3_user_list_connect.svg)

No robot topics exist on `user` until a robot session opens.
Operators control sessions through local ROS 2 `std_srvs/srv/Trigger` services or the `target_robot` ROS 2 parameter:

1. **Register User and expose base controls.**
   - `UserSessionManager` connects to `ws://<host>:<port>/ws` and sends `register_user` ([user_session_manager.py](user/user_session_manager.py#L77-L105)).
   - User registers `/user/list_robots`, `/user/disconnect`, and the `target_robot` parameter on local ROS 2, then fetches the initial `robot_list` ([user_session_manager.py](user/user_session_manager.py#L81-L127)).
2. **List online robots and sync connect services.**
   - Calling `/user/list_robots` sends `list_robots` over WebSocket and returns the cloud's JSON `RobotSummary` list ([user_session_manager.py](user/user_session_manager.py#L234-L251)).
   - Each `robot_list` response or cloud push registers `/user/connect/<robot_id>` for online robots and unregisters stale connect services ([user_session_manager.py](user/user_session_manager.py#L211-L232)).
3. **Request a robot connection.**
   - Calling `/user/connect/<robot_id>` or setting `target_robot` sends `connect_robot` to Cloud (closing any prior active robot first) ([user_session_manager.py](user/user_session_manager.py#L253-L287)).
   - Cloud rejects unknown robot IDs or full `max_players` capacity with `error`; otherwise it spawns `Player` and sends `session_ready` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L207-L246)).
   - User resolves the connect request once all three required channels across both edges open: Robot `command`, Player `processed`, and Player `status` ([user_session_manager.py](user/user_session_manager.py#L358-L392)).

---

## Requirement 4: Dynamic Player spawn and peer setup

> "When user requests to connect to a robot, cloud server spawns up a pub/sub server; after success, user and robot are also directed to spawn up pub/sub server respectively with information about the pub/sub server on the cloud side."

![Requirement 4: Dynamic Player spawn and peer setup](docs/diagrams/req4_player_spawn_setup.svg)

Before connect, zero `Player` tasks, zero WebRTC peers, and zero robot topics on `user` exist.
Cloud spawns `Player` first, confirms readiness, and relays SDP connection info to both edge peers:

1. **Cloud spawns `Player` on demand.**
   - `_ensure_player_running` enforces `player.max_players` admission control and spawns a `PlayerSessionManager` `asyncio.Task` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L248-L276)).
   - `Player` creates local ROS 2 node `/player_<robot_id>`, connects to Cloud over local WebSocket, and sends `register_player` ([player_session_manager.py](cloud_service/player_session_manager.py#L59-L90)).
   - Cloud waits on `ready_event` until `Player` registers before proceeding ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L278-L299)).
2. **Cloud directs `Player`, `User`, and `Robot`.**
   - Cloud sends `user_joined` to `Player` and `session_ready` (`robot_id`, `player_peer_id`, `robot_peer_id`) to `User` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L228-L245)).
   - `Player` creates WebRTC `OFFER`s (carrying SDP and ICE endpoint info) for `Robot` and `User`; `User` creates a WebRTC `OFFER` for `Robot` ([player_session_manager.py](cloud_service/player_session_manager.py#L106-L180), [user_session_manager.py](user/user_session_manager.py#L300-L325)).
   - Cloud relays `OFFER`, `ANSWER`, and `LINK_FAILED` messages by `target_id` over `/ws` ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L346-L352)).
3. **Edge peers activate their session endpoints.**
   - `Robot` answers both offers, binds incoming DataChannels to local ROS 2, and launches `turtlesim` via native ROS 2 `LaunchService` ([robot_session_manager.py](robot/robot_session_manager.py#L152-L189), [turtlesim_launcher.py](robot/simulator/turtlesim_launcher.py)).
   - `User` answers `Player`'s offer, activates `/robot/<id>/command`, `/cmd_vel`, and `/user/status` on local ROS 2, and resolves connect once Robot `command` plus Player `processed` and `status` are open ([user_session_manager.py](user/user_session_manager.py#L358-L484)).
   - If any WebRTC peer enters the `failed` state mid-session, the answerer notifies the offerer with `LINK_FAILED` and the offerer re-offers up to `webrtc.max_link_recovery_attempts` ([robot_session_manager.py](robot/robot_session_manager.py#L267-L286), [player_session_manager.py](cloud_service/player_session_manager.py#L287-L321), [user_session_manager.py](user/user_session_manager.py#L546-L593)).

**Design note:** `Player` runs as an isolated `asyncio.Task` inside `cloud_service` using the exact same WebSocket signaling protocol as external peers, so moving each `Player` to a separate process or container requires no protocol change.

---

## Requirement 5: Triangle network mesh

> "Three pub/sub servers should connect and form a triangle network mesh."

![Requirement 5: Triangle network mesh](docs/diagrams/req5_triangle_mesh.svg)

Once ICE and DTLS handshakes finish, all three peers talk directly over UDP (`DTLS` + `SCTP`) and bypass the Cloud signaling server:

1. **Three direct peer-to-peer WebRTC edges.**
   - `Player <-> Robot`: `Player` offers `robot/<id>/sensor` and `robot/<id>/status` (2 DataChannel links) ([player_session_manager.py](cloud_service/player_session_manager.py#L106-L142)).
   - `Player <-> User`: `Player` offers `robot/<id>/processed` and `robot/<id>/status` (2 DataChannel links) ([player_session_manager.py](cloud_service/player_session_manager.py#L144-L180)).
   - `User <-> Robot`: `User` offers `robot/<id>/sensor`, `robot/<id>/command`, and `robot/<id>/status` (3 DataChannel links) ([user_session_manager.py](user/user_session_manager.py#L300-L356)).
2. **Seven active DataChannel links for four logical topics.**
   - Each DataChannel carries a topic label matching the ROS 2 topic name.
   - `scripts/webrtc_monitor.py` inspects all 7 links live at 1 Hz (RTT, TX/RX rate, buffer bytes) with zero idle reporting when no monitor is attached ([webrtc_metrics_reporter.py](common/data_transport/webrtc/webrtc_metrics_reporter.py)).

---

## Requirement 6: Direct pub/sub across all four topics

> "Each entity should start to publish messages and subscribe to each other's publishing channel directly."

![Requirement 6: Direct pub/sub across all four topics](docs/diagrams/req6_pubsub_topics.svg)

Rule for all four topics: each container uses ROS 2 internally (`diagnostic_msgs/msg/DiagnosticStatus` for telemetry and status via [ros_message_codec.py](common/ros_bridge/ros_message_codec.py)), and sends JSON strings over WebRTC.

| Topic | Sender | Receivers | Payload |
|---|---|---|---|
| `robot/{robot_id}/sensor` | Robot | Player, User | Raw state at 1 Hz (`state: 25.5`, pose, motors) |
| `robot/{robot_id}/processed` | Player | User | Raw state plus `status: normal` or `warning` |
| `robot/{robot_id}/command` | User | Robot | Command JSON (`forward`, `stop`, `set_motors`) |
| `robot/{robot_id}/status` | Any | All | Events and status notes |

1. **Sensor (`robot/{robot_id}/sensor`, Robot -> Player, User).**
   - `SensorSimulator` publishes a reading every 1 s to Robot's local ROS 2 graph.
   - `_broadcast_sensor` fans that JSON out over both open WebRTC `sensor` channels ([robot_session_manager.py](robot/robot_session_manager.py#L191-L199)).
2. **Processed (`robot/{robot_id}/processed`, Player -> User).**
   - Player receives `sensor` JSON from Robot and tags it `normal` or `warning` in [sensor_analyzer.py](cloud_service/sensor_analyzer.py).
   - Player publishes the result to Cloud ROS 2 and fans it out to every connected User ([player_session_manager.py](cloud_service/player_session_manager.py#L218-L247)).
3. **Command (`robot/{robot_id}/command`, User -> Robot).**
   - User reads raw JSON on `/robot/<id>/command` or `Twist` messages on `/cmd_vel` (from `teleop_twist_keyboard`) and sends JSON straight to Robot ([user_session_manager.py](user/user_session_manager.py#L494-L515)).
   - Robot runs the command on `SimulatedJetBot`, drives `turtlesim` on `/turtle1/cmd_vel`, and emits a `command_executed` status event ([robot_session_manager.py](robot/robot_session_manager.py#L209-L259)).
4. **Status (`robot/{robot_id}/status`, Any -> All).**
   - Three inputs trigger a status broadcast: Robot (`command_executed`), Player (`player_ready` and `/player/<id>/status`), and User (`/user/status`).
   - Outbound status uses dedicated local publish topics on Player and User so incoming messages mirrored onto `/robot/<id>/status` never echo back out to peers.
   - The sender broadcasts to all open `status` peer channels, and each receiver mirrors it into local ROS 2 ([robot_session_manager.py](robot/robot_session_manager.py#L201-L207), [player_session_manager.py](cloud_service/player_session_manager.py#L249-L281), [user_session_manager.py](user/user_session_manager.py#L517-L530)).
5. **Teardown (`/user/disconnect`).**
   - User sends `disconnect_robot` to Cloud, closes its WebRTC peers, and removes all 6 session ROS 2 topics ([user_session_manager.py](user/user_session_manager.py#L289-L298), [user_session_manager.py](user/user_session_manager.py#L409-L420)).
   - Cloud sends `peer_disconnected` to Robot and Player, and stops Player when no users remain ([cloud_session_manager.py](cloud_service/cloud_session_manager.py#L375-L384)).
   - Robot stops `turtlesim` once its last user leaves ([robot_session_manager.py](robot/robot_session_manager.py#L288-L298)).
