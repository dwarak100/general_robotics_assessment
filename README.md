# System Engineer Take-Home: Real-Time Robot Data Channel

For system architecture and design assumptions, see [architecture.md](architecture.md).

## Setup

**Prerequisites:**
- **Linux and macOS:** Docker with Compose v2 (plus XQuartz on macOS if you want the optional `turtlesim` GUI).

### 1. Set the cloud host

Edit `cloud_service.host` in [config/system_config.yaml](config/system_config.yaml):

- **Single machine:** keep `"127.0.0.1"`.
- **Three machines:** set `"<CLOUD_LAN_IP>"` on the robot and user machines.

### 2. Start containers

Run on each machine (or run all three on one machine).
Use `LOG_LEVEL=DEBUG` on cloud and robot to see the 5 s heartbeat logs.

```bash
# Cloud machine (Linux or macOS)
LOG_LEVEL=DEBUG docker compose up -d --build cloud_service

# Robot machine - Linux (X11 optional; headless runs SimulatedJetBot without GUI)
xhost +local:docker
LOG_LEVEL=DEBUG docker compose up -d --build robot

# Robot machine - macOS (XQuartz optional; needed only for turtlesim GUI)
open -a XQuartz
xhost +localhost
ROBOT_DISPLAY=host.docker.internal:0 LOG_LEVEL=DEBUG docker compose up -d --build robot

# User machine (Linux or macOS)
docker compose up -d --build user
```

On macOS with XQuartz, enable Settings -> Security -> "Allow connections from network clients" once and wait for XQuartz to finish launching before running `xhost +localhost`.

### 3. Open one shell per pane

Every `docker compose exec` shell auto-sources `/opt/ros/jazzy/setup.bash`.

```bash
# Pane 1 - Cloud
docker compose exec cloud_service bash

# Pane 2 - Robot
docker compose exec robot bash

# Pane 3 - User
docker compose exec user bash

# Pane 4 - WebRTC monitor (run inside any container)
docker compose exec cloud_service bash
python3 scripts/webrtc_monitor.py
```

### 4. Sanity check: container-local ROS 2 isolation

Run `ros2 node list` in each pane before connecting:

```bash
# Pane 1 (Cloud) -> empty
ros2 node list

# Pane 2 (Robot) -> /robot_robot_1 only
ros2 node list

# Pane 3 (User) -> /user_user_1 only
ros2 node list
```

Expected: each container sees only its own local ROS 2 node.

https://github.com/user-attachments/assets/8ad8dc3d-9633-44d3-986f-0f92c25130a4

---

## Verify requirements

### Requirement 1: Robot startup and heartbeats

> "When a robot starts, it pings the cloud server and starts sending heartbeat messages."

Stream cloud and robot logs (or run `docker compose logs -f <service>` on each machine):

```bash
docker compose logs -f cloud_service robot
```

Expected: `Robot registered`, followed by `Heartbeat sent` and `Heartbeat received` every 5 s.

https://github.com/user-attachments/assets/61345bf4-ca70-4baa-91fa-b562323115d7

---

### Requirement 2: Cloud maintains robot connection and status

> "The cloud service should maintain connection and status of this robot."

1. Keep the log stream from Requirement 1 open, stop the robot, and check the robot list in **Pane 3 (User)**:

```bash
# Robot machine
docker compose stop robot

# Pane 3 (User)
ros2 service call /user/list_robots std_srvs/srv/Trigger {}
```

Expected: cloud logs `Robot disconnected and cleaned up` and `/user/list_robots` returns `[]`.

2. Start the robot again, reopen **Pane 2 (Robot)** (`docker compose exec robot bash`), and check the list in **Pane 3 (User)**:

```bash
# Robot machine
docker compose start robot

# Pane 3 (User)
ros2 service call /user/list_robots std_srvs/srv/Trigger {}
```

Expected: `robot_1` reconnects and returns with `status: online`.

https://github.com/user-attachments/assets/35ead81f-4f5b-4b75-bb98-687b31edaaac

---

### Requirement 3: User connects, lists robots, and requests a robot

> "User connects to cloud server and can list connected robots and connect to one of the robots."

1. In **Pane 3 (User)**, list online robots:

```bash
ros2 service call /user/list_robots std_srvs/srv/Trigger {}
```

Expected: `robot_1` listed with `status: online` and `has_player: false`.

2. In **Pane 3 (User)**, connect to `robot_1`:

```bash
ros2 service call /user/connect/robot_1 std_srvs/srv/Trigger {}
```

Expected: `success=True` once the Robot `command` channel and the Player `processed` and `status` channels are all open.

You can also connect or disconnect by setting the `target_robot` ROS 2 parameter (useful for testing an offline robot ID and receiving the cloud error directly):

```bash
ros2 param set /user_user_1 target_robot robot_1
ros2 param set /user_user_1 target_robot ""
```

https://github.com/user-attachments/assets/869bb39f-7833-4fd2-8941-22aeacbda7f2

---

### Requirement 4: Dynamic Player spawn and peer setup

> "When user requests to connect to a robot, cloud server spawns up a pub/sub server; after success, user and robot are also directed to spawn up pub/sub server respectively with information about the pub/sub server on the cloud side."

1. In **Pane 1 (Cloud)**, verify the spawned Player node:

```bash
ros2 node list
```

Expected: `/player_robot_1` is running.

2. In **Pane 3 (User)**, verify activated control topics:

```bash
ros2 topic list
```

Expected: `/cmd_vel`, `/robot/robot_1/command`, and `/user/status` appear, and `turtlesim` opens on the robot.

https://github.com/user-attachments/assets/ec5643fc-ecff-491e-88a1-5cc19b709b30

---

### Requirement 5: Triangle network mesh

> "Three pub/sub servers should connect and form a triangle network mesh."

Check **Pane 4 (WebRTC monitor)** (`python3 scripts/webrtc_monitor.py`):

Expected: live WebRTC data channels active across all three peer links (`robot <-> player`, `player <-> user`, and `robot <-> user`).

https://github.com/user-attachments/assets/e47e1c31-0457-4d5f-bc8d-288d38ac7f9a

---

### Requirement 6: Direct pub/sub across all four topics

> "Each entity should start to publish messages and subscribe to each other's publishing channel directly."

1. Verify `robot/robot_1/sensor` (Robot -> Player, User) and `robot/robot_1/processed` (Player -> User):

```bash
# Pane 2 (Robot)
ros2 topic echo --full-length --once /robot/robot_1/sensor

# Pane 1 (Cloud)
ros2 topic echo --full-length --once /robot/robot_1/sensor
ros2 topic echo --full-length --once /robot/robot_1/processed

# Pane 3 (User)
ros2 topic echo --full-length --once /robot/robot_1/sensor
ros2 topic echo --full-length --once /robot/robot_1/processed
```

Expected: `state: 25.5` prints on `sensor` in Robot, Cloud (Player), and User at 1 Hz (visible in **Pane 4**), and `state: 25.5` with `status: normal` prints on `processed` in Cloud and User.

2. Verify `robot/robot_1/command` (User -> Robot):

Listen in **Pane 2 (Robot)** first so the robot prints every incoming command:

```bash
# Pane 2 (Robot)
ros2 topic echo --full-length /robot/robot_1/command
```

Send `forward` and `stop` JSON commands in **Pane 3 (User)**:

```bash
# Pane 3 (User)
ros2 topic pub --once /robot/robot_1/command std_msgs/msg/String '{data: "{\"command\": \"forward\", \"speed\": 0.5}"}'
ros2 topic pub --once /robot/robot_1/command std_msgs/msg/String '{data: "{\"command\": \"stop\"}"}'
```

Or drive interactively with keyboard teleop (`i` forward, `,` backward, `j` left, `l` right, `k` stop):

```bash
# Pane 3 (User)
ros2 run teleop_twist_keyboard teleop_twist_keyboard
```

Expected: **Pane 2 (Robot)** prints each received command, `SimulatedJetBot` executes it, and `turtlesim` moves and stops.
Press `Ctrl+C` in **Pane 2 (Robot)** when finished.

3. Verify `robot/robot_1/status` (Any -> All) and multi-subscriber fan-out:

Outbound status updates use `/user/status` on User and `/player/robot_1/status` on Cloud (Player), while incoming status messages from peers are mirrored onto `/robot/robot_1/status`.
Separating the local publish topic prevents ROS 2 echo loops from rebroadcasting incoming peer messages, and Robot automatically emits `command_executed` status events onto `/robot/robot_1/status` after each command.

First, send a status update from User and confirm both Cloud (Player) and Robot receive it:

```bash
# Pane 1 (Cloud) and Pane 2 (Robot) - listen first
ros2 topic echo --full-length --once /robot/robot_1/status

# Pane 3 (User) - publish
ros2 topic pub --once /user/status std_msgs/msg/String '{data: "hello from user"}'
```

Next, send a status update from Cloud (Player) and confirm both Robot and User receive it:

```bash
# Pane 2 (Robot) and Pane 3 (User) - listen first
ros2 topic echo --full-length --once /robot/robot_1/status

# Pane 1 (Cloud) - publish
ros2 topic pub --once /player/robot_1/status std_msgs/msg/String '{data: "hello from cloud player"}'
```

Expected: `"hello from user"` prints in both **Pane 1 (Cloud)** and **Pane 2 (Robot)**, and `"hello from cloud player"` prints in both **Pane 2 (Robot)** and **Pane 3 (User)**.

> Note: Each entity also logs every received JSON payload automatically to container stdout (`Received on <topic> ...`).
> Run `docker compose logs -f cloud_service robot user` (or `docker compose logs -f <service>` on each machine) to stream those logs directly.

https://github.com/user-attachments/assets/014cb6b5-34bc-4fef-ad47-cd9a5c4642f3

---

### Teardown: Disconnect and stop

1. In **Pane 3 (User)**, disconnect:

```bash
ros2 service call /user/disconnect std_srvs/srv/Trigger {}
ros2 topic list
```

Expected: all robot topics and `/cmd_vel` disappear, and `turtlesim` closes on the robot.

2. In **Pane 1 (Cloud)**, confirm zero leaked Player nodes:

```bash
ros2 node list
```

Expected: empty.

https://github.com/user-attachments/assets/b435434c-6e8f-42e7-a3ea-df370873dfbb

3. Stop containers on each machine:

```bash
docker compose down
```

---

## Testing and quality checks

Run unit tests, formatting, linting, and strict type checks inside the `test` container:

```bash
# Unit tests
docker compose --profile test run --rm --build test pytest

# Format, lint, and strict type check
docker compose --profile test run --rm test bash -c "black --check main.py common cloud_service robot user scripts tests && isort --check-only main.py common cloud_service robot user scripts tests && flake8 main.py common cloud_service robot user scripts tests && mypy main.py common cloud_service robot user scripts tests"
```

The `test` container runs on Compose's bridge network without mounting `/var/run/docker.sock`, so the 7 multi-container end-to-end tests in [tests/test_integration.py](tests/test_integration.py) skip automatically there.
To run the full Docker integration suite from a host shell with Python 3.12+ and Docker access, install the dev dependencies (`uv sync --extra dev`) and run `uv run pytest tests/test_integration.py`.

---

## Security, scalability, resilience, and latency monitoring

- **Security.**
  WebRTC DataChannels encrypt peer-to-peer traffic with DTLS and verify certificate fingerprints through SDP.
  Control-plane WebSocket signaling uses plain `ws://` without peer authentication for local and LAN evaluation; production deployments should place `cloud_service` behind TLS (`wss://`) and authenticate peer registration tokens.
- **Scalability.**
  `CloudSessionManager` tracks multiple concurrent robots keyed by `robot_id` and pushes live `robot_list` updates to connected users as robots join or leave.
  Multiple users can share one robot's single Player, and `player.max_players` in [config/cloud_service_config.yaml](config/cloud_service_config.yaml) enforces admission control.
  Players currently run as in-process `asyncio` tasks using the same WebSocket signaling protocol as external peers, so they can be moved to dedicated processes or containers behind a shared registry without changing the protocol.
- **Error handling and resource management.**
  All runtime hosts, ports, timeouts, recovery limits, and ROS names live in `config/*_config.yaml` and are validated at startup with frozen Pydantic models (`extra="forbid"`).
  Cloud runs a heartbeat watchdog (`heartbeat.timeout_s: 15.0`) plus WebSocket keep-alive pings (`ws_heartbeat_s: 10.0`) to evict silent robots, notify connected users, and stop idle Players.
  If a WebRTC peer link fails mid-session, the answerer sends `link_failed` and the offerer re-offers automatically up to `webrtc.max_link_recovery_attempts`.
  Both `robot` and `user` exit cleanly with code 0 on `SIGTERM`/`SIGINT` and exit non-zero when the cloud connection drops so Docker restarts them (`restart: on-failure`).
- **Latency and throughput monitoring.**
  [scripts/webrtc_monitor.py](scripts/webrtc_monitor.py) reports live per-channel SCTP smoothed RTT, message rate, byte rate, and send buffer depth across all active peer links.
  Reporting runs at 1 Hz only while a monitor is attached, adding zero signaling traffic when idle.
  Full application-level end-to-end latency histograms (including local ROS 2 bridge hops) are not yet recorded.
