#!/usr/bin/env bash
set -euo pipefail
trap '' SIGIO

# Source the ROS 2 environment (ROS_DISTRO is set by the ros base image).
# Disable nounset temporarily because ROS setup scripts reference unset vars.
set +u
# shellcheck source=/dev/null
source "/opt/ros/${ROS_DISTRO}/setup.bash"
set -u

# Containers run with host networking, so 127.0.0.1 is shared by every container
# on the machine and a TCP router port would collide or leak between them.
# The router listens on a Unix socket in the container's own filesystem, so
# ROS 2 traffic stays container-local and all inter-container traffic must
# traverse WebRTC. Session settings (RMW_IMPLEMENTATION, ZENOH_SOCKET,
# ZENOH_CONFIG_OVERRIDE) come from the Dockerfile.
rm -f "${ZENOH_SOCKET}"
ZENOH_CONFIG_OVERRIDE="listen/endpoints=[\"unixsock-stream/${ZENOH_SOCKET}\"];scouting/multicast/enabled=false" \
    ros2 run rmw_zenoh_cpp rmw_zenohd </dev/null >/tmp/rmw_zenohd.log 2>&1 &

# Wait briefly for the local Zenoh router socket to accept connections.
python3 - "${ZENOH_SOCKET}" <<'PY'
import socket
import sys
import time

path = sys.argv[1]
deadline = time.monotonic() + 10.0
while time.monotonic() < deadline:
    try:
        with socket.socket(socket.AF_UNIX) as sock:
            sock.connect(path)
            sys.exit(0)
    except OSError:
        time.sleep(0.1)
print(f"Timed out waiting for local rmw_zenohd on {path}", file=sys.stderr)
sys.exit(1)
PY

# The router is reaped by the container's init process (compose `init: true`).
exec "$@"
