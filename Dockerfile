ARG ROS_DISTRO=jazzy
FROM ros:${ROS_DISTRO}-ros-base AS base

ARG DEBIAN_FRONTEND=noninteractive

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# ROS_DISTRO is set as ENV by the ros base image.
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-venv \
    "ros-${ROS_DISTRO}-rmw-zenoh-cpp" \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv --system-site-packages /opt/venv \
    && echo 'source "/opt/ros/${ROS_DISTRO}/setup.bash"' >> /etc/bash.bashrc
COPY --from=ghcr.io/astral-sh/uv:0.8.22 /uv /usr/local/bin/uv
ENV VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:${PATH}"

# Every ROS 2 process (including `docker exec` shells) connects only to the
# container-local Zenoh router on a Unix socket; see scripts/docker_entrypoint.sh.
# Multicast scouting stays off so nodes never discover peers on the host's LAN.
ENV RMW_IMPLEMENTATION=rmw_zenoh_cpp \
    ZENOH_ROUTER_CHECK_ATTEMPTS=10 \
    ZENOH_SOCKET=/tmp/rmw_zenohd.sock \
    RUST_LOG=zenoh_link_unixsock_stream=error
ENV ZENOH_CONFIG_OVERRIDE="connect/endpoints=[\"unixsock-stream/${ZENOH_SOCKET}\"];scouting/multicast/enabled=false"

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-cache --no-dev --no-install-project --active

ENTRYPOINT ["/app/scripts/docker_entrypoint.sh"]


FROM base AS cloud_service
# Default config; compose mounts config/system_config.yaml and each entity's *_config.yaml over it at runtime.
COPY main.py ./
COPY config/ config/
COPY scripts/ scripts/
COPY common/ common/
COPY cloud_service/ cloud_service/
CMD ["python3", "main.py", "--entity", "cloud_service"]


FROM base AS robot
RUN apt-get update && apt-get install -y --no-install-recommends \
    "ros-${ROS_DISTRO}-turtlesim" \
    && rm -rf /var/lib/apt/lists/*
COPY main.py ./
COPY config/ config/
COPY scripts/ scripts/
COPY common/ common/
COPY robot/ robot/
CMD ["python3", "main.py", "--entity", "robot"]


FROM base AS user
RUN apt-get update && apt-get install -y --no-install-recommends \
    "ros-${ROS_DISTRO}-teleop-twist-keyboard" \
    && rm -rf /var/lib/apt/lists/*
COPY main.py ./
COPY config/ config/
COPY scripts/ scripts/
COPY common/ common/
COPY user/ user/
CMD ["python3", "main.py", "--entity", "user"]


FROM base AS test
RUN uv sync --frozen --no-cache --extra dev --no-install-project --active
COPY . .
CMD ["pytest"]
