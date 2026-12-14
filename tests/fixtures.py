SAMPLE_SDP_OFFER = "\n".join(
    [
        "v=0",
        "o=- 123456 2 IN IP4 127.0.0.1",
        "s=-",
        "t=0 0",
        "m=application 9 UDP/DTLS/SCTP webrtc-datachannel",
        "c=IN IP4 127.0.0.1",
        "a=ice-ufrag:AbCd",
        "a=setup:actpass",
        "a=fingerprint:sha-256 AA:BB:CC:DD:EE:FF:00:11:22:33:44:55",
        "a=max-message-size:262144",
        "a=candidate:1 1 udp 2113937151 192.168.1.10 51234 typ host",
        "a=candidate:2 1 udp 1694498815 203.0.113.5 51235 typ srflx raddr 192.168.1.10 rport 51234",
        "a=candidate:3 1 udp 16777215 198.51.100.7 3478 typ relay raddr 203.0.113.5 rport 51235",
    ]
)

VALID_CONFIG_YAML = """
cloud_service:
  listen_host: "0.0.0.0"
  host: "127.0.0.1"
  port: 8000
webrtc:
  ice_servers: []
  metrics_report_interval_s: 1.0
  max_link_recovery_attempts: 3
  link_recovery_delay_s: 1.0
ros:
  qos_depth: 10
  service_timeout_s: 20.0
ros_topics:
  sensor_template: "robot/{robot_id}/sensor"
  command_template: "robot/{robot_id}/command"
  processed_template: "robot/{robot_id}/processed"
  status_template: "robot/{robot_id}/status"
"""

INVALID_CONFIG_CASES: tuple[tuple[str, str, str], ...] = (
    (
        "unknown_key",
        VALID_CONFIG_YAML + "\nextra_key: 123\n",
        "extra_key",
    ),
    (
        "missing_port",
        VALID_CONFIG_YAML.replace("  port: 8000\n", ""),
        "cloud_service.port",
    ),
    (
        "invalid_port_zero",
        VALID_CONFIG_YAML.replace("port: 8000", "port: 0"),
        "cloud_service.port",
    ),
    (
        "invalid_qos_depth_zero",
        VALID_CONFIG_YAML.replace("qos_depth: 10", "qos_depth: 0"),
        "ros.qos_depth",
    ),
)
