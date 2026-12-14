from enum import StrEnum

from common.system_config import FrozenConfig


class IceCandidateType(StrEnum):
    HOST = "host"
    SRFLX = "srflx"
    PRFLX = "prflx"
    RELAY = "relay"


class IceRole(StrEnum):
    CONTROLLING = "controlling"
    CONTROLLED = "controlled"


class DtlsSetupRole(StrEnum):
    ACTPASS = "actpass"
    ACTIVE = "active"
    PASSIVE = "passive"


class IceCandidateInfo(FrozenConfig):
    ip: str
    port: int
    protocol: str
    candidate_type: IceCandidateType
    related_ip: str | None = None
    related_port: int | None = None


class IceCandidateSummary(FrozenConfig):
    host_count: int
    srflx_count: int
    prflx_count: int
    relay_count: int
    candidates: tuple[IceCandidateInfo, ...]


class IceSelectedPair(FrozenConfig):
    local: IceCandidateInfo
    remote: IceCandidateInfo
    role: IceRole


class SdpSummary(FrozenConfig):
    sdp_type: str
    ice_ufrag: str | None
    dtls_setup: DtlsSetupRole | None
    fingerprint_sha256: str | None
    max_message_size_bytes: int | None
    candidate_summary: IceCandidateSummary


class DtlsInfo(FrozenConfig):
    state: str
    cipher: str | None
    local_fingerprint_sha256: str | None
    remote_fingerprint_sha256: str | None


class SctpInfo(FrozenConfig):
    state: str
    port: int
    max_channels: int | None
    is_server: bool


class DataChannelInfo(FrozenConfig):
    label: str
    stream_id: int | None
    ready_state: str
    ordered: bool
    max_retransmits: int | None
    max_packet_life_time_ms: int | None
    buffered_amount_bytes: int


class PeerTransportSnapshot(FrozenConfig):
    peer_id: str
    connection_state: str
    ice_connection_state: str
    ice_gathering_state: str
    signaling_state: str
    selected_pair: IceSelectedPair | None
    dtls: DtlsInfo | None
    sctp: SctpInfo | None
    connect_duration_ms: float | None = None


class DataChannelMetricsSnapshot(FrozenConfig):
    peer_edge: str
    channel_label: str
    ready_state: str
    rtt_ms: float | None
    tx_messages_total: int
    rx_messages_total: int
    tx_bytes_total: int
    rx_bytes_total: int
    tx_messages_per_second: float
    rx_messages_per_second: float
    tx_bytes_per_second: float
    rx_bytes_per_second: float
    buffered_amount_bytes: int
