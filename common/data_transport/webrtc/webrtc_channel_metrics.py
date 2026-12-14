import time
from dataclasses import dataclass, field
from typing import Any

from aiortc import RTCDataChannel, RTCPeerConnection

from common.data_transport.webrtc.webrtc_diagnostics_data_types import DataChannelMetricsSnapshot

MIN_SAMPLE_ELAPSED_S = 1e-6


def _payload_byte_length(payload: Any) -> int:
    if isinstance(payload, bytes):
        return len(payload)
    if isinstance(payload, str):
        return len(payload.encode("utf-8"))
    return len(str(payload).encode("utf-8"))


def _read_peer_rtt_ms(peer: RTCPeerConnection) -> float | None:
    sctp = getattr(peer, "sctp", None)
    srtt_seconds = getattr(sctp, "_srtt", None)
    if isinstance(srtt_seconds, (int, float)) and srtt_seconds > 0.0:
        return round(float(srtt_seconds) * 1000.0, 2)
    return None


@dataclass
class _TrackedChannel:
    peer: RTCPeerConnection
    peer_edge: str
    channel: RTCDataChannel
    tx_messages: int = 0
    rx_messages: int = 0
    tx_bytes: int = 0
    rx_bytes: int = 0
    last_tx_messages: int = 0
    last_rx_messages: int = 0
    last_tx_bytes: int = 0
    last_rx_bytes: int = 0
    last_sample_at: float = field(default_factory=time.monotonic)


class WebRtcChannelMetricsTracker:
    def __init__(self) -> None:
        self._channels: dict[int, _TrackedChannel] = {}

    def track_channel(self, peer: RTCPeerConnection, peer_edge: str, channel: RTCDataChannel) -> None:
        channel_key = id(channel)
        if channel_key in self._channels:
            return
        entry = _TrackedChannel(peer=peer, peer_edge=peer_edge, channel=channel)
        self._channels[channel_key] = entry
        original_send = channel.send

        def tracked_send(data: Any) -> None:
            entry.tx_messages += 1
            entry.tx_bytes += _payload_byte_length(data)
            original_send(data)

        def record_receive(data: Any) -> None:
            entry.rx_messages += 1
            entry.rx_bytes += _payload_byte_length(data)

        def remove_channel() -> None:
            self._channels.pop(channel_key, None)

        setattr(channel, "send", tracked_send)
        channel.on("message", record_receive)
        channel.on("close", remove_channel)

    def drop_peer(self, peer: RTCPeerConnection) -> None:
        stale_keys = [key for key, entry in self._channels.items() if entry.peer is peer]
        for key in stale_keys:
            self._channels.pop(key, None)

    def collect_snapshots(self) -> list[DataChannelMetricsSnapshot]:
        now = time.monotonic()
        snapshots: list[DataChannelMetricsSnapshot] = []
        for channel_key, entry in list(self._channels.items()):
            if entry.channel.readyState == "closed" or entry.peer.connectionState == "closed":
                self._channels.pop(channel_key, None)
                continue
            snapshots.append(self._build_snapshot(entry, now))
        return snapshots

    def _build_snapshot(self, entry: _TrackedChannel, now: float) -> DataChannelMetricsSnapshot:
        elapsed_s = max(now - entry.last_sample_at, MIN_SAMPLE_ELAPSED_S)
        tx_messages_rate = (entry.tx_messages - entry.last_tx_messages) / elapsed_s
        rx_messages_rate = (entry.rx_messages - entry.last_rx_messages) / elapsed_s
        tx_bytes_rate = (entry.tx_bytes - entry.last_tx_bytes) / elapsed_s
        rx_bytes_rate = (entry.rx_bytes - entry.last_rx_bytes) / elapsed_s
        entry.last_tx_messages = entry.tx_messages
        entry.last_rx_messages = entry.rx_messages
        entry.last_tx_bytes = entry.tx_bytes
        entry.last_rx_bytes = entry.rx_bytes
        entry.last_sample_at = now
        return DataChannelMetricsSnapshot(
            peer_edge=entry.peer_edge,
            channel_label=entry.channel.label,
            ready_state=entry.channel.readyState,
            rtt_ms=_read_peer_rtt_ms(entry.peer),
            tx_messages_total=entry.tx_messages,
            rx_messages_total=entry.rx_messages,
            tx_bytes_total=entry.tx_bytes,
            rx_bytes_total=entry.rx_bytes,
            tx_messages_per_second=round(tx_messages_rate, 2),
            rx_messages_per_second=round(rx_messages_rate, 2),
            tx_bytes_per_second=round(tx_bytes_rate, 1),
            rx_bytes_per_second=round(rx_bytes_rate, 1),
            buffered_amount_bytes=int(entry.channel.bufferedAmount),
        )
