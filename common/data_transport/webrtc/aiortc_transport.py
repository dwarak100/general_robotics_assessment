"""ROS-free WebRTC peer and DataChannel transport wrapper backed by aiortc.

Assumptions:
- All DataChannels use default ordered, reliable SCTP delivery and DTLS encryption.
- aiortc finishes ICE candidate gathering before setLocalDescription returns, so one OFFER
  and one ANSWER carry all candidates with no trickle ICE signaling.
- webrtc.ice_servers is empty by default for local and same-LAN runs so aiortc does not
  depend on external STUN servers; cross-NAT runs add STUN/TURN URLs in system_config.yaml.
"""

import time
from collections.abc import Callable
from typing import Any

from aiortc import RTCConfiguration, RTCDataChannel, RTCIceServer, RTCPeerConnection, RTCSessionDescription

from common.data_transport.webrtc.webrtc_channel_metrics import WebRtcChannelMetricsTracker
from common.data_transport.webrtc.webrtc_diagnostics import WebRtcDiagnostics
from common.data_transport.webrtc.webrtc_diagnostics_data_types import DataChannelMetricsSnapshot
from common.helpers import logger
from common.system_config import WebRtcConfig


class AiortcTransport:
    def __init__(self, config: WebRtcConfig) -> None:
        self._config = config
        self._diagnostics = WebRtcDiagnostics()
        self._channel_metrics = WebRtcChannelMetricsTracker()
        self._handshake_started_at: dict[int, float] = {}

    def create_peer(
        self,
        peer_id: str,
        on_connected: Callable[[RTCPeerConnection], None] | None = None,
        on_failed: Callable[[RTCPeerConnection], None] | None = None,
    ) -> RTCPeerConnection:
        ice_servers: list[Any] = [RTCIceServer(urls=url) for url in self._config.ice_servers]
        peer = RTCPeerConnection(RTCConfiguration(iceServers=ice_servers))
        servers_text = self._diagnostics.format_ice_servers(self._config.ice_servers)
        logger.info(f"[{peer_id}] Created peer (ice_servers={servers_text})")

        @peer.on("iceconnectionstatechange")
        def log_ice_state() -> None:
            if peer.iceConnectionState in {"failed", "disconnected"}:
                logger.warning(f"[{peer_id}] ICE state: {peer.iceConnectionState}")
            else:
                logger.debug(f"[{peer_id}] ICE state: {peer.iceConnectionState}")

        @peer.on("connectionstatechange")
        def log_connection_state() -> None:
            state = peer.connectionState
            if state == "connected":
                started = self._handshake_started_at.get(id(peer))
                duration_ms = (time.monotonic() - started) * 1000.0 if started is not None else None
                snapshot = self._diagnostics.inspect_peer(peer, peer_id, connect_duration_ms=duration_ms)
                logger.info(f"[{peer_id}] {self._diagnostics.format_transport_snapshot(snapshot)}")
                if on_connected is not None:
                    on_connected(peer)
            elif state == "failed":
                snapshot = self._diagnostics.inspect_peer(peer, peer_id)
                logger.error(f"[{peer_id}] {self._diagnostics.format_transport_snapshot(snapshot)}")
                if on_failed is not None:
                    on_failed(peer)
            else:
                if state == "closed":
                    self._handshake_started_at.pop(id(peer), None)
                    self._channel_metrics.drop_peer(peer)
                logger.info(f"[{peer_id}] Peer state: {state} (ice={peer.iceConnectionState})")

        return peer

    def create_data_channel(
        self,
        peer: RTCPeerConnection,
        label: str,
        peer_id: str,
        on_open: Callable[[RTCDataChannel], None] | None = None,
        on_message: Callable[[Any], None] | None = None,
    ) -> RTCDataChannel:
        channel = peer.createDataChannel(label)
        self._channel_metrics.track_channel(peer, peer_id, channel)

        @channel.on("open")
        def handle_open() -> None:
            info = self._diagnostics.inspect_data_channel(channel)
            logger.info(f"[{peer_id}] {self._diagnostics.format_data_channel(info)}")
            if on_open is not None:
                on_open(channel)

        if on_message is not None:
            channel.on("message", on_message)
        return channel

    def on_data_channel(
        self,
        peer: RTCPeerConnection,
        peer_id: str,
        handler: Callable[[RTCDataChannel], None],
    ) -> None:
        @peer.on("datachannel")
        def handle_channel(channel: RTCDataChannel) -> None:
            self._channel_metrics.track_channel(peer, peer_id, channel)
            info = self._diagnostics.inspect_data_channel(channel)
            logger.info(f"[{peer_id}] {self._diagnostics.format_data_channel(info)}")
            handler(channel)

    def collect_channel_metrics(self) -> list[DataChannelMetricsSnapshot]:
        return self._channel_metrics.collect_snapshots()

    async def create_offer(self, peer: RTCPeerConnection, peer_id: str) -> str:
        self._handshake_started_at[id(peer)] = time.monotonic()
        gather_start = time.monotonic()
        await peer.setLocalDescription(await peer.createOffer())
        gather_ms = (time.monotonic() - gather_start) * 1000.0

        local_sdp = peer.localDescription.sdp
        offer_summary = self._diagnostics.parse_sdp(local_sdp, "offer")
        logger.info(f"[{peer_id}] Offer created ({self._diagnostics.format_sdp_summary(offer_summary, gather_ms)})")
        logger.debug(f"[{peer_id}] Local offer SDP:\n{local_sdp}")
        return str(local_sdp)

    async def apply_answer(self, peer: RTCPeerConnection, peer_id: str, answer_sdp: str) -> None:
        answer_summary = self._diagnostics.parse_sdp(answer_sdp, "answer")
        logger.info(f"[{peer_id}] Answer received ({self._diagnostics.format_sdp_summary(answer_summary)})")
        logger.debug(f"[{peer_id}] Remote answer SDP:\n{answer_sdp}")
        await peer.setRemoteDescription(RTCSessionDescription(sdp=answer_sdp, type="answer"))

    async def create_answer(self, peer: RTCPeerConnection, peer_id: str, offer_sdp: str) -> str:
        self._handshake_started_at[id(peer)] = time.monotonic()
        offer_summary = self._diagnostics.parse_sdp(offer_sdp, "offer")
        logger.info(f"[{peer_id}] Offer received ({self._diagnostics.format_sdp_summary(offer_summary)})")
        logger.debug(f"[{peer_id}] Remote offer SDP:\n{offer_sdp}")

        await peer.setRemoteDescription(RTCSessionDescription(sdp=offer_sdp, type="offer"))
        gather_start = time.monotonic()
        await peer.setLocalDescription(await peer.createAnswer())
        gather_ms = (time.monotonic() - gather_start) * 1000.0

        answer_sdp = peer.localDescription.sdp
        answer_summary = self._diagnostics.parse_sdp(answer_sdp, "answer")
        logger.info(f"[{peer_id}] Answer created ({self._diagnostics.format_sdp_summary(answer_summary, gather_ms)})")
        logger.debug(f"[{peer_id}] Local answer SDP:\n{answer_sdp}")
        return str(answer_sdp)
