from collections.abc import Sequence
from typing import Any

from aiortc import RTCDataChannel, RTCPeerConnection

from common.data_transport.webrtc.webrtc_diagnostics_data_types import (
    DataChannelInfo,
    DtlsInfo,
    DtlsSetupRole,
    IceCandidateInfo,
    IceCandidateSummary,
    IceCandidateType,
    IceRole,
    IceSelectedPair,
    PeerTransportSnapshot,
    SctpInfo,
    SdpSummary,
)

SHORT_FINGERPRINT_CHARS = 17


class WebRtcDiagnostics:
    def format_ice_servers(self, ice_servers: Sequence[str]) -> str:
        if not ice_servers:
            return "none"
        sanitized = [self._sanitize_ice_url(url) for url in ice_servers]
        return ", ".join(sanitized)

    def parse_sdp(self, sdp: str, sdp_type: str) -> SdpSummary:
        ice_ufrag: str | None = None
        dtls_setup: DtlsSetupRole | None = None
        fingerprint_sha256: str | None = None
        max_message_size_bytes: int | None = None
        candidates: list[IceCandidateInfo] = []

        for raw_line in sdp.splitlines():
            line = raw_line.strip()
            if line.startswith("a=ice-ufrag:"):
                ice_ufrag = line.split(":", 1)[1]
            elif line.startswith("a=setup:"):
                dtls_setup = self._parse_dtls_setup(line.split(":", 1)[1])
            elif line.startswith("a=fingerprint:sha-256 "):
                fingerprint_sha256 = line.split(" ", 1)[1]
            elif line.startswith("a=max-message-size:"):
                max_message_size_bytes = self._parse_int(line.split(":", 1)[1])
            elif line.startswith("a=candidate:"):
                candidate = self._parse_sdp_candidate(line)
                if candidate is not None:
                    candidates.append(candidate)

        return SdpSummary(
            sdp_type=sdp_type,
            ice_ufrag=ice_ufrag,
            dtls_setup=dtls_setup,
            fingerprint_sha256=fingerprint_sha256,
            max_message_size_bytes=max_message_size_bytes,
            candidate_summary=self._summarize_candidates(candidates),
        )

    def inspect_peer(
        self,
        peer: RTCPeerConnection,
        peer_id: str,
        connect_duration_ms: float | None = None,
    ) -> PeerTransportSnapshot:
        return PeerTransportSnapshot(
            peer_id=peer_id,
            connection_state=str(peer.connectionState),
            ice_connection_state=str(peer.iceConnectionState),
            ice_gathering_state=str(peer.iceGatheringState),
            signaling_state=str(peer.signalingState),
            selected_pair=self._extract_selected_pair(peer),
            dtls=self._extract_dtls_info(peer),
            sctp=self._extract_sctp_info(peer),
            connect_duration_ms=connect_duration_ms,
        )

    def inspect_data_channel(self, channel: RTCDataChannel) -> DataChannelInfo:
        return DataChannelInfo(
            label=str(channel.label),
            stream_id=channel.id,
            ready_state=str(channel.readyState),
            ordered=bool(channel.ordered),
            max_retransmits=channel.maxRetransmits,
            max_packet_life_time_ms=channel.maxPacketLifeTime,
            buffered_amount_bytes=int(channel.bufferedAmount),
        )

    def format_sdp_summary(self, summary: SdpSummary, gather_duration_ms: float | None = None) -> str:
        parts: list[str] = []
        if gather_duration_ms is not None:
            parts.append(f"gather={gather_duration_ms:.1f}ms")
        if summary.ice_ufrag is not None:
            parts.append(f"ufrag={summary.ice_ufrag}")
        if summary.dtls_setup is not None:
            parts.append(f"setup={summary.dtls_setup.value}")
        counts = summary.candidate_summary
        parts.append(f"candidates={counts.host_count} host, {counts.srflx_count} srflx, {counts.relay_count} relay")
        if summary.max_message_size_bytes is not None:
            parts.append(f"max_msg={summary.max_message_size_bytes}B")
        return ", ".join(parts)

    def format_transport_snapshot(self, snapshot: PeerTransportSnapshot) -> str:
        header = f"Peer state: {snapshot.connection_state}"
        if snapshot.connect_duration_ms is not None:
            header = f"{header} in {snapshot.connect_duration_ms:.1f}ms"
        segments = [f"{header} (ice={snapshot.ice_connection_state}, gathering={snapshot.ice_gathering_state})"]

        if snapshot.selected_pair is not None:
            local = snapshot.selected_pair.local
            remote = snapshot.selected_pair.remote
            segments.append(
                f"path: {local.ip}:{local.port} ({local.candidate_type.value}) <-> "
                f"{remote.ip}:{remote.port} ({remote.candidate_type.value}) "
                f"[{local.protocol}, {snapshot.selected_pair.role.value}]"
            )

        if snapshot.dtls is not None:
            cipher = snapshot.dtls.cipher or "unknown"
            dtls_part = f"dtls={snapshot.dtls.state} cipher={cipher}"
            if snapshot.dtls.remote_fingerprint_sha256 is not None:
                short_fp = snapshot.dtls.remote_fingerprint_sha256[:SHORT_FINGERPRINT_CHARS]
                dtls_part = f"{dtls_part} remote_fp={short_fp}..."
            segments.append(dtls_part)

        if snapshot.sctp is not None:
            segments.append(f"sctp={snapshot.sctp.state} port={snapshot.sctp.port}")

        return " | ".join(segments)

    def format_data_channel(self, info: DataChannelInfo) -> str:
        return (
            f"Data channel open: label={info.label} id={info.stream_id} "
            f"ordered={info.ordered} max_retransmits={info.max_retransmits} "
            f"max_lifetime_ms={info.max_packet_life_time_ms} buffered={info.buffered_amount_bytes}B"
        )

    def _sanitize_ice_url(self, url: str) -> str:
        if "@" not in url or ":" not in url:
            return url
        scheme, remainder = url.split(":", 1)
        prefix = "//" if remainder.startswith("//") else ""
        stripped = remainder.removeprefix("//")
        if "@" in stripped:
            _, host_part = stripped.rsplit("@", 1)
            return f"{scheme}:{prefix}{host_part}"
        return url

    def _parse_dtls_setup(self, value: str) -> DtlsSetupRole | None:
        try:
            return DtlsSetupRole(value.lower())
        except ValueError:
            return None

    def _parse_int(self, value: str) -> int | None:
        try:
            return int(value)
        except ValueError:
            return None

    def _parse_sdp_candidate(self, line: str) -> IceCandidateInfo | None:
        parts = line.removeprefix("a=candidate:").split()
        if len(parts) < 8 or parts[6] != "typ":
            return None
        try:
            candidate_type = IceCandidateType(parts[7].lower())
            port = int(parts[5])
        except ValueError:
            return None

        related_ip: str | None = None
        related_port: int | None = None
        extras = parts[8:]
        for index in range(0, len(extras) - 1, 2):
            key, value = extras[index], extras[index + 1]
            if key == "raddr":
                related_ip = value
            elif key == "rport":
                related_port = self._parse_int(value)

        return IceCandidateInfo(
            ip=parts[4],
            port=port,
            protocol=parts[2].lower(),
            candidate_type=candidate_type,
            related_ip=related_ip,
            related_port=related_port,
        )

    def _summarize_candidates(self, candidates: Sequence[IceCandidateInfo]) -> IceCandidateSummary:
        host_count = sum(1 for item in candidates if item.candidate_type == IceCandidateType.HOST)
        srflx_count: int = sum(1 for item in candidates if item.candidate_type == IceCandidateType.SRFLX)
        prflx_count: int = sum(1 for item in candidates if item.candidate_type == IceCandidateType.PRFLX)
        relay_count = sum(1 for item in candidates if item.candidate_type == IceCandidateType.RELAY)
        return IceCandidateSummary(
            host_count=host_count,
            srflx_count=srflx_count,
            prflx_count=prflx_count,
            relay_count=relay_count,
            candidates=tuple(candidates),
        )

    def _extract_selected_pair(self, peer: RTCPeerConnection) -> IceSelectedPair | None:
        sctp = peer.sctp
        if sctp is None:
            return None
        ice = sctp.transport.transport
        connection = getattr(ice, "_connection", None)
        nominated = getattr(connection, "_nominated", None)
        if not isinstance(nominated, dict) or not nominated:
            return None
        pair = next(iter(nominated.values()))
        local_candidate = self._convert_aioice_candidate(getattr(pair, "local_candidate", None))
        remote_candidate = self._convert_aioice_candidate(getattr(pair, "remote_candidate", None))
        if local_candidate is None or remote_candidate is None:
            return None
        try:
            role = IceRole(str(ice.role).lower())
        except ValueError:
            return None
        return IceSelectedPair(local=local_candidate, remote=remote_candidate, role=role)

    def _convert_aioice_candidate(self, candidate: Any) -> IceCandidateInfo | None:
        if candidate is None:
            return None
        host = getattr(candidate, "host", None)
        port = getattr(candidate, "port", None)
        transport = getattr(candidate, "transport", None)
        raw_type = getattr(candidate, "type", None)
        if not isinstance(host, str) or not isinstance(port, int) or not isinstance(transport, str):
            return None
        if not isinstance(raw_type, str):
            return None
        try:
            candidate_type = IceCandidateType(raw_type.lower())
        except ValueError:
            return None
        related_ip = getattr(candidate, "related_address", None)
        related_port = getattr(candidate, "related_port", None)
        return IceCandidateInfo(
            ip=host,
            port=port,
            protocol=transport.lower(),
            candidate_type=candidate_type,
            related_ip=related_ip if isinstance(related_ip, str) else None,
            related_port=related_port if isinstance(related_port, int) else None,
        )

    def _extract_dtls_info(self, peer: RTCPeerConnection) -> DtlsInfo | None:
        sctp = peer.sctp
        if sctp is None:
            return None
        dtls = sctp.transport
        local_fp: str | None = None
        for fp in dtls.getLocalParameters().fingerprints:
            if fp.algorithm.lower() == "sha-256":
                local_fp = str(fp.value)
                break
        ssl_obj = getattr(dtls, "_ssl", None)
        raw_cipher = ssl_obj.get_cipher_name() if ssl_obj is not None and hasattr(ssl_obj, "get_cipher_name") else None
        cipher = raw_cipher if isinstance(raw_cipher, str) else None
        remote_fp = self._extract_remote_fingerprint(peer)
        return DtlsInfo(
            state=str(dtls.state),
            cipher=cipher,
            local_fingerprint_sha256=local_fp,
            remote_fingerprint_sha256=remote_fp,
        )

    def _extract_remote_fingerprint(self, peer: RTCPeerConnection) -> str | None:
        remote = peer.remoteDescription
        if remote is None:
            return None
        return self.parse_sdp(remote.sdp, remote.type).fingerprint_sha256

    def _extract_sctp_info(self, peer: RTCPeerConnection) -> SctpInfo | None:
        sctp = peer.sctp
        if sctp is None:
            return None
        raw_state = getattr(sctp, "state", "unknown")
        state = str(getattr(raw_state, "name", raw_state)).lower()
        return SctpInfo(
            state=state,
            port=int(sctp.port),
            max_channels=sctp.maxChannels,
            is_server=bool(sctp.is_server),
        )
