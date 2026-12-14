import argparse
import asyncio
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from common.data_transport.signaling import SignalingClient, SignalingMessageType  # noqa: E402
from common.system_config import SystemConfig, load_config  # noqa: E402

CONFIG_PATH = REPO_ROOT / "config" / "system_config.yaml"
RECONNECT_DELAY_S = 2.0
BYTES_PER_KILOBYTE = 1024.0


@dataclass
class _LogicalLink:
    link_label: str
    channel_label: str
    state: str
    rtt_samples_ms: list[float]
    tx_messages_per_second: float = 0.0
    rx_messages_per_second: float = 0.0
    tx_bytes_per_second: float = 0.0
    rx_bytes_per_second: float = 0.0
    buffered_amount_bytes: int = 0

    @property
    def average_rtt_ms(self) -> float | None:
        if not self.rtt_samples_ms:
            return None
        return sum(self.rtt_samples_ms) / len(self.rtt_samples_ms)


def _canonical_edge(peer_edge: str) -> str:
    for separator in ("->", "<-"):
        if separator in peer_edge:
            left, right = peer_edge.split(separator, 1)
            endpoints = sorted((left.strip(), right.strip()))
            return f"{endpoints[0]} <-> {endpoints[1]}"
    return peer_edge


def _format_rate(bytes_per_second: float) -> str:
    if bytes_per_second >= BYTES_PER_KILOBYTE:
        return f"{bytes_per_second / BYTES_PER_KILOBYTE:.2f} KB/s"
    return f"{bytes_per_second:.0f} B/s"


def _format_rtt(rtt_ms: float | None) -> str:
    if rtt_ms is None:
        return "-"
    return f"{rtt_ms:.2f}"


def _group_by_channel(reporters: dict[str, list[dict[str, Any]]]) -> dict[str, list[_LogicalLink]]:
    links_by_key: dict[tuple[str, str], _LogicalLink] = {}
    for channels in reporters.values():
        for row in channels:
            channel_label = str(row.get("channel_label", ""))
            link_label = _canonical_edge(str(row.get("peer_edge", "")))
            key = (channel_label, link_label)
            link = links_by_key.get(key)
            if link is None:
                link = _LogicalLink(
                    link_label=link_label,
                    channel_label=channel_label,
                    state=str(row.get("ready_state", "")),
                    rtt_samples_ms=[],
                )
                links_by_key[key] = link
            rtt = row.get("rtt_ms")
            if isinstance(rtt, (int, float)):
                link.rtt_samples_ms.append(float(rtt))
            link.tx_messages_per_second += float(row.get("tx_messages_per_second", 0.0))
            link.rx_messages_per_second += float(row.get("rx_messages_per_second", 0.0))
            link.tx_bytes_per_second += float(row.get("tx_bytes_per_second", 0.0))
            link.rx_bytes_per_second += float(row.get("rx_bytes_per_second", 0.0))
            link.buffered_amount_bytes = max(link.buffered_amount_bytes, int(row.get("buffered_amount_bytes", 0)))

    grouped: dict[str, list[_LogicalLink]] = defaultdict(list)
    for link in links_by_key.values():
        grouped[link.channel_label].append(link)
    for links in grouped.values():
        links.sort(key=lambda item: item.link_label)
    return dict(sorted(grouped.items()))


def _render_channel_section(channel_label: str, links: list[_LogicalLink]) -> list[str]:
    total_tx_msg = sum(link.tx_messages_per_second for link in links)
    total_rx_msg = sum(link.rx_messages_per_second for link in links)
    total_tx_bytes = sum(link.tx_bytes_per_second for link in links)
    total_rx_bytes = sum(link.rx_bytes_per_second for link in links)
    total_buf = sum(link.buffered_amount_bytes for link in links)
    suffix = "link" if len(links) == 1 else "links"
    header = f"[{channel_label}] ({len(links)} {suffix})"
    section = [
        (
            f"{header:<42} {'':<7} {'':>8} "
            f"{total_tx_msg:>7.1f} {total_rx_msg:>7.1f} "
            f"{_format_rate(total_tx_bytes):>10} {_format_rate(total_rx_bytes):>10} {total_buf:>7}"
        )
    ]
    for link in links:
        section.append(
            f"  {link.link_label:<40} "
            f"{link.state:<7} "
            f"{_format_rtt(link.average_rtt_ms):>8} "
            f"{link.tx_messages_per_second:>7.1f} "
            f"{link.rx_messages_per_second:>7.1f} "
            f"{_format_rate(link.tx_bytes_per_second):>10} "
            f"{_format_rate(link.rx_bytes_per_second):>10} "
            f"{link.buffered_amount_bytes:>7}"
        )
    section.append("")
    return section


def _render_table(url: str, reporters: dict[str, list[dict[str, Any]]]) -> str:
    grouped = _group_by_channel(reporters)
    total_links = sum(len(links) for links in grouped.values())
    lines = [
        f"WebRTC DataChannel Monitor | {url} | channels: {len(grouped)} | links: {total_links}",
        "",
        (
            f"{'Channel / Peer Link':<42} {'State':<7} {'RTT(ms)':>8} "
            f"{'TX/s':>7} {'RX/s':>7} {'TX Rate':>10} {'RX Rate':>10} {'Buf(B)':>7}"
        ),
        "-" * 106,
    ]
    if not grouped:
        lines.append("  (no active WebRTC data channels - waiting for a user to connect)")
    for channel_label, links in grouped.items():
        lines.extend(_render_channel_section(channel_label, links))
    return "\033[2J\033[H" + "\n".join(lines) + "\n"


async def _run_monitor(url: str, stop_event: asyncio.Event) -> None:
    client = SignalingClient()
    while not stop_event.is_set():
        try:
            async with client.connect(url) as connection:
                await connection.send({"type": SignalingMessageType.REGISTER_MONITOR})
                await connection.receive(SignalingMessageType.REGISTERED)
                async for message in connection.iter_messages():
                    if stop_event.is_set():
                        break
                    if message.get("type") == SignalingMessageType.METRICS_SNAPSHOT:
                        reporters = message.get("reporters", {})
                        if isinstance(reporters, dict):
                            sys.stdout.write(_render_table(url, reporters))
                            sys.stdout.flush()
        except ConnectionError as error:
            sys.stdout.write(f"\033[2J\033[HWebRTC DataChannel Monitor | reconnecting to {url}: {error}\n")
            sys.stdout.flush()
            await asyncio.sleep(RECONNECT_DELAY_S)


def main() -> None:
    parser = argparse.ArgumentParser(description="Live WebRTC DataChannel latency and throughput monitor.")
    parser.add_argument("--url", type=str, default=None, help="Cloud signaling WebSocket URL override")
    args = parser.parse_args()
    url = args.url if args.url else load_config(SystemConfig, CONFIG_PATH).cloud_service.signaling_url
    stop_event = asyncio.Event()
    try:
        asyncio.run(_run_monitor(url, stop_event))
    except KeyboardInterrupt:
        stop_event.set()
        return


if __name__ == "__main__":
    main()
