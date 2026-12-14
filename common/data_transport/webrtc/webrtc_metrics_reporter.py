import asyncio

from common.data_transport.signaling import SignalingConnection, SignalingMessageType
from common.data_transport.webrtc.aiortc_transport import AiortcTransport


class WebRtcMetricsReporter:
    def __init__(self, reporter_id: str, transport: AiortcTransport, report_interval_s: float = 1.0) -> None:
        self._reporter_id = reporter_id
        self._transport = transport
        self._report_interval_s = report_interval_s
        self._enabled = False
        self._task: asyncio.Task[None] | None = None

    def set_enabled(self, enabled: bool, connection: SignalingConnection) -> None:
        self._enabled = enabled
        if enabled:
            if self._task is None or self._task.done():
                self._task = asyncio.create_task(self._report_loop(connection))
        else:
            self.stop()

    def stop(self) -> None:
        self._enabled = False
        if self._task is not None and not self._task.done():
            self._task.cancel()
        self._task = None

    async def _report_loop(self, connection: SignalingConnection) -> None:
        try:
            while self._enabled and not connection.is_closed:
                snapshots = [snapshot.model_dump() for snapshot in self._transport.collect_channel_metrics()]
                await connection.send(
                    {
                        "type": SignalingMessageType.METRICS_REPORT,
                        "reporter_id": self._reporter_id,
                        "channels": snapshots,
                    }
                )
                await asyncio.sleep(self._report_interval_s)
        except (asyncio.CancelledError, ConnectionError):
            return
