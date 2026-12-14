import json
from collections.abc import AsyncIterator
from typing import Any

from aiohttp import ClientWebSocketResponse, WSMsgType, web

from common.helpers import logger

WebSocketLike = web.WebSocketResponse | ClientWebSocketResponse


class SignalingConnection:
    def __init__(self, socket: WebSocketLike, remote: str) -> None:
        self._socket = socket
        self._remote = remote

    @property
    def remote(self) -> str:
        return self._remote

    @property
    def is_closed(self) -> bool:
        return bool(self._socket.closed)

    async def send(self, message: dict[str, Any]) -> None:
        if not self._socket.closed:
            await self._socket.send_json(message)

    async def close(self, message: bytes = b"") -> None:
        if not self._socket.closed:
            await self._socket.close(message=message)

    async def receive_any(self) -> dict[str, Any]:
        frame = await self._socket.receive()
        if frame.type != WSMsgType.TEXT:
            raise ConnectionError(f"Expected JSON text frame, got WebSocket frame {frame.type}")
        payload: Any = json.loads(frame.data)
        if not isinstance(payload, dict) or not isinstance(payload.get("type"), str):
            raise ValueError(f"Expected signaling JSON object with 'type', got: {payload}")
        return payload

    async def receive(self, expected_type: str) -> dict[str, Any]:
        payload = await self.receive_any()
        if payload.get("type") != expected_type:
            raise ValueError(f"Expected a '{expected_type}' signaling message, got: {payload}")
        return payload

    async def iter_messages(self) -> AsyncIterator[dict[str, Any]]:
        async for frame in self._socket:
            if frame.type != WSMsgType.TEXT:
                continue
            try:
                payload: Any = json.loads(frame.data)
            except json.JSONDecodeError as error:
                logger.warning(f"Ignoring malformed JSON frame from {self._remote}: {error}")
                continue
            if isinstance(payload, dict) and isinstance(payload.get("type"), str):
                yield payload
            else:
                logger.warning(f"Ignoring invalid signaling payload from {self._remote}: {payload}")

    async def wait_closed(self) -> None:
        async for _ in self._socket:
            pass
