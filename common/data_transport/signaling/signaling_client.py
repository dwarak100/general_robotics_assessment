from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiohttp import ClientError, ClientSession

from common.data_transport.signaling.signaling_connection import SignalingConnection


class SignalingClient:
    @asynccontextmanager
    async def connect(self, url: str) -> AsyncIterator[SignalingConnection]:
        try:
            async with ClientSession() as session, session.ws_connect(url) as socket:
                yield SignalingConnection(socket=socket, remote=url)
        except ClientError as error:
            raise ConnectionError(f"Cannot reach cloud ({error})") from error
