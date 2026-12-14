from collections.abc import Awaitable, Callable

from aiohttp import WSCloseCode, web

from common.data_transport.signaling.signaling_connection import SignalingConnection
from common.helpers import logger

ConnectionHandler = Callable[[SignalingConnection], Awaitable[None]]
LifecycleHook = Callable[[], Awaitable[None]]


class SignalingServer:
    def __init__(
        self,
        host: str,
        port: int,
        path: str,
        on_connection: ConnectionHandler,
        on_start: LifecycleHook | None = None,
        on_shutdown: LifecycleHook | None = None,
        heartbeat_s: float | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._path = path
        self._on_connection = on_connection
        self._on_start = on_start
        self._on_shutdown = on_shutdown
        self._heartbeat_s = heartbeat_s
        self._active_sockets: set[web.WebSocketResponse] = set()
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    def run(self) -> None:
        app = self._build_app()
        logger.info(f"Listening for signaling on ws://{self._host}:{self._port}{self._path}")
        web.run_app(app, host=self._host, port=self._port, print=None)

    async def start(self) -> int:
        app = self._build_app()
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, host=self._host, port=self._port)
        await site.start()
        self._runner = runner
        self._site = site
        sockets = getattr(site._server, "sockets", None) or []
        bound_port = int(sockets[0].getsockname()[1]) if sockets else self._port
        logger.info(f"Listening for signaling on ws://{self._host}:{bound_port}{self._path}")
        return bound_port

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
            self._site = None

    def _build_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get(self._path, self._handle_websocket)
        if self._on_start is not None:
            app.on_startup.append(self._handle_startup)
        app.on_shutdown.append(self._handle_shutdown)
        return app

    async def _handle_startup(self, _app: web.Application) -> None:
        if self._on_start is not None:
            await self._on_start()

    async def _handle_shutdown(self, _app: web.Application) -> None:
        if self._on_shutdown is not None:
            await self._on_shutdown()
        for socket in list(self._active_sockets):
            await socket.close(code=WSCloseCode.GOING_AWAY, message=b"Server shutdown")

    async def _handle_websocket(self, request: web.Request) -> web.WebSocketResponse:
        socket = web.WebSocketResponse(heartbeat=self._heartbeat_s)
        await socket.prepare(request)
        self._active_sockets.add(socket)
        try:
            remote = request.remote or "unknown"
            connection = SignalingConnection(socket=socket, remote=remote)
            await self._on_connection(connection)
        finally:
            self._active_sockets.discard(socket)
        return socket
