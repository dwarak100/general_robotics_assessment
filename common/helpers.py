import asyncio
import logging
import os
import signal
import sys
import time
from datetime import timedelta
from enum import StrEnum
from typing import Any, Coroutine

LOG_FORMAT = "%(delta)s %(levelname)s [%(filename)s:%(lineno)d] %(message)s"


class LoggingColor(StrEnum):
    RED = "\x1b[31;20m"
    GREEN = "\x1b[32;20m"
    YELLOW = "\x1b[33;20m"
    BLUE = "\x1b[34;20m"
    RESET = "\x1b[0m"


class ElapsedFormatter(logging.Formatter):
    COLORS = {
        "DEBUG": LoggingColor.BLUE,
        "INFO": LoggingColor.GREEN,
        "WARNING": LoggingColor.YELLOW,
        "ERROR": LoggingColor.RED,
        "CRITICAL": LoggingColor.RED,
    }

    def __init__(self, fmt: str) -> None:
        super().__init__(fmt)
        self.start_time = time.time()

    def format(self, record: logging.LogRecord) -> str:
        original_levelname = record.levelname
        if record.levelname in self.COLORS:
            record.levelname = f"{self.COLORS[record.levelname]}{record.levelname}{LoggingColor.RESET}"
        record.delta = timedelta(seconds=record.created - self.start_time)
        try:
            return super().format(record)
        finally:
            record.levelname = original_levelname


def _resolve_log_level() -> int:
    level_name = os.environ.get("LOG_LEVEL", "INFO").upper()
    resolved = getattr(logging, level_name, logging.INFO)
    return resolved if isinstance(resolved, int) else logging.INFO


_log_level = _resolve_log_level()
logger = logging.getLogger("common")
logger.setLevel(_log_level)
logger.propagate = True

handler = logging.StreamHandler(sys.stdout)
handler.setLevel(_log_level)
handler.setFormatter(ElapsedFormatter(LOG_FORMAT))
logger.addHandler(handler)

logging.getLogger("aioice").setLevel(logging.WARNING)


async def run_until_either_ends(*coroutines: Coroutine[Any, Any, None]) -> None:
    tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    for task in done:
        task.result()


def run_with_graceful_shutdown(coroutine: Coroutine[Any, Any, None]) -> bool:
    stop_requested = False

    async def _runner() -> None:
        nonlocal stop_requested
        task = asyncio.create_task(coroutine)
        loop = asyncio.get_running_loop()

        def _request_stop() -> None:
            nonlocal stop_requested
            stop_requested = True
            task.cancel()

        for signal_number in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(signal_number, _request_stop)
            except NotImplementedError:
                pass
        try:
            await task
        except asyncio.CancelledError:
            if not stop_requested:
                raise

    asyncio.run(_runner())
    return stop_requested
