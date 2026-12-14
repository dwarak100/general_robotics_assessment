import threading
from typing import Any

import rclpy
from rclpy.executors import MultiThreadedExecutor
from rclpy.signals import SignalHandlerOptions
from rclpy.utilities import ok as rclpy_ok

from common.helpers import logger

SHUTDOWN_JOIN_TIMEOUT_S = 2.0


class RosNodeRunner:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._executor: Any = None
        self._thread: threading.Thread | None = None
        self._nodes: set[Any] = set()
        self._is_running = False

    def start(self) -> None:
        with self._lock:
            if self._is_running:
                return
            if not rclpy_ok():
                rclpy.init(signal_handler_options=SignalHandlerOptions.NO)
            self._executor = MultiThreadedExecutor()
            self._is_running = True
            self._thread = threading.Thread(
                target=self._spin_loop,
                name="ros-executor",
                daemon=True,
            )
            self._thread.start()
            logger.info("Started ROS 2 MultiThreadedExecutor thread")

    def add_node(self, node: Any) -> None:
        with self._lock:
            if not self._is_running or self._executor is None:
                raise RuntimeError("RosNodeRunner must be started before adding nodes")
            self._executor.add_node(node)
            self._nodes.add(node)

    def remove_node(self, node: Any) -> None:
        with self._lock:
            if node not in self._nodes:
                return
            self._nodes.discard(node)
            if self._executor is not None:
                self._executor.remove_node(node)
            node.destroy_node()

    def shutdown(self) -> None:
        with self._lock:
            if not self._is_running:
                return
            self._is_running = False
            executor = self._executor
            thread = self._thread
            remaining_nodes = list(self._nodes)
            self._nodes.clear()
            self._executor = None
            self._thread = None

        if executor is not None:
            executor.shutdown()
        if thread is not None and thread.is_alive():
            thread.join(timeout=SHUTDOWN_JOIN_TIMEOUT_S)
        for node in remaining_nodes:
            if executor is not None:
                executor.remove_node(node)
            node.destroy_node()
        if rclpy_ok():
            rclpy.shutdown()
        logger.info("Stopped ROS 2 MultiThreadedExecutor thread")

    def _spin_loop(self) -> None:
        executor = self._executor
        if executor is None:
            return
        try:
            executor.spin()
        except Exception as error:
            if self._is_running:
                logger.error(f"ROS 2 executor stopped unexpectedly: {error}")
