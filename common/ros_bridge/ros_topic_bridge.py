"""Container-local ROS 2 topic, service, and parameter bridge for asyncio managers.

Assumptions:
- ROS 2 runs strictly inside each container over a local rmw_zenohd Unix socket and never
  crosses the network; cross-container traffic flows exclusively over WebRTC or WebSocket.
- Telemetry and status topics use DiagnosticStatus in local ROS 2 for readable CLI output
  while carrying JSON strings on the WebRTC wire; commands use String JSON and Twist.
- ReentrantCallbackGroup is used so blocking service bridges (up to ros.service_timeout_s)
  do not stall concurrent topic callbacks on the same node.
"""

import asyncio
import concurrent.futures
import re
import threading
from collections.abc import Callable, Coroutine
from typing import Any

from diagnostic_msgs.msg import DiagnosticStatus
from geometry_msgs.msg import Twist
from rcl_interfaces.msg import SetParametersResult
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.node import Node
from rclpy.utilities import ok as rclpy_ok
from std_msgs.msg import String
from std_srvs.srv import Trigger

from common.helpers import logger
from common.ros_bridge.ros_data_types import TriggerServiceResult
from common.ros_bridge.ros_message_codec import diagnostic_status_to_json, json_to_diagnostic_status
from common.ros_bridge.ros_node_runner import RosNodeRunner
from common.system_config import RosConfig

DEFAULT_QOS_DEPTH = 10
DEFAULT_SERVICE_TIMEOUT_S = 20.0
NODE_NAME_SANITIZE_PATTERN = re.compile(r"[^a-zA-Z0-9_]")


def _sanitize_node_name(raw_name: str) -> str:
    sanitized = NODE_NAME_SANITIZE_PATTERN.sub("_", raw_name).strip("_")
    if not sanitized or sanitized[0].isdigit():
        return f"node_{sanitized}"
    return sanitized


def _normalize_topic(topic: str) -> str:
    return topic if topic.startswith("/") else f"/{topic}"


class RosTopicBridge:
    def __init__(self, runner: RosNodeRunner, node_name: str, ros_config: RosConfig | None = None) -> None:
        self._runner = runner
        self._node_name = _sanitize_node_name(node_name)
        self._qos_depth = ros_config.qos_depth if ros_config is not None else DEFAULT_QOS_DEPTH
        self._service_timeout_s = ros_config.service_timeout_s if ros_config is not None else DEFAULT_SERVICE_TIMEOUT_S
        self._node: Any = Node(self._node_name)
        self._callback_group: Any = ReentrantCallbackGroup()
        self._lock = threading.Lock()
        self._publishers: dict[str, Any] = {}
        self._subscriptions: dict[str, Any] = {}
        self._services: dict[str, Any] = {}
        self._is_closed = False
        self._runner.add_node(self._node)
        logger.info(f"[{self._node_name}] ROS 2 node registered")

    @property
    def node_name(self) -> str:
        return self._node_name

    def publish_json(self, topic: str, payload: str) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            if self._is_closed or not rclpy_ok():
                return
            publisher = self._publishers.get(normalized_topic)
            if publisher is None:
                publisher = self._node.create_publisher(String, normalized_topic, self._qos_depth)
                self._publishers[normalized_topic] = publisher
                logger.info(f"[{self._node_name}] Created ROS 2 publisher on {normalized_topic}")
            message = String()
            message.data = payload
            publisher.publish(message)

    def publish_diagnostic(self, topic: str, payload: str) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            if self._is_closed or not rclpy_ok():
                return
            publisher = self._publishers.get(normalized_topic)
            if publisher is None:
                publisher = self._node.create_publisher(DiagnosticStatus, normalized_topic, self._qos_depth)
                self._publishers[normalized_topic] = publisher
                logger.info(f"[{self._node_name}] Created ROS 2 DiagnosticStatus publisher on {normalized_topic}")
            publisher.publish(json_to_diagnostic_status(self._node_name, payload))

    def publish_twist(self, topic: str, linear_x: float, angular_z: float) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            if self._is_closed or not rclpy_ok():
                return
            publisher = self._publishers.get(normalized_topic)
            if publisher is None:
                publisher = self._node.create_publisher(Twist, normalized_topic, self._qos_depth)
                self._publishers[normalized_topic] = publisher
                logger.info(f"[{self._node_name}] Created ROS 2 Twist publisher on {normalized_topic}")
            message = Twist()
            message.linear.x = float(linear_x)
            message.angular.z = float(angular_z)
            publisher.publish(message)

    def unpublish(self, topic: str) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            publisher = self._publishers.pop(normalized_topic, None)
            if publisher is None or self._is_closed:
                return
            self._node.destroy_publisher(publisher)
        logger.info(f"[{self._node_name}] Removed ROS 2 publisher on {normalized_topic}")

    def subscribe_json(
        self,
        topic: str,
        loop: asyncio.AbstractEventLoop,
        callback: Callable[[str], None],
    ) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            if self._is_closed or normalized_topic in self._subscriptions:
                return

            def on_ros_message(ros_message: Any) -> None:
                payload = str(ros_message.data)
                if not loop.is_closed():
                    loop.call_soon_threadsafe(callback, payload)

            subscription = self._node.create_subscription(
                String,
                normalized_topic,
                on_ros_message,
                self._qos_depth,
                callback_group=self._callback_group,
            )
            self._subscriptions[normalized_topic] = subscription
            logger.info(f"[{self._node_name}] Subscribed to ROS 2 topic {normalized_topic}")

    def subscribe_diagnostic(
        self,
        topic: str,
        loop: asyncio.AbstractEventLoop,
        callback: Callable[[str], None],
    ) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            if self._is_closed or normalized_topic in self._subscriptions:
                return

            def on_ros_message(ros_message: Any) -> None:
                payload = diagnostic_status_to_json(ros_message)
                if not loop.is_closed():
                    loop.call_soon_threadsafe(callback, payload)

            subscription = self._node.create_subscription(
                DiagnosticStatus,
                normalized_topic,
                on_ros_message,
                self._qos_depth,
                callback_group=self._callback_group,
            )
            self._subscriptions[normalized_topic] = subscription
            logger.info(f"[{self._node_name}] Subscribed to ROS 2 DiagnosticStatus topic {normalized_topic}")

    def subscribe_twist(
        self,
        topic: str,
        loop: asyncio.AbstractEventLoop,
        callback: Callable[[float, float], None],
    ) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            if self._is_closed or normalized_topic in self._subscriptions:
                return

            def on_ros_message(ros_message: Any) -> None:
                linear_x = float(ros_message.linear.x)
                angular_z = float(ros_message.angular.z)
                if not loop.is_closed():
                    loop.call_soon_threadsafe(callback, linear_x, angular_z)

            subscription = self._node.create_subscription(
                Twist,
                normalized_topic,
                on_ros_message,
                self._qos_depth,
                callback_group=self._callback_group,
            )
            self._subscriptions[normalized_topic] = subscription
            logger.info(f"[{self._node_name}] Subscribed to ROS 2 Twist topic {normalized_topic}")

    def unsubscribe(self, topic: str) -> None:
        normalized_topic = _normalize_topic(topic)
        with self._lock:
            subscription = self._subscriptions.pop(normalized_topic, None)
            if subscription is None or self._is_closed:
                return
            self._node.destroy_subscription(subscription)
        logger.info(f"[{self._node_name}] Unsubscribed from ROS 2 topic {normalized_topic}")

    def register_trigger_service(
        self,
        service_name: str,
        loop: asyncio.AbstractEventLoop,
        handler: Callable[[], Coroutine[Any, Any, TriggerServiceResult]],
        timeout_s: float | None = None,
    ) -> None:
        normalized_name = _normalize_topic(service_name)
        resolved_timeout_s = timeout_s if timeout_s is not None else self._service_timeout_s
        with self._lock:
            if self._is_closed or normalized_name in self._services:
                return

            def on_service_request(_request: Any, response: Any) -> Any:
                result = self._invoke_async_service(normalized_name, loop, handler, resolved_timeout_s)
                response.success = result.success
                response.message = result.message
                return response

            service = self._node.create_service(
                Trigger,
                normalized_name,
                on_service_request,
                callback_group=self._callback_group,
            )
            self._services[normalized_name] = service
            logger.info(f"[{self._node_name}] Registered ROS 2 service {normalized_name}")

    def unregister_service(self, service_name: str) -> None:
        normalized_name = _normalize_topic(service_name)
        with self._lock:
            service = self._services.pop(normalized_name, None)
            if service is None or self._is_closed:
                return
            self._node.destroy_service(service)
        logger.info(f"[{self._node_name}] Unregistered ROS 2 service {normalized_name}")

    def register_string_parameter_handler(
        self,
        parameter_name: str,
        loop: asyncio.AbstractEventLoop,
        handler: Callable[[str], Coroutine[Any, Any, TriggerServiceResult]],
        timeout_s: float | None = None,
    ) -> None:
        resolved_timeout_s = timeout_s if timeout_s is not None else self._service_timeout_s
        with self._lock:
            if self._is_closed:
                return
            self._node.declare_parameter(parameter_name, "")

            def on_parameters(parameters: list[Any]) -> Any:
                for parameter in parameters:
                    if parameter.name != parameter_name:
                        continue
                    value = str(parameter.value)

                    async def invoke_handler() -> TriggerServiceResult:
                        return await handler(value)

                    result = self._invoke_async_service(
                        f"param:{parameter_name}",
                        loop,
                        invoke_handler,
                        resolved_timeout_s,
                    )
                    return SetParametersResult(successful=result.success, reason=result.message)
                return SetParametersResult(successful=True)

            self._node.add_on_set_parameters_callback(on_parameters)
            logger.info(f"[{self._node_name}] Registered ROS 2 parameter handler '{parameter_name}'")

    def close(self) -> None:
        with self._lock:
            if self._is_closed:
                return
            self._is_closed = True
            self._publishers.clear()
            self._subscriptions.clear()
            self._services.clear()
        self._runner.remove_node(self._node)
        logger.info(f"[{self._node_name}] ROS 2 node removed")

    def _invoke_async_service(
        self,
        service_name: str,
        loop: asyncio.AbstractEventLoop,
        handler: Callable[[], Coroutine[Any, Any, TriggerServiceResult]],
        timeout_s: float,
    ) -> TriggerServiceResult:
        if loop.is_closed():
            return TriggerServiceResult(success=False, message="Event loop is closed")
        future = asyncio.run_coroutine_threadsafe(handler(), loop)
        try:
            return future.result(timeout=timeout_s)
        except concurrent.futures.TimeoutError:
            future.cancel()
            return TriggerServiceResult(
                success=False,
                message=f"Service '{service_name}' timed out after {timeout_s:.1f}s",
            )
        except Exception as error:
            return TriggerServiceResult(success=False, message=str(error))
