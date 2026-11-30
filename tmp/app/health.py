from __future__ import annotations

import time
from threading import Lock
from typing import Dict

from dataclasses import dataclass
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = Lock()
        self._initialized_topics: set[str] = set()

        self.topic_messages_received_total = Counter(
            "kafka_topic_messages_received_total",
            "Total de mensagens recebidas pelo monitor",
            ["topic"],
        )

        self.topic_last_message_unixtime = Gauge(
            "kafka_topic_last_message_unixtime",
            "Último timestamp Unix em que chegou mensagem no tópico",
            ["topic"],
        )

        self.topic_seconds_since_last_message = Gauge(
            "kafka_topic_seconds_since_last_message",
            "Segundos desde a última mensagem observada no tópico",
            ["topic"],
        )

        self.topic_last_poll_records = Gauge(
            "kafka_topic_last_poll_records",
            "Quantidade de registros recebidos no último poll por tópico",
            ["topic"],
        )

        self.monitor_last_successful_poll_unixtime = Gauge(
            "kafka_monitor_last_successful_poll_unixtime",
            "Último timestamp Unix de poll bem-sucedido",
        )

        self.monitor_consumer_loop_running = Gauge(
            "kafka_monitor_consumer_loop_running",
            "Indica se o loop do consumer está em execução (1/0)",
        )

        self.monitor_assigned_partitions = Gauge(
            "kafka_monitor_assigned_partitions",
            "Quantidade de partições atualmente atribuídas ao consumer",
        )

        self._last_message_by_topic: Dict[str, int] = {}
        self._last_successful_poll_epoch: int = 0

    def initialize_topic(self, topic: str) -> None:
        with self._lock:
            if topic in self._initialized_topics:
                return
            self._initialized_topics.add(topic)
            self.topic_last_message_unixtime.labels(topic=topic).set(0)
            self.topic_seconds_since_last_message.labels(topic=topic).set(-1)
            self.topic_last_poll_records.labels(topic=topic).set(0)
            self._last_message_by_topic[topic] = 0

    def increment_topic(self, topic: str, amount: float = 1.0) -> None:
        self.topic_messages_received_total.labels(topic=topic).inc(amount)

    def set_last_message(self, topic: str, epoch_seconds: int) -> None:
        self._last_message_by_topic[topic] = epoch_seconds
        self.topic_last_message_unixtime.labels(topic=topic).set(epoch_seconds)

    def get_last_message(self, topic: str) -> int:
        return self._last_message_by_topic.get(topic, 0)

    def set_seconds_since_last_message(self, topic: str, seconds: int) -> None:
        self.topic_seconds_since_last_message.labels(topic=topic).set(seconds)

    def set_last_poll_records(self, topic: str, count: int) -> None:
        self.topic_last_poll_records.labels(topic=topic).set(count)

    def set_last_successful_poll(self, epoch_seconds: int) -> None:
        self._last_successful_poll_epoch = epoch_seconds
        self.monitor_last_successful_poll_unixtime.set(epoch_seconds)

    def get_last_successful_poll(self) -> int:
        return self._last_successful_poll_epoch

    def set_consumer_loop_running(self, running: bool) -> None:
        self.monitor_consumer_loop_running.set(1 if running else 0)

    def set_assigned_partitions(self, count: int) -> None:
        self.monitor_assigned_partitions.set(count)

    @staticmethod
    def prometheus_payload() -> bytes:
        return generate_latest()

    @staticmethod
    def prometheus_content_type() -> str:
        return CONTENT_TYPE_LATEST

    @staticmethod
    def now_epoch() -> int:
        return int(time.time())
    




@dataclass
class HealthStatus:
    status: str
    details: dict


def liveness(is_running: bool) -> HealthStatus:
    return HealthStatus(
        status="UP" if is_running else "DOWN",
        details={"consumerLoopRunning": is_running},
    )


def readiness(
    *,
    is_running: bool,
    metrics,
    settings,
) -> HealthStatus:
    import time

    now = int(time.time())
    last_poll = metrics.get_last_successful_poll()

    if last_poll <= 0:
        seconds_without_poll = 999999999
    else:
        seconds_without_poll = max(0, now - last_poll)

    poll_ok = seconds_without_poll <= settings.readiness_max_seconds_without_poll
    up = is_running and poll_ok

    return HealthStatus(
        status="UP" if up else "DOWN",
        details={
            "serviceRunning": is_running,
            "secondsWithoutPoll": seconds_without_poll,
            "maxSecondsWithoutPoll": settings.readiness_max_seconds_without_poll,
        },
    )