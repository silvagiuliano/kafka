from __future__ import annotations

import time
from dataclasses import dataclass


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
    now = int(time.time())
    last_poll = metrics.get_last_successful_poll()

    if last_poll <= 0:
        seconds_without_poll = 999999999
    else:
        seconds_without_poll = max(0, now - last_poll)

    poll_ok = seconds_without_poll <= settings.readiness_max_seconds_without_poll

    details = {
        "serviceRunning": is_running,
        "secondsWithoutPoll": seconds_without_poll,
        "maxSecondsWithoutPoll": settings.readiness_max_seconds_without_poll,
    }

    # readiness_max_seconds_without_message < 0 desliga a verificação (padrão).
    # Quando ligada, fica DOWN se algum tópico configurado passar do limite sem mensagem.
    messages_ok = True
    max_without_message = settings.readiness_max_seconds_without_message
    if max_without_message >= 0:
        stale_topics = {}
        for topic in settings.kafka_topics:
            last_message = metrics.get_last_message(topic)
            seconds = 999999999 if last_message <= 0 else max(0, now - last_message)
            if seconds > max_without_message:
                stale_topics[topic] = seconds
        messages_ok = not stale_topics
        details["maxSecondsWithoutMessage"] = max_without_message
        details["topicsWithoutMessage"] = stale_topics

    up = is_running and poll_ok and messages_ok

    return HealthStatus(
        status="UP" if up else "DOWN",
        details=details,
    )
