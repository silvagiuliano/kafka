from __future__ import annotations

import json
import logging
import time
from threading import Lock
from typing import Any, Dict

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Summary, generate_latest


LOG = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Leitura de spans OTLP (JSON) publicados pelo NiFi
# ---------------------------------------------------------------------------

def _otlp_value(value: Any) -> Any:
    """Extrai o valor de um AnyValue OTLP. intValue vem como string no JSON."""
    if not isinstance(value, dict):
        return None
    if "stringValue" in value:
        return value["stringValue"]
    if "intValue" in value:
        return int(value["intValue"])
    if "doubleValue" in value:
        return float(value["doubleValue"])
    if "boolValue" in value:
        return bool(value["boolValue"])
    return None


def _otlp_attributes(attributes: Any) -> dict[str, Any]:
    if not isinstance(attributes, list):
        return {}
    return {
        a["key"]: _otlp_value(a.get("value"))
        for a in attributes
        if isinstance(a, dict) and "key" in a
    }


# Motivos de descarte de mensagens que não são OTLP válido
DISCARD_EMPTY = "empty"              # payload vazio
DISCARD_INVALID_JSON = "invalid_json"  # não é JSON (ou não é UTF-8)
DISCARD_NOT_OTLP = "not_otlp"        # JSON sem "resourceSpans"
DISCARD_NO_SPANS = "no_spans"        # OTLP sem nenhum span aproveitável
_DISCARD_REASONS = (DISCARD_EMPTY, DISCARD_INVALID_JSON, DISCARD_NOT_OTLP, DISCARD_NO_SPANS)


# Rótulos de baixa cardinalidade aplicados às métricas de span.
# traceId, spanId, flowfile.uuid, output.filename e partition ficam de fora
# porque mudam a cada mensagem e criariam uma série nova por mensagem.
_SPAN_LABELS: tuple[tuple[str, str | None, str | None], ...] = (
    # (rótulo, origem, chave OTLP)
    ("topic", None, None),
    ("service_name", "resource", "service.name"),
    ("service_namespace", "resource", "service.namespace"),
    ("environment", "resource", "deployment.environment.name"),
    ("flow", "span", "nifi.flow.name"),
    ("processor", "span", "nifi.processor.name"),
    ("nifi_status", "span", "nifi.status"),
    ("destination", "span", "messaging.destination.name"),
)
_SPAN_LABEL_NAMES = [name for name, _, _ in _SPAN_LABELS]

# atributo OTLP -> campo agregado na janela (persistido no SQLite)
_SPAN_WINDOW_FIELDS = {
    "nifi.processor.flowfiles": "flowfiles",
    "nifi.processor.bytes": "bytes",
    "nifi.record.count": "records",
    "nifi.bad_date.count": "bad_dates",
}


def _new_span_window_row() -> dict[str, float]:
    return {
        "spans": 0,
        "spans_error": 0,
        "flowfiles": 0,
        "bytes": 0,
        "records": 0,
        "bad_dates": 0,
        "duration_sum_seconds": 0.0,
        "duration_max_seconds": 0.0,
    }

_SPAN_STATUS = {0: "unset", 1: "ok", 2: "error"}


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

        # --- Métricas extraídas do payload (spans OTLP do NiFi) ---

        self.payload_discarded_total = Counter(
            "kafka_payload_discarded_total",
            "Mensagens descartadas por não serem OTLP válido, por motivo",
            ["topic", "reason"],
        )

        self.nifi_spans_invalid_total = Counter(
            "nifi_spans_invalid_total",
            "Spans ignorados por estarem malformados dentro de uma mensagem OTLP",
            ["topic"],
        )

        self.nifi_spans_total = Counter(
            "nifi_spans_total",
            "Spans recebidos, por status do span OTLP",
            _SPAN_LABEL_NAMES + ["span_status"],
        )

        self.nifi_span_duration_seconds = Summary(
            "nifi_span_duration_seconds",
            "Duração dos spans (endTime - startTime)",
            _SPAN_LABEL_NAMES,
        )

        self.nifi_span_last_duration_seconds = Gauge(
            "nifi_span_last_duration_seconds",
            "Duração do último span recebido",
            _SPAN_LABEL_NAMES,
        )

        self.nifi_span_last_end_timestamp_seconds = Gauge(
            "nifi_span_last_end_timestamp_seconds",
            "Epoch de término do último span recebido",
            _SPAN_LABEL_NAMES,
        )

        # atributo inteiro do span -> contador somado
        self._span_sum_counters: Dict[str, Counter] = {
            "nifi.processor.flowfiles": Counter(
                "nifi_processor_flowfiles_total", "FlowFiles processados", _SPAN_LABEL_NAMES
            ),
            "nifi.processor.bytes": Counter(
                "nifi_processor_bytes_total", "Bytes processados", _SPAN_LABEL_NAMES
            ),
            "nifi.record.count": Counter(
                "nifi_record_count_total", "Registros processados", _SPAN_LABEL_NAMES
            ),
            "nifi.bad_date.count": Counter(
                "nifi_bad_date_count_total", "Registros com data inválida", _SPAN_LABEL_NAMES
            ),
        }

        self._last_message_by_topic: Dict[str, int] = {}
        self._last_successful_poll_epoch: int = 0

        # Agregado dos spans desde o último flush, por combinação de rótulos.
        self._span_window: Dict[tuple[str, ...], dict[str, float]] = {}
        # Descartes desde o último flush: (topic, reason) -> quantidade.
        # reason "invalid_span" conta spans malformados dentro de mensagens OTLP.
        self._discard_window: Dict[tuple[str, str], int] = {}

    def initialize_topic(self, topic: str) -> None:
        with self._lock:
            if topic in self._initialized_topics:
                return
            self._initialized_topics.add(topic)
            self.topic_last_message_unixtime.labels(topic=topic).set(0)
            self.topic_seconds_since_last_message.labels(topic=topic).set(-1)
            self.topic_last_poll_records.labels(topic=topic).set(0)
            for reason in _DISCARD_REASONS:
                self.payload_discarded_total.labels(topic=topic, reason=reason)
            self.nifi_spans_invalid_total.labels(topic=topic)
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

    # --- Payload OTLP ---

    def observe_kafka_payload(self, topic: str, payload: bytes | None) -> str | None:
        """Lê a mensagem crua do Kafka e atualiza as métricas se for OTLP/JSON.

        Retorna None quando a mensagem foi aproveitada, ou o motivo do descarte
        (DISCARD_*), já contabilizado em kafka_payload_discarded_total.
        """
        reason = self._process_payload(topic, payload)
        if reason is not None:
            self.payload_discarded_total.labels(topic=topic, reason=reason).inc()
            self._count_discard(topic, reason)
        return reason

    def _count_discard(self, topic: str, reason: str) -> None:
        with self._lock:
            key = (topic, reason)
            self._discard_window[key] = self._discard_window.get(key, 0) + 1

    def drain_discard_window(self) -> list[dict[str, Any]]:
        """Devolve os descartes desde a última chamada ({topic, reason, count}) e zera o acumulador."""
        with self._lock:
            window, self._discard_window = self._discard_window, {}
        return [{"topic": t, "reason": r, "count": c} for (t, r), c in window.items()]

    def _process_payload(self, topic: str, payload: bytes | None) -> str | None:
        if not payload:
            return DISCARD_EMPTY
        try:
            dados = json.loads(payload)  # aceita bytes UTF-8 diretamente
        except (ValueError, UnicodeDecodeError):
            return DISCARD_INVALID_JSON
        if not isinstance(dados, dict) or not isinstance(dados.get("resourceSpans"), list):
            return DISCARD_NOT_OTLP
        return None if self.observe_otlp_payload(topic, dados) > 0 else DISCARD_NO_SPANS

    def observe_otlp_payload(self, topic: str, dados: dict[str, Any]) -> int:
        """Atualiza as métricas a partir de uma mensagem OTLP/JSON. Retorna quantos spans aproveitou.

        Estruturas inesperadas são ignoradas; um span malformado não derruba os demais.
        """
        spans_lidos = 0
        for resource_span in dados.get("resourceSpans") or []:
            if not isinstance(resource_span, dict):
                continue
            resource_obj = resource_span.get("resource")
            resource = _otlp_attributes(
                resource_obj.get("attributes") if isinstance(resource_obj, dict) else None
            )
            for scope_span in resource_span.get("scopeSpans") or []:
                if not isinstance(scope_span, dict):
                    continue
                for span in scope_span.get("spans") or []:
                    try:
                        self._observe_span(topic, resource, span)
                        spans_lidos += 1
                    except (AttributeError, KeyError, TypeError, ValueError):
                        self.nifi_spans_invalid_total.labels(topic=topic).inc()
                        self._count_discard(topic, "invalid_span")
                        LOG.debug("Span OTLP malformado ignorado no tópico %s: %r", topic, span)
        return spans_lidos

    def _observe_span(self, topic: str, resource: dict[str, Any], span: dict[str, Any]) -> None:
        attrs = _otlp_attributes(span.get("attributes"))
        sources = {"resource": resource, "span": attrs}
        labels = {
            name: topic if source is None else str(sources[source].get(key) or "")
            for name, source, key in _SPAN_LABELS
        }

        # Converte tudo antes de mexer nas métricas: se algo falhar aqui,
        # o span é descartado inteiro, sem deixar métrica pela metade.
        status = span.get("status") or {}
        span_status = _SPAN_STATUS.get(int(status.get("code") or 0), "unset")
        start_ns = int(span.get("startTimeUnixNano") or 0)
        end_ns = int(span.get("endTimeUnixNano") or 0)

        self.nifi_spans_total.labels(**labels, span_status=span_status).inc()
        if start_ns and end_ns >= start_ns:
            duration = (end_ns - start_ns) / 1e9
            self.nifi_span_duration_seconds.labels(**labels).observe(duration)
            self.nifi_span_last_duration_seconds.labels(**labels).set(duration)
        if end_ns:
            self.nifi_span_last_end_timestamp_seconds.labels(**labels).set(end_ns / 1e9)

        for attr, counter in self._span_sum_counters.items():
            value = attrs.get(attr)
            if isinstance(value, int) and value >= 0:
                counter.labels(**labels).inc(value)

        key = tuple(labels[name] for name in _SPAN_LABEL_NAMES)
        with self._lock:
            row = self._span_window.setdefault(key, _new_span_window_row())
            row["spans"] += 1
            if span_status == "error":
                row["spans_error"] += 1
            if start_ns and end_ns >= start_ns:
                row["duration_sum_seconds"] += duration
                row["duration_max_seconds"] = max(row["duration_max_seconds"], duration)
            for attr, field in _SPAN_WINDOW_FIELDS.items():
                value = attrs.get(attr)
                if isinstance(value, int) and value >= 0:
                    row[field] += value

    def drain_span_window(self) -> list[dict[str, Any]]:
        """Devolve o agregado dos spans desde a última chamada e zera o acumulador.

        Cada item tem os rótulos (topic, service_name, ..., destination) e os
        campos spans, spans_error, flowfiles, bytes, records, bad_dates,
        duration_sum_seconds e duration_max_seconds.
        """
        with self._lock:
            window, self._span_window = self._span_window, {}
        return [dict(zip(_SPAN_LABEL_NAMES, key), **values) for key, values in window.items()]

    @staticmethod
    def prometheus_payload() -> bytes:
        return generate_latest()

    @staticmethod
    def prometheus_content_type() -> str:
        return CONTENT_TYPE_LATEST

    @staticmethod
    def now_epoch() -> int:
        return int(time.time())
