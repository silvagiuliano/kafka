from __future__ import annotations
import logging
import os
import threading
import time
from collections import defaultdict
from typing import Any
from datetime import datetime
 
from confluent_kafka import Consumer, KafkaError, KafkaException
 
from app.config import Settings
from app.metrics import MetricsRegistry
from app.timeseries import TimeSeriesMetrics
from app.sqlite_metrics import SQLiteMetricsRepository
from app.topic_alerts import TopicAlertManager
 
 
LOG = logging.getLogger(__name__)


class KafkaTopicsMonitor:
    def __init__(self, 
                 settings: Settings, 
                 metrics: MetricsRegistry,
                 timeseries: TimeSeriesMetrics,
                 sqlite_repo: SQLiteMetricsRepository,
                 alert_manager: TopicAlertManager) -> None:
        self.settings = settings
        self.metrics = metrics
        self.timeseries = timeseries
        self.sqlite_repo = sqlite_repo
        self.consumer: Consumer | None = None
        self.thread: threading.Thread | None = None
        self.running = False
        self.stop_event = threading.Event()
        self.alert_manager = alert_manager
 
        for topic in self.settings.kafka_topics:
            self.metrics.initialize_topic(topic)
    def _build_consumer_config(self) -> dict[str, Any]:
        conf: dict[str, Any] = {
            "bootstrap.servers": self.settings.kafka_bootstrap_servers,
            "group.id": self.settings.kafka_group_id,
            "client.id": self.settings.kafka_client_id,
            "auto.offset.reset": self.settings.kafka_auto_offset_reset,
            "enable.auto.commit": self.settings.kafka_enable_auto_commit,
            "security.protocol": self.settings.kafka_security_protocol,
            "sasl.mechanism": self.settings.kafka_sasl_mechanism,
            "sasl.kerberos.service.name": self.settings.kafka_sasl_kerberos_service_name,
            "logger": LOG,
        }
        if self.settings.kafka_sasl_kerberos_principal:
            conf["sasl.kerberos.principal"] = self.settings.kafka_sasl_kerberos_principal
        if self.settings.kafka_sasl_kerberos_keytab:
            conf["sasl.kerberos.keytab"] = self.settings.kafka_sasl_kerberos_keytab
        if self.settings.kafka_sasl_kerberos_kinit_cmd:
            conf["sasl.kerberos.kinit.cmd"] = self.settings.kafka_sasl_kerberos_kinit_cmd
        if self.settings.kafka_sasl_kerberos_min_time_before_relogin_ms is not None:
            conf["sasl.kerberos.min.time.before.relogin"] = (
                self.settings.kafka_sasl_kerberos_min_time_before_relogin_ms
            )
        if self.settings.kafka_ssl_ca_location:
            conf["ssl.ca.location"] = self.settings.kafka_ssl_ca_location
 
        return conf
    def _log_effective_security(self) -> None:
        LOG.info("Bootstrap servers: [%s]",
                 self.settings.kafka_bootstrap_servers)
        LOG.info("Topics: %s", self.settings.kafka_topics)
        LOG.info("Security protocol: %s",
                 self.settings.kafka_security_protocol)
        LOG.info("SASL mechanism: %s", self.settings.kafka_sasl_mechanism)
        LOG.info("Kerberos service name: %s",
                 self.settings.kafka_sasl_kerberos_service_name)
        LOG.info(
            "Kerberos principal: %s",
            self.settings.kafka_sasl_kerberos_principal or "<não informado>",
        )
        LOG.info(
            "Kerberos keytab: %s",
            self.settings.kafka_sasl_kerberos_keytab or "<não informado>",
        )
        LOG.info("KRB5_CONFIG: %s", os.getenv("KRB5_CONFIG", "<não definido>"))
 
    def start(self) -> None:
        LOG.info("Entrou em start()")
 
        if not self.settings.kafka_enabled:
            LOG.warning("Monitor Kafka desabilitado por configuração.")
            return
 
        self._log_effective_security()
 
        try:
 
            LOG.info("Antes de criar o Consumer")
            self.consumer = Consumer(self._build_consumer_config())
            LOG.info("Consumer criado com sucesso")
 
            LOG.info("Antes de subscribe")
            self.consumer.subscribe(self.settings.kafka_topics)
            LOG.info("Subscribe realizado com sucesso: %s", self.settings.kafka_topics)
 
            self.running = True
            self.stop_event.clear()
            self.metrics.set_consumer_loop_running(True)
 
            LOG.info("Antes de criar thread")
            self.thread = threading.Thread(
                target=self._poll_loop,
                name="kafka-topics-monitor",
                daemon=True,
 
            )
            LOG.info("Thread criada: %s", self.thread.name)
 
            self.thread.start()
            LOG.info("Thread iniciada. alive=%s", self.thread.is_alive())
 
            LOG.info("KafkaTopicsMonitor iniciado.")
 
        except Exception:
            LOG.exception("Erro dentro do start()")
            raise
 
    def stop(self) -> None:
        LOG.info("Dentro do stop.")
        self.running = False
        self.stop_event.set()
        self.metrics.set_consumer_loop_running(False)
 
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=10)
        if self.consumer is not None:
            try:
                LOG.info("Fechando consumer.")
                self.consumer.close()
            except Exception:
                LOG.exception("Erro ao fechar consumer Kafka.")
 
        LOG.info("KafkaTopicsMonitor finalizado.")
 
    def is_running(self) -> bool:
        return self.running
 
    def _flush_window(self, window_counts: dict[str, int], flush_ts: datetime) -> None:
        """
        Persiste e atualiza métricas da janela atual.
        """
        span_rows = self.metrics.drain_span_window()
        if span_rows:
            try:
                self.sqlite_repo.save_span_metrics(flush_ts, span_rows)
            except Exception:
                LOG.exception("Erro ao gravar métricas de span no SQLite.")

        discard_rows = self.metrics.drain_discard_window()
        if discard_rows:
            try:
                self.sqlite_repo.save_discards(flush_ts, discard_rows)
            except Exception:
                LOG.exception("Erro ao gravar descartes no SQLite.")

        if not window_counts:
            LOG.debug("Flush sem mensagens na janela.")
            return
        epoch_now = int(flush_ts.timestamp())
 
        for topic, count in window_counts.items():
            # SQLite
            self.sqlite_repo.save_count(topic, flush_ts, count)
 
            # Série temporal em memória
            self.timeseries.register_count(topic, count, flush_ts)
 
            # Último timestamp da mensagem/flush
            self.metrics.set_last_message(topic, epoch_now)
            self.metrics.set_last_poll_records(topic, count)
 
        LOG.info(
            "Flush SQLite concluído: ts=%s counts=%s",
            flush_ts.isoformat(),
            dict(window_counts),
        )
 
    def _poll_loop(self) -> None:
        LOG.info("Entrou em _poll_loop")
        assert self.consumer is not None
 
        flush_interval = max(1, int(self.settings.kafka_flush_interval_seconds))
        window_counts: dict[str, int] = defaultdict(int)
        window_started_at = time.time()
 
        while not self.stop_event.is_set():
            try:
                msg = self.consumer.poll(timeout=self.settings.kafka_poll_timeout_seconds)
 
                now_epoch = self.metrics.now_epoch()
                self.metrics.set_last_successful_poll(now_epoch)
 
                try:
                    assigned = len(self.consumer.assignment())
                    self.metrics.set_assigned_partitions(assigned)
                except Exception:
                    LOG.debug("Não foi possível ler assignment do consumer.", exc_info=True)
 
                if msg is not None:
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            pass
                        else:
                            raise KafkaException(msg.error())
                    else:
                        topic = msg.topic()
 
 
                        # Converte spans OTLP em métricas Prometheus; o que não for OTLP é descartado
                        payload = msg.value()
                        motivo = self.metrics.observe_kafka_payload(topic, payload)
                        if motivo is not None:
                            LOG.debug(
                                "Mensagem descartada (%s) topic=%s partition=%s offset=%s: %r",
                                motivo, topic, msg.partition(), msg.offset(),
                                (payload or b"")[:200],
                            )
 
 
 
                        window_counts[topic] += 1
                        self.metrics.increment_topic(topic, 1.0)
 
                elapsed = time.time() - window_started_at
 
                if elapsed >= flush_interval:
                    flush_ts = datetime.now()
                    self._flush_window(window_counts, flush_ts)
 
                    # atualiza tópicos sem mensagem recente
                    now_epoch = int(flush_ts.timestamp())
                    for topic in self.settings.kafka_topics:
                        last_message = self.metrics.get_last_message(topic)
                        seconds_since = -1 if last_message <= 0 else max(0, now_epoch - last_message)
                        self.metrics.set_seconds_since_last_message(topic, seconds_since)
 
                        if topic not in window_counts:
                            self.metrics.set_last_poll_records(topic, 0)
 
                        self.alert_manager.check_topic(
                            topic=topic,
                            last_message_epoch=last_message,
                            seconds_without_message=seconds_since,
                            now_epoch=now_epoch,
                        )
 
                    window_counts = defaultdict(int)
                    window_started_at = time.time()
 
            except Exception:
                LOG.exception("Erro no loop de poll do monitor Kafka.")
                time.sleep(self.settings.kafka_thread_sleep_on_error_seconds)
