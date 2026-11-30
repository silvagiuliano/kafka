from __future__ import annotations
import os

from typing import List, Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
import logging

LOG = logging.getLogger(__name__)


ENV_FILE = os.getenv("APP_ENV_FILE")
LOG.info("Arquivo env %s", ENV_FILE)

print(f"ENV_FILE: {ENV_FILE}")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "kafka-topics-monitor-sgn"
    app_host: str = "0.0.0.0"
    app_port: int = 8080
    log_level: str = "INFO"

    kafka_enabled: bool = True
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_group_id: str = "monitor-topicos-prometheus"
    kafka_client_id: str = "kafka-topics-monitor-py"
    kafka_flush_interval_seconds: int = 5
    kafka_topics_raw: str = Field(default="topico.a,topico.b",
                                  alias="kafka_topics")
    kafka_poll_timeout_seconds: float = 1.0
    kafka_auto_offset_reset: str = "latest"
    kafka_enable_auto_commit: bool = True
    kafka_thread_sleep_on_error_seconds: float = 2.0

    # Segurança Kafka
    kafka_security_protocol: str = "SASL_SSL"
    kafka_sasl_mechanism: str = "GSSAPI"
    kafka_sasl_kerberos_service_name: str = "kafka"

    # Kerberos
    kafka_sasl_kerberos_principal: Optional[str] = None
    kafka_sasl_kerberos_keytab: Optional[str] = None
    kafka_sasl_kerberos_kinit_cmd: Optional[str] = None
    kafka_sasl_kerberos_min_time_before_relogin_ms: int = 60000

    # TLS
    kafka_ssl_ca_location: Optional[str] = None

    readiness_max_seconds_without_poll: int = 30
    readiness_max_seconds_without_message: int = -1

    # Antes o padrão era None: sem SQLITE_DB_PATH no .env a aplicação quebrava
    # ao subir com TypeError em Path(None), sem dizer o que faltava.
    sqlite_db_path: str = "data/metrics.db"
    topic_alerts_config_path: Optional[str] = None

    # Retenção do SQLite, em dias por granularidade (0 = guardar para sempre).
    # Uma granularidade mais fina não pode durar mais que uma mais grossa.
    sqlite_retention_enabled: bool = True
    sqlite_retention_second_days: float = 2
    sqlite_retention_minute_days: float = 30
    sqlite_retention_hour_days: float = 365
    sqlite_retention_day_days: float = 0
    sqlite_retention_interval_minutes: float = 60
 
    @property
    def kafka_topics(self) -> List[str]:
        return [t.strip() for t in self.kafka_topics_raw.split(",") if t.strip()]

    @field_validator("kafka_bootstrap_servers")
    @classmethod
    def validate_bootstrap_servers(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("kafka_bootstrap_servers não pode ser vazio")
        return v.strip()

    @field_validator("kafka_security_protocol")
    @classmethod
    def validate_security_protocol(cls, v: str) -> str:
        allowed = {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}
        value = v.strip().upper()
        if value not in allowed:
            raise ValueError(f"kafka_security_protocol inválido: {v}")
        return value

    @field_validator("kafka_sasl_mechanism")
    @classmethod
    def validate_sasl_mechanism(cls, v: str) -> str:
        return v.strip().upper()

    @field_validator("kafka_auto_offset_reset")
    @classmethod
    def validate_offset_reset(cls, v: str) -> str:
        value = v.strip().lower()
        allowed = {"latest", "earliest", "error"}
        if value not in allowed:
            raise ValueError(f"kafka_auto_offset_reset inválido: {v}")
        return value


settings = Settings()