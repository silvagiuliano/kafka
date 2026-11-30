from __future__ import annotations
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from threading import Lock
from typing import Any, Callable, Iterator
import time
import logging

LOG = logging.getLogger(__name__)


# Formato de ts_event por granularidade (o mesmo de topic_metrics)
_GRANULARITY_FORMATS = {
    "second": "%Y-%m-%d %H:%M:%S",
    "minute": "%Y-%m-%d %H:%M",
    "hour": "%Y-%m-%d %H",
    "day": "%Y-%m-%d",
}

# Tabelas agregadas por bucket (colunas ts_event e granularity), limpas pela retenção
RETENTION_TABLES = ("topic_metrics", "span_metrics", "payload_discards")

# Dimensões das métricas de span (mesmos rótulos usados no Prometheus)
SPAN_DIMENSIONS = (
    "topic",
    "service_name",
    "service_namespace",
    "environment",
    "flow",
    "processor",
    "nifi_status",
    "destination",
)

# Valores somados a cada flush
SPAN_SUM_FIELDS = (
    "spans",
    "spans_error",
    "flowfiles",
    "bytes",
    "records",
    "bad_dates",
    "duration_sum_seconds",
)


class SQLiteMetricsRepository:
    def __init__(self, db_path: str = "metrics.db") -> None:
        self.db_path = db_path
        self._lock = Lock()
        self._ensure_db()

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        try:
            yield conn
        finally:
            conn.close()

    def _ensure_db(self) -> None:
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)

        with self._conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS topic_metrics (
                    topic TEXT NOT NULL,
                    ts_event TEXT NOT NULL,
                    granularity TEXT NOT NULL,
                    count_messages INTEGER NOT NULL,
                    PRIMARY KEY (topic, ts_event, granularity)
                )
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_topic_metrics_topic_ts
                ON topic_metrics(topic, ts_event)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_topic_metrics_granularity
                ON topic_metrics(granularity)
            """)

            # Métricas agregadas dos spans OTLP do NiFi
            conn.execute("""
                CREATE TABLE IF NOT EXISTS span_metrics (
                    topic TEXT NOT NULL,
                    service_name TEXT NOT NULL,
                    service_namespace TEXT NOT NULL,
                    environment TEXT NOT NULL,
                    flow TEXT NOT NULL,
                    processor TEXT NOT NULL,
                    nifi_status TEXT NOT NULL,
                    destination TEXT NOT NULL,
                    ts_event TEXT NOT NULL,
                    granularity TEXT NOT NULL,
                    spans INTEGER NOT NULL DEFAULT 0,
                    spans_error INTEGER NOT NULL DEFAULT 0,
                    flowfiles INTEGER NOT NULL DEFAULT 0,
                    bytes INTEGER NOT NULL DEFAULT 0,
                    records INTEGER NOT NULL DEFAULT 0,
                    bad_dates INTEGER NOT NULL DEFAULT 0,
                    duration_sum_seconds REAL NOT NULL DEFAULT 0,
                    duration_max_seconds REAL NOT NULL DEFAULT 0,
                    PRIMARY KEY (topic, service_name, service_namespace, environment,
                                 flow, processor, nifi_status, destination,
                                 ts_event, granularity)
                )
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_span_metrics_gran_ts
                ON span_metrics(granularity, ts_event)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_span_metrics_flow_proc
                ON span_metrics(flow, processor, granularity, ts_event)
            """)

            # Mensagens descartadas (não OTLP) e spans malformados (reason='invalid_span')
            conn.execute("""
                CREATE TABLE IF NOT EXISTS payload_discards (
                    topic TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    ts_event TEXT NOT NULL,
                    granularity TEXT NOT NULL,
                    count INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (topic, reason, ts_event, granularity)
                )
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_payload_discards_gran_ts
                ON payload_discards(granularity, ts_event)
            """)

            # Índice para as consultas do mini-PromQL (filtram por granularidade e período)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_topic_metrics_gran_ts
                ON topic_metrics(granularity, ts_event)
            """)
            conn.commit()

    def purge_older_than(
        self,
        cutoffs: dict[str, datetime],
        batch_size: int = 5000,
        should_stop: Callable[[], bool] = lambda: False,
    ) -> dict[str, dict[str, int]]:
        """Apaga os buckets que começam antes do corte de cada granularidade.

        Apaga em lotes de `batch_size`, liberando o lock entre eles, para o flush
        do monitor e as consultas não ficarem esperando uma limpeza grande.
        O arquivo não diminui: o SQLite reaproveita o espaço livre nas próximas gravações.
        """
        deleted: dict[str, dict[str, int]] = {}
        for table in RETENTION_TABLES:
            for granularity, cutoff in cutoffs.items():
                fmt = _GRANULARITY_FORMATS[granularity]
                limit_ts = cutoff.strftime(fmt)
                total = 0
                while not should_stop():
                    with self._lock:
                        with self._conn() as conn:
                            cur = conn.execute(
                                f"""
                                DELETE FROM {table} WHERE rowid IN (
                                    SELECT rowid FROM {table}
                                    WHERE granularity = ? AND ts_event < ?
                                    LIMIT ?
                                )
                                """,
                                (granularity, limit_ts, batch_size),
                            )
                            conn.commit()
                            n = cur.rowcount
                    total += n
                    if n < batch_size:
                        break
                    time.sleep(0.05)  # deixa o flush do monitor passar
                if total:
                    deleted.setdefault(table, {})[granularity] = total

        if deleted:
            with self._lock:
                with self._conn() as conn:
                    conn.execute("PRAGMA optimize")
        return deleted

    def save_count_(self, topic: str, ts: datetime, count: int) -> None:
        if count <= 0:
            return

        LOG.info(
            "Gravando métrica no SQLite: topic=%s ts=%s count=%s",
            topic,
            ts.isoformat(),
            count,
        )

        with self._lock:
            with self._conn() as conn:
                # grava em 4 granularidades
                values = [
                    (topic, ts.strftime("%Y-%m-%d %H:%M:%S"), "second", count),
                    (topic, ts.strftime("%Y-%m-%d %H:%M"), "minute", count),
                    (topic, ts.strftime("%Y-%m-%d %H"), "hour", count),
                    (topic, ts.strftime("%Y-%m-%d"), "day", count),
                ]
                conn.executemany("""
                    INSERT INTO topic_metrics (topic, ts_event, granularity,
                                 count_messages)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(topic, ts_event, granularity)
                    DO UPDATE SET count_messages = count_messages +
                                 excluded.count_messages
                """, values)
                conn.commit()

        LOG.info("Gravação concluída no SQLite.")

    def save_count(self, topic: str, ts: datetime, count: int) -> None:
        if count <= 0:
            return

        values = [
            (topic, ts.strftime("%Y-%m-%d %H:%M:%S"), "second", count),
            (topic, ts.strftime("%Y-%m-%d %H:%M"), "minute", count),
            (topic, ts.strftime("%Y-%m-%d %H"), "hour", count),
            (topic, ts.strftime("%Y-%m-%d"), "day", count),
        ]

        with self._lock:
            with self._conn() as conn:
                conn.executemany("""
                    INSERT INTO topic_metrics (topic, ts_event, granularity, count_messages)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(topic, ts_event, granularity)
                    DO UPDATE SET count_messages = count_messages + excluded.count_messages
                """, values)
                conn.commit()

    def save_span_metrics(self, ts: datetime, rows: list[dict[str, Any]]) -> None:
        """Grava o agregado de spans de uma janela nas 4 granularidades.

        `rows` vem de MetricsRegistry.drain_span_window(). Em conflito, os campos
        de SPAN_SUM_FIELDS são somados e duration_max_seconds fica com o maior valor.
        """
        if not rows:
            return

        columns = SPAN_DIMENSIONS + ("ts_event", "granularity") + SPAN_SUM_FIELDS + ("duration_max_seconds",)
        updates = ", ".join(f"{c} = {c} + excluded.{c}" for c in SPAN_SUM_FIELDS)
        sql = f"""
            INSERT INTO span_metrics ({", ".join(columns)})
            VALUES ({", ".join("?" for _ in columns)})
            ON CONFLICT({", ".join(SPAN_DIMENSIONS)}, ts_event, granularity)
            DO UPDATE SET {updates},
                duration_max_seconds = MAX(duration_max_seconds, excluded.duration_max_seconds)
        """

        values = []
        for row in rows:
            dims = tuple(str(row.get(d) or "") for d in SPAN_DIMENSIONS)
            metrics = tuple(row.get(f, 0) for f in SPAN_SUM_FIELDS) + (row.get("duration_max_seconds", 0.0),)
            for granularity, fmt in _GRANULARITY_FORMATS.items():
                values.append(dims + (ts.strftime(fmt), granularity) + metrics)

        with self._lock:
            with self._conn() as conn:
                conn.executemany(sql, values)
                conn.commit()

    def save_discards(self, ts: datetime, rows: list[dict[str, Any]]) -> None:
        """Grava os descartes de uma janela ({topic, reason, count}) nas 4 granularidades."""
        values = []
        for row in rows:
            count = int(row.get("count") or 0)
            if count <= 0:
                continue
            for granularity, fmt in _GRANULARITY_FORMATS.items():
                values.append((row["topic"], row["reason"], ts.strftime(fmt), granularity, count))
        if not values:
            return

        with self._lock:
            with self._conn() as conn:
                conn.executemany("""
                    INSERT INTO payload_discards (topic, reason, ts_event, granularity, count)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(topic, reason, ts_event, granularity)
                    DO UPDATE SET count = count + excluded.count
                """, values)
                conn.commit()

    def get_span_series(
        self,
        granularity: str,
        start: str | None = None,
        end: str | None = None,
        **filters: str,
    ) -> list[dict]:
        """Série temporal agregada dos spans.

        `filters` aceita qualquer dimensão de SPAN_DIMENSIONS, ex.:
        get_span_series("minute", flow="log_pix", processor="ConsumeKafka_2_6").
        """
        invalid = set(filters) - set(SPAN_DIMENSIONS)
        if invalid:
            raise ValueError(f"Filtro inválido: {sorted(invalid)}")

        sql = """
            SELECT ts_event,
                   SUM(spans), SUM(spans_error), SUM(flowfiles), SUM(bytes),
                   SUM(records), SUM(bad_dates),
                   SUM(duration_sum_seconds), MAX(duration_max_seconds)
            FROM span_metrics
            WHERE granularity = ?
        """
        params: list[Any] = [granularity]

        for dim, value in filters.items():
            if value is not None:
                sql += f" AND {dim} = ?"
                params.append(value)

        if start:
            sql += " AND ts_event >= ?"
            params.append(start)

        if end:
            sql += " AND ts_event <= ?"
            params.append(end)

        sql += " GROUP BY ts_event ORDER BY ts_event"

        with self._conn() as conn:
            rows = conn.execute(sql, params).fetchall()

        result = []
        for ts_event, spans, errors, flowfiles, nbytes, records, bad_dates, dur_sum, dur_max in rows:
            result.append({
                "time": ts_event,
                "spans": spans,
                "spans_error": errors,
                "flowfiles": flowfiles,
                "bytes": nbytes,
                "records": records,
                "bad_dates": bad_dates,
                "duration_avg_seconds": dur_sum / spans if spans else None,
                "duration_max_seconds": dur_max,
            })
        return result

    def get_series(
        self,
        topic: str,
        granularity: str,
        start: str | None = None,
        end: str | None = None,
    ) -> list[dict]:
        sql = """
            SELECT ts_event, SUM(count_messages) as total
            FROM topic_metrics
            WHERE topic = ?
              AND granularity = ?
        """

        params: list[str] = [topic, granularity]

        if start:
            sql += " AND ts_event >= ?"
            params.append(start)

        if end:
            sql += " AND ts_event <= ?"
            params.append(end)

        sql += " GROUP BY ts_event ORDER BY ts_event"

        with self._conn() as conn:
            rows = conn.execute(sql, params).fetchall()

        return [{"time": row[0], "count": row[1]} for row in rows]

    def list_rows(self,
                  topic: str | None = None,
                  granularity: str | None = None,
                  limit: int = 100,
                  ) -> list[dict]:
        sql = """
            SELECT topic, ts_event, granularity, count_messages
            FROM topic_metrics
            WHERE 1=1
        """
        params: list = []

        if topic:
            sql += " AND topic = ?"
            params.append(topic)

        if granularity:
            sql += " AND granularity = ?"
            params.append(granularity)

        sql += " ORDER By ts_event DESC LIMIT ?"
        params.append(limit)

        with self._conn() as conn:
            rows = conn.execute(sql, params).fetchall()

        return [
            {
                "topic": row[0],
                "ts_event": row[1],
                "granularity": row[2],
                "count_messages": row[3],
            }
            for row in rows
        ]

    def list_rows_with_parsed_time(
            self,
            topic: str | None = None,
            granularity: str | None = None,
            limit: int = 100,
            ) -> list[dict]:
        rows = self.list_rows(topic=topic, granularity=granularity, limit=limit)

        fmt_map = _GRANULARITY_FORMATS

        result = []
        for row in rows:
            fmt = fmt_map.get(row["granularity"])
            epoch = None

            try:
                if fmt:
                    epoch = int(datetime.strptime(row["ts_event"], fmt).timestamp())
            except Exception:
                epoch = None

            result.append({
                **row,
                "epoch": epoch
            })

        return result
