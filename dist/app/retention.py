"""Retenção do SQLite: apaga buckets antigos de cada granularidade.

Cada granularidade tem seu prazo (em dias; 0 = guardar para sempre). Uma thread
roda a limpeza ao subir e depois a cada `interval_minutes`, apagando em lotes
pequenos para não travar a gravação do monitor nem as consultas do Grafana.

`finest_available()` diz qual a granularidade mais fina que ainda tem dados num
instante; o mini-PromQL usa isso para trocar, por exemplo, segundos por minutos
ao consultar um período mais antigo que a retenção dos segundos.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta
from typing import Any, Optional

LOG = logging.getLogger(__name__)

# da mais fina para a mais grossa
GRANULARITIES = ("second", "minute", "hour", "day")


def build_retention_days(second: float, minute: float, hour: float, day: float) -> dict[str, float]:
    """Monta {granularidade: dias} só com os prazos ativos (> 0).

    Exige que uma granularidade mais fina nunca dure mais que uma mais grossa:
    as consultas contam com isso para cair na granularidade seguinte.
    """
    raw = {"second": second, "minute": minute, "hour": hour, "day": day}
    for name, days in raw.items():
        if days < 0:
            raise ValueError(f"retenção de '{name}' não pode ser negativa: {days}")

    def as_limit(days: float) -> float:
        return float("inf") if days == 0 else days

    for finer, coarser in zip(GRANULARITIES, GRANULARITIES[1:]):
        if as_limit(raw[finer]) > as_limit(raw[coarser]):
            raise ValueError(
                f"a retenção de '{finer}' ({raw[finer] or 'para sempre'}) não pode ser maior "
                f"que a de '{coarser}' ({raw[coarser] or 'para sempre'})"
            )
    return {g: float(d) for g, d in raw.items() if d > 0}


def finest_available(oldest_ts: float, retention_days: dict[str, float], now: Optional[float] = None) -> str:
    """Granularidade mais fina que ainda guarda dados a partir de `oldest_ts` (epoch)."""
    now = time.time() if now is None else now
    for g in GRANULARITIES:
        days = retention_days.get(g)
        if days is None or oldest_ts >= now - days * 86400:
            return g
    return "day"


class RetentionWorker:
    def __init__(
        self,
        repo: Any,
        retention_days: dict[str, float],
        interval_minutes: float = 60,
        first_run_delay_seconds: float = 30,
    ) -> None:
        self.repo = repo
        self.retention_days = retention_days
        self.interval_seconds = max(60.0, float(interval_minutes) * 60)
        self.first_run_delay_seconds = first_run_delay_seconds
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.last_run: Optional[dict[str, Any]] = None

    def start(self) -> None:
        if not self.retention_days:
            LOG.info("Retenção do SQLite: nenhum prazo configurado, nada será apagado")
            return
        LOG.info(
            "Retenção do SQLite ativa (dias): %s; limpeza a cada %.0f min",
            self.retention_days, self.interval_seconds / 60,
        )
        self._thread = threading.Thread(target=self._loop, name="sqlite-retention", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=10)

    def run_once(self) -> dict[str, Any]:
        now = datetime.now()
        cutoffs = {g: now - timedelta(days=d) for g, d in self.retention_days.items()}
        started = time.monotonic()
        deleted = self.repo.purge_older_than(cutoffs, should_stop=self._stop.is_set)
        result = {
            "finished_at": datetime.now().isoformat(timespec="seconds"),
            "duration_seconds": round(time.monotonic() - started, 2),
            "cutoffs": {g: c.isoformat(timespec="seconds") for g, c in cutoffs.items()},
            "deleted_rows": deleted,
        }
        self.last_run = result
        total = sum(n for per_table in deleted.values() for n in per_table.values())
        LOG.info("Retenção do SQLite: %d linhas apagadas em %.1fs %s",
                 total, result["duration_seconds"], deleted)
        return result

    def status(self) -> dict[str, Any]:
        return {
            "enabled": bool(self.retention_days),
            "retention_days": self.retention_days,
            "interval_minutes": self.interval_seconds / 60,
            "running": bool(self._thread and self._thread.is_alive()),
            "last_run": self.last_run,
        }

    def _loop(self) -> None:
        if self._stop.wait(self.first_run_delay_seconds):
            return
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception:
                LOG.exception("Falha na limpeza de retenção do SQLite; tento de novo no próximo ciclo")
            if self._stop.wait(self.interval_seconds):
                return
