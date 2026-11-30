from __future__ import annotations
from collections import defaultdict
from datetime import datetime, timedelta
from threading import Lock
from typing import Dict, List, Optional


# Quanto tempo cada granularidade fica em memória. Antes nada era apagado e os
# dicionários cresciam até o processo reiniciar. O histórico completo está no SQLite.
DEFAULT_RETENTION = {
    "second": timedelta(hours=1),
    "minute": timedelta(days=1),
    "hour": timedelta(days=7),
    "day": timedelta(days=90),
}

_FORMATS = {
    "second": "%Y-%m-%d %H:%M:%S",
    "minute": "%Y-%m-%d %H:%M",
    "hour": "%Y-%m-%d %H",
    "day": "%Y-%m-%d",
}

# intervalo mínimo entre limpezas, para não varrer os dicionários a cada flush
_PRUNE_EVERY = timedelta(minutes=1)


class TimeSeriesMetrics:
    def __init__(self, retention: Optional[Dict[str, timedelta]] = None) -> None:
        self._lock = Lock()
        self._retention = {**DEFAULT_RETENTION, **(retention or {})}
        self._last_prune: Optional[datetime] = None

        self._per_second: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._per_minute: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._per_hour: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._per_day: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))

    def _stores(self) -> Dict[str, Dict[str, Dict[str, int]]]:
        return {
            "second": self._per_second,
            "minute": self._per_minute,
            "hour": self._per_hour,
            "day": self._per_day,
        }

    def register_message(self, topic: str, ts: Optional[datetime] = None) -> None:
        self.register_count(topic, 1, ts)

    def register_count(self, topic: str, count: int, ts: Optional[datetime] = None) -> None:
        """Registra `count` mensagens de uma vez (evita um laço por mensagem no flush)."""
        if count <= 0:
            return
        ts = ts or datetime.now()

        with self._lock:
            for granularity, store in self._stores().items():
                store[topic][ts.strftime(_FORMATS[granularity])] += count
            self._prune_locked(ts)

    def _prune_locked(self, now: datetime) -> None:
        if self._last_prune is not None and now - self._last_prune < _PRUNE_EVERY:
            return
        self._last_prune = now

        for granularity, store in self._stores().items():
            # as chaves são strings ordenáveis no mesmo formato, então comparar texto basta
            cutoff = (now - self._retention[granularity]).strftime(_FORMATS[granularity])
            for topic in list(store):
                series = store[topic]
                for key in [k for k in series if k < cutoff]:
                    del series[key]
                if not series:
                    del store[topic]

    def get_topics(self) -> List[str]:
        with self._lock:
            topics = set(self._per_second.keys()) | set(self._per_minute.keys()) | set(self._per_hour.keys()) | set(self._per_day.keys())
            return sorted(topics)

    def get_series(
        self,
        topic: str,
        granularity: str,
    ) -> List[dict]:
        with self._lock:
            store = self._stores().get(granularity)
            if store is None:
                raise ValueError(f"Granularidade inválida: {granularity}")

            # .get evita criar uma série vazia só por consultar um tópico inexistente
            src = store.get(topic, {})
            return [
                {"time": k, "count": src[k]}
                for k in sorted(src.keys())
            ]
