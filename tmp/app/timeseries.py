from __future__ import annotations
from collections import defaultdict
from datetime import datetime
from threading import Lock
from typing import Dict, List, Optional
 
 
class TimeSeriesMetrics:
    def __init__(self) -> None:
        self._lock = Lock()

        self._per_second: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._per_minute: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._per_hour: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._per_day: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
 
    def register_message(self, topic: str, ts: Optional[datetime] = None) -> None:
        ts = ts or datetime.now()

        k_second = ts.strftime("%Y-%m-%d %H:%M:%S")
        k_minute = ts.strftime("%Y-%m-%d %H:%M")
        k_hour = ts.strftime("%Y-%m-%d %H")
        k_day = ts.strftime("%Y-%m-%d")
 
        with self._lock:
            self._per_second[topic][k_second] += 1
            self._per_minute[topic][k_minute] += 1
            self._per_hour[topic][k_hour] += 1
            self._per_day[topic][k_day] += 1
 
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
            if granularity == "second":
                src = self._per_second[topic]
            elif granularity == "minute":
                src = self._per_minute[topic]
            elif granularity == "hour":
                src = self._per_hour[topic]
            elif granularity == "day":
                src = self._per_day[topic]

            else:
                raise ValueError(f"Granularidade inválida: {granularity}")
            
            return [
                {"time": k, "count": src[k]}
                for k in sorted(src.keys())
            ]
 