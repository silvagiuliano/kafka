from __future__ import annotations

import re
import time
from datetime import datetime
from typing import Optional
 
from fastapi import APIRouter, HTTPException, Query
 
router = APIRouter(prefix="/api/v1", tags=["prometheus-compatible"])
 
 

SUPPORTED_METRICS = {
    "kafka_topic_messages_received_total",
}
 
 
def parse_promql(expr: str) -> tuple[str, Optional[str]]:
    """
    Suporta apenas:
      kafka_topic_messages_received_total
      kafka_topic_messages_received_total{topic="abc"}
    """
    expr = expr.strip()
    m = re.fullmatch(
        r'([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{topic="([^"]+)"\})?',
        expr
    )
    if not m:
        raise HTTPException(status_code=400, detail=f"Query não suportada: {expr}")
 
    metric = m.group(1)
    topic = m.group(2)

    if metric not in SUPPORTED_METRICS:
        raise HTTPException(status_code=400, detail=f"Métrica não suportada: {metric}")

    return metric, topic



def parse_ts(value: str | None) -> Optional[float]:
    if value is None:
        return None

    # epoch em string
    try:
        return float(value)
    except ValueError:
        pass
 
    # ISO datetime
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        raise HTTPException(status_code=400, detail=f"Timestamp inválido: {value}")
 
 
def granularity_from_step(step_seconds: float) -> str:
    if step_seconds <= 1:
        return "second"
    if step_seconds <= 60:
        return "minute"
    if step_seconds <= 3600:
        return "hour"
    return "day"
 
 
def fmt_for_granularity(granularity: str) -> str:
    return {
        "second": "%Y-%m-%d %H:%M:%S",
        "minute": "%Y-%m-%d %H:%M",
        "hour": "%Y-%m-%d %H",
        "day": "%Y-%m-%d",
    }[granularity]
 
 
def to_bucket_string(ts: float, granularity: str) -> str:
    return datetime.fromtimestamp(ts).strftime(fmt_for_granularity(granularity))
 
 
def to_epoch_seconds(bucket: str, granularity: str) -> float:
    return datetime.strptime(bucket, fmt_for_granularity(granularity)).timestamp()
 
 
def build_matrix_result(rows: list[dict], metric_name: str, topic: str | None, granularity: str):
    metric_labels = {"__name__": metric_name}
    if topic:
        metric_labels["topic"] = topic
 
    values = []
    for row in rows:
        ts = to_epoch_seconds(row["time"], granularity)
        values.append([ts, str(row["count"])])
 
    return [{
        "metric": metric_labels,
        "values": values,
    }]

 
def build_vector_result(rows: list[dict], metric_name: str, topic: str | None, granularity: str):
    metric_labels = {"__name__": metric_name}
    if topic:
        metric_labels["topic"] = topic
 
    if not rows:
        return []
 
    last = rows[-1]
    ts = to_epoch_seconds(last["time"], granularity)
 
    return [{
        "metric": metric_labels,
        "value": [ts, str(last["count"])],
    }]