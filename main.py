from __future__ import annotations
from contextlib import asynccontextmanager
from fastapi import FastAPI, Query, Request, Response, HTTPException
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse
from datetime import datetime
from typing import Optional
from app.config import settings
from app.health import liveness, readiness
from app.metrics import MetricsRegistry
from app.monitor import KafkaTopicsMonitor
from app.promql import PromQLEngine, PromQLError
from app.retention import RetentionWorker, build_retention_days, finest_available
from app.sqlite_metrics import SQLiteMetricsRepository
from app.timeseries import TimeSeriesMetrics
from app.topic_alerts import TopicAlertManager
 
import ast
import logging
import operator
import re
import time as time_module
 
logging.basicConfig(
    level=getattr(logging, str(settings.log_level).upper(), logging.INFO),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
 
LOG = logging.getLogger(__name__)
FMT_BY_GRANULARITY = {
    "second": "%Y-%m-%d %H:%M:%S",
    "minute": "%Y-%m-%d %H:%M",
    "hour": "%Y-%m-%d %H",
    "day": "%Y-%m-%d",
 
}
 
SUPPORTED_METRICS = {
    "kafka_topic_messages_received_total": {
        "type": "counter",
        "help": "Total de mensagens recebidas pelo monitor Kafka",
        "unit": "",
    }
}
 
metrics = MetricsRegistry()
timeseries = TimeSeriesMetrics()
 
LOG.info("Path para o sqlite %s", settings.sqlite_db_path)
sqlite_repo = SQLiteMetricsRepository(db_path=settings.sqlite_db_path)
 
LOG.info("Configuração de tópicos: %s", settings.topic_alerts_config_path)
alert_manager = TopicAlertManager(
    app_name=settings.app_name,
    config_path=settings.topic_alerts_config_path
)
 
LOG.info("Topic alerts config: %s", settings.topic_alerts_config_path)
 
# Retenção do SQLite (prazos inválidos impedem o app de subir, com a mensagem do erro)
retention_days = (
    build_retention_days(
        settings.sqlite_retention_second_days,
        settings.sqlite_retention_minute_days,
        settings.sqlite_retention_hour_days,
        settings.sqlite_retention_day_days,
    )
    if settings.sqlite_retention_enabled
    else {}
)
retention_worker = RetentionWorker(
    sqlite_repo, retention_days, settings.sqlite_retention_interval_minutes
)

# Mini-PromQL sobre o SQLite: permite usar este app como datasource Prometheus no Grafana
promql_engine = PromQLEngine(settings.sqlite_db_path, retention_days=retention_days)

monitor = KafkaTopicsMonitor(
    settings=settings,
    metrics=metrics,
    timeseries=timeseries,
    sqlite_repo=sqlite_repo,
    alert_manager=alert_manager
)
 
 
 
@asynccontextmanager
async def lifespan(app: FastAPI):
    LOG.info("Iniciando monitor.start()")
    monitor.start()
    retention_worker.start()
    yield
    retention_worker.stop()
    monitor.stop()
 
app = FastAPI(title=settings.app_name, lifespan=lifespan)
 
 
_SCALAR_BINOPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
}
_SCALAR_UNARYOPS = {ast.UAdd: operator.pos, ast.USub: operator.neg}


def _eval_scalar_node(node: ast.AST) -> float:
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
        return node.value
    if isinstance(node, ast.BinOp) and type(node.op) in _SCALAR_BINOPS:
        return _SCALAR_BINOPS[type(node.op)](_eval_scalar_node(node.left), _eval_scalar_node(node.right))
    if isinstance(node, ast.UnaryOp) and type(node.op) in _SCALAR_UNARYOPS:
        return _SCALAR_UNARYOPS[type(node.op)](_eval_scalar_node(node.operand))
    raise ValueError("expressão não suportada")


def eval_simple_scalar(expr: str) -> str | None:
    """Avalia expressões numéricas simples (ex.: "1+1", usado pelo Grafana para testar o datasource).

    Aceita só números, + - * / e parênteses. Potência (**) e qualquer outra
    construção são recusadas: com eval(), "9**9**9**9" travava o worker.
    """
    expr = expr.strip()
    if not expr or len(expr) > 200 or not re.fullmatch(r"[0-9+\-*/(). ]+", expr):
        return None
    try:
        tree = ast.parse(expr, mode="eval")
        return str(_eval_scalar_node(tree.body))
    except (SyntaxError, ValueError, ZeroDivisionError, OverflowError, RecursionError):
        return None


def parse_promql(expr: str) -> dict:
    """
    Suporta:
      kafka_topic_messages_received_total
      kafka_topic_messages_received_total{topic="abc"}

      rate(kafka_topic_messages_received_total[1m])
      rate(kafka_topic_messages_received_total{topic="abc"}[1m])

      sort_desc(kafka_topic_messages_received_total)
      sort_desc(rate(kafka_topic_messages_received_total[1m]))
    """
    expr = " ".join(expr.strip().split())

    # sort_desc(rate(metric[window]))
    m = re.fullmatch(
        r'sort_desc\(rate\(([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{topic="([^"]+)"\})?\[(.+?)\]\)\)',
        expr
    )
    if m:
        metric = m.group(1)
        topic = m.group(2)
        window = m.group(3)
        _validate_metric(metric)
        return {
            "kind": "sort_desc",
            "metric": metric,
            "topic": topic,
            "window": window,
            "use_rate": True,
        }

    # sort_desc(metric)
    m = re.fullmatch(
        r'sort_desc\(([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{topic="([^"]+)"\})?\)',
        expr
    )
    if m:
        metric = m.group(1)
        topic = m.group(2)
        _validate_metric(metric)
        return {
            "kind": "sort_desc",
            "metric": metric,
            "topic": topic,
            "window": None,
            "use_rate": False,
        }

    # rate(metric{...}[window])
    m = re.fullmatch(
        r'rate\(([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{topic="([^"]+)"\})?\[(.+?)\]\)',
        expr
    )
    if m:
        metric = m.group(1)
        topic = m.group(2)
        window = m.group(3)
        _validate_metric(metric)
        return {
            "kind": "metric",
            "metric": metric,
            "topic": topic,
            "window": window,
            "use_rate": True,
        }

    # metric{...} ou metric
    m = re.fullmatch(
        r'([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{topic="([^"]+)"\})?',
        expr
    )
    if m:
        metric = m.group(1)
        topic = m.group(2)
        _validate_metric(metric)
        return {
            "kind": "metric",
            "metric": metric,
            "topic": topic,
            "window": None,
            "use_rate": False,
        }

    raise HTTPException(status_code=400, detail=f"Query não suportada: {expr}")


def parse_ts(value: str | float | int | None) -> float | None:
    if value is None:
        return None

    if isinstance(value, (int, float)):
        return float(value)

    try:
        return float(value)
    except ValueError:
        pass

    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        raise HTTPException(status_code=400, detail=f"Timestamp inválido: {value}")


_DURATION_UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}
_DURATION_PART = re.compile(r"(\d+(?:\.\d+)?)(ms|s|m|h|d|w|y)")


def parse_step_to_seconds(step: str | float | int) -> float:
    """Converte duração Prometheus em segundos: "60", "15s", "5m", "1m30s", "1h0m0s"."""
    if isinstance(step, (int, float)):
        return float(step)

    s = str(step).strip().lower()
    try:
        return float(s)
    except ValueError:
        pass

    parts = _DURATION_PART.findall(s)
    if not parts or "".join(n + u for n, u in parts) != s:
        raise HTTPException(status_code=400, detail=f"Duração inválida: {step}")
    return sum(float(n) * _DURATION_UNITS[u] for n, u in parts)


def _validate_metric(metric: str) -> None:
    if metric not in SUPPORTED_METRICS:
        raise HTTPException(status_code=400, detail=f"Métrica não suportada: {metric}")


BUCKET_SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}


def granularity_from_step(step_seconds: float) -> str:
    """Escolhe a granularidade cujo bucket cabe no step pedido pelo Grafana.

    Antes, qualquer step até 60s usava "second": um painel de 24h lia 86.400
    linhas por tópico. Agora step de 60s usa "minute" (1.440 linhas em 24h).
    """
    if step_seconds < 60:
        return "second"
    if step_seconds < 3600:
        return "minute"
    if step_seconds < 86400:
        return "hour"
    return "day"


def to_bucket_string(ts: float, granularity: str) -> str:
    return datetime.fromtimestamp(ts).strftime(FMT_BY_GRANULARITY[granularity])


def to_epoch_seconds(bucket: str, granularity: str) -> float:
    return datetime.strptime(bucket, FMT_BY_GRANULARITY[granularity]).timestamp()


def build_last_value_vector(rows: list[dict], granularity: str) -> Optional[list]:
    if not rows:
        return None

    last = rows[-1]
    ts = to_epoch_seconds(last["time"], granularity)
    return [ts, str(last["count"])]


def build_raw_matrix(rows: list[dict], granularity: str) -> list[list]:
    values = []
    for row in rows:
        ts = to_epoch_seconds(row["time"], granularity)
        values.append([ts, str(row["count"])])
    return values


def _rate_window_seconds(window: str | None, granularity: str) -> float:
    """Janela do rate() em segundos, nunca menor que um bucket da granularidade."""
    bucket = BUCKET_SECONDS[granularity]
    if not window:
        return float(bucket)
    return max(parse_step_to_seconds(window), float(bucket))


def build_rate_points(
    rows: list[dict],
    granularity: str,
    window: str | None,
    start_ts: float | None = None,
) -> list[list]:
    """Taxa por segundo no estilo rate() do Prometheus, a partir das contagens por bucket.

    O SQLite guarda quantas mensagens chegaram em cada bucket (não um contador
    acumulado). Por isso a taxa em cada ponto é a soma das contagens dos buckets
    dentro da janela, dividida pela duração da janela. A versão anterior
    subtraía um bucket do outro: com fluxo constante o resultado era 0.

    O ponto de cada bucket fica no fim dele (como no Prometheus, a amostra
    representa o que aconteceu até aquele instante). `start_ts` descarta pontos
    anteriores ao início pedido; as linhas antes dele servem só para completar a janela.
    """
    bucket = BUCKET_SECONDS[granularity]
    window_s = _rate_window_seconds(window, granularity)

    points = [
        (to_epoch_seconds(r["time"], granularity) + bucket, float(r["count"]))
        for r in rows
    ]

    values = []
    left = 0
    in_window = 0.0
    for right, (ts, count) in enumerate(points):
        in_window += count
        while points[left][0] <= ts - window_s:
            in_window -= points[left][1]
            left += 1
        if start_ts is None or ts >= start_ts:
            values.append([ts, str(in_window / window_s)])
    return values


def _metric_labels(metric_name: str, topic: str) -> dict:
    return {
        "__name__": metric_name,
        "topic": topic,
    }


def _query_impl(query: str, instant_time: Optional[str | float]) -> dict:
    ts = parse_ts(instant_time) if instant_time is not None else time_module.time()
    q = " ".join(query.strip().split())

    scalar_value = eval_simple_scalar(q)
    if scalar_value is not None:
        return {
            "status": "success",
            "data": {
                "resultType": "scalar",
                "result": [ts, scalar_value],
            },
        }

    parsed = parse_promql(q)
    kind = parsed["kind"]
    metric_name = parsed["metric"]
    topic_filter = parsed["topic"]
    use_rate = parsed["use_rate"]

    # Para instant query, usar granularidade de minuto costuma ser suficiente
    granularity = "minute"
    topics = [topic_filter] if topic_filter else settings.kafka_topics
    result = []

    if use_rate:
        # Usa só buckets completos: o minuto corrente ainda está recebendo
        # mensagens e puxaria a taxa para baixo. A janela cobre os N buckets
        # completos mais recentes, terminando no último completo.
        bucket = BUCKET_SECONDS[granularity]
        last_complete = ts - bucket
        window_s = _rate_window_seconds(parsed["window"], granularity)
        start_bucket = to_bucket_string(last_complete - window_s + bucket, granularity)
        end_bucket = to_bucket_string(last_complete, granularity)
    else:
        start_bucket = None
        end_bucket = to_bucket_string(ts, granularity)

    for tp in topics:
        rows = sqlite_repo.get_series(tp, granularity, start_bucket, end_bucket)

        if use_rate:
            # sem mensagens na janela, a taxa é 0 (e não ausência de série)
            total = sum(float(r["count"]) for r in rows)
            value = [ts, str(total / window_s)]
        else:
            value = build_last_value_vector(rows, granularity)

        if not value:
            continue

        result.append({
            "metric": _metric_labels(metric_name, tp),
            "value": value,
        })

    if kind == "sort_desc":
        result.sort(key=lambda x: float(x["value"][1]), reverse=True)

    return {
        "status": "success",
        "data": {
            "resultType": "vector",
            "result": result,
        },
    }


def _query_range_impl(query: str, start: str, end: str, step: str) -> dict:
    q = " ".join(query.strip().split())
    parsed = parse_promql(q)

    metric_name = parsed["metric"]
    topic_filter = parsed["topic"]
    use_rate = parsed["use_rate"]

    start_ts = parse_ts(start)
    end_ts = parse_ts(end)
    step_seconds = parse_step_to_seconds(step)

    granularity = granularity_from_step(step_seconds)
    # período mais antigo que a retenção da granularidade: usa a mais fina que ainda existe
    floor = finest_available(start_ts, retention_days)
    if BUCKET_SECONDS[floor] > BUCKET_SECONDS[granularity]:
        granularity = floor

    if use_rate:
        # busca também a janela anterior ao início, para o primeiro ponto ter a janela completa
        window_s = _rate_window_seconds(parsed["window"], granularity)
        start_bucket = to_bucket_string(start_ts - window_s, granularity)
    else:
        start_bucket = to_bucket_string(start_ts, granularity)
    end_bucket = to_bucket_string(end_ts, granularity)

    topics = [topic_filter] if topic_filter else settings.kafka_topics
    result = []

    for tp in topics:
        rows = sqlite_repo.get_series(tp, granularity, start_bucket, end_bucket)
        if not rows:
            continue

        if use_rate:
            values = build_rate_points(rows, granularity, parsed["window"], start_ts=start_ts)
        else:
            values = build_raw_matrix(rows, granularity)

        if not values:
            continue

        result.append({
            "metric": _metric_labels(metric_name, tp),
            "values": values,
        })

    # Em query_range, se vier sort_desc, ordenamos pela última amostra da série
    if parsed["kind"] == "sort_desc":
        result.sort(
            key=lambda x: float(x["values"][-1][1]) if x["values"] else float("-inf"),
            reverse=True,
        )

    return {
        "status": "success",
        "data": {
            "resultType": "matrix",
            "result": result,
        },
    }


@app.get("/")
def root():
    return {
        "app": settings.app_name,
        "status": "running",
        "topics": settings.kafka_topics,
    }
 
 
@app.get("/health")
def healthcheck():
    status = liveness(monitor.is_running())
    code = 200 if status.status == "UP" else 503
    return JSONResponse(
        status_code=code,
        content={"status": status.status, "checks": status.details},
    )
 
 
@app.get("/ready")
def readinesscheck():
    status = readiness(
        is_running=monitor.is_running(),
        metrics=metrics,
        settings=settings,
    )
    code = 200 if status.status == "UP" else 503
    return JSONResponse(
        status_code=code,
        content={"status": status.status, "checks": status.details},
    )
 
 
@app.get("/metrics")
def prometheus_metrics():
    return Response(
        content=metrics.prometheus_payload(),
        media_type=metrics.prometheus_content_type(),
    )
 
 
@app.get("/topics")
def list_topics():
    # usa os tópicos configurados para garantir dropdown mesmo antes de receber mensagens
    return {
        "topics": settings.kafka_topics
    }
 
 
@app.get("/timeseries/{topic}")
def topic_timeseries(
    topic: str,
    granularity: str = Query("minute", pattern="^(second|minute|hour|day)$"),
    start: str | None = None,
    end: str | None = None,
):
    if topic not in settings.kafka_topics:
        return JSONResponse(
            status_code=404,
            content={"error": f"Tópico '{topic}' não configurado"}
        )
 
    return {
        "topic": topic,
        "granularity": granularity,
        "start": start,
        "end": end,
        "series": sqlite_repo.get_series(topic, granularity, start, end),
    }
 
 
@app.get("/grafana/timeseries/{topic}")
def grafana_timeseries(
    topic: str,
    granularity: str = "minute",
    start: str | None = None,
    end: str | None = None,
):
    rows = sqlite_repo.get_series(topic, granularity, start, end)
    fmt = FMT_BY_GRANULARITY[granularity]
 
    result = []
    for row in rows:
        dt = datetime.strptime(row["time"], fmt)
        ts_ms = int(dt.timestamp() * 1000)
 
        result.append({
            "time": ts_ms,
            "value": row["count"],
            "metric": topic,
        })
 
    return result
 
 
@app.get("/api/v1/status/buildinfo")
def prom_buildinfo():
    return {
        "status": "success",
        "revision": "0.1.0-fastapi-prom-compat",
        "branch": "main",
        "buildUser": "sgn",
        "buildDate": "2026-04-07T00:00:00Z",
        "goVersion": "n/a",
    }
 
 
# ---------------------------------------------------------------------------
# API compatível com Prometheus (datasource do Grafana)
#
# Consultas que o parser antigo entende (kafka_topic_messages_received_total e
# expressões numéricas como "1+1") continuam no código antigo, para não mudar os
# painéis existentes. O resto vai para o mini-PromQL (app/promql.py).
# ---------------------------------------------------------------------------

async def _prom_params(request: Request) -> dict[str, list[str]]:
    """Junta parâmetros da URL e do formulário (o Grafana usa GET ou POST)."""
    params: dict[str, list[str]] = {}
    for key, value in request.query_params.multi_items():
        params.setdefault(key, []).append(value)
    if request.method == "POST":
        form = await request.form()
        for key, value in form.multi_items():
            params.setdefault(key, []).append(str(value))
    return params


def _first(params: dict[str, list[str]], name: str, default: str | None = None) -> str | None:
    values = params.get(name)
    return values[0] if values else default


def _optional_ts(params: dict[str, list[str]], name: str) -> float | None:
    value = _first(params, name)
    return parse_ts(value) if value else None


def _prom_error(message: str, status_code: int = 400) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"status": "error", "errorType": "bad_data", "error": message},
    )


async def _prom_handle(request: Request, fn):
    params = await _prom_params(request)
    try:
        # SQLite bloqueia: roda fora do event loop
        return await run_in_threadpool(fn, params)
    except PromQLError as e:
        return _prom_error(str(e))
    except HTTPException as e:
        return _prom_error(str(e.detail), e.status_code)


def _is_legacy_query(q: str) -> bool:
    try:
        parse_promql(q)
        return True
    except HTTPException:
        return False


def _run_query(params: dict[str, list[str]]) -> dict:
    q = " ".join((_first(params, "query") or "").split())
    time_param = _first(params, "time")
    if eval_simple_scalar(q) is not None or _is_legacy_query(q):
        return _query_impl(q, time_param)
    t = parse_ts(time_param) if time_param else time_module.time()
    return {"status": "success", "data": promql_engine.query(q, t)}


def _run_query_range(params: dict[str, list[str]]) -> dict:
    q = " ".join((_first(params, "query") or "").split())
    start, end = _first(params, "start"), _first(params, "end")
    step = _first(params, "step", "60")
    if not start or not end:
        raise PromQLError("start e end são obrigatórios")
    if _is_legacy_query(q):
        return _query_range_impl(q, start, end, step)
    return {
        "status": "success",
        "data": promql_engine.query_range(q, parse_ts(start), parse_ts(end), parse_step_to_seconds(step)),
    }


@app.api_route("/api/v1/query", methods=["GET", "POST"])
async def prom_query(request: Request):
    return await _prom_handle(request, _run_query)


@app.api_route("/api/v1/query_range", methods=["GET", "POST"])
async def prom_query_range(request: Request):
    return await _prom_handle(request, _run_query_range)


@app.api_route("/api/v1/labels", methods=["GET", "POST"])
async def prom_labels(request: Request):
    return await _prom_handle(request, lambda p: {
        "status": "success",
        "data": promql_engine.label_names(p.get("match[]", [])),
    })


@app.api_route("/api/v1/label/{name}/values", methods=["GET", "POST"])
async def prom_label_values(name: str, request: Request):
    return await _prom_handle(request, lambda p: {
        "status": "success",
        "data": promql_engine.label_values(
            name, p.get("match[]", []), _optional_ts(p, "start"), _optional_ts(p, "end")
        ),
    })


@app.api_route("/api/v1/series", methods=["GET", "POST"])
async def prom_series(request: Request):
    return await _prom_handle(request, lambda p: {
        "status": "success",
        "data": promql_engine.series(
            p.get("match[]", []), _optional_ts(p, "start"), _optional_ts(p, "end")
        ),
    })


@app.api_route("/api/v1/metadata", methods=["GET", "POST"])
async def prom_metadata(request: Request):
    def build(p: dict[str, list[str]]) -> dict:
        # "metic" era o nome antigo (com erro de digitação), mantido por compatibilidade
        metric = _first(p, "metric") or _first(p, "metic")
        data = promql_engine.metadata(metric)
        limit = _first(p, "limit")
        if limit is not None and int(limit) >= 0:
            data = dict(list(data.items())[:int(limit)])
        return {"status": "success", "data": data}

    return await _prom_handle(request, build)


@app.api_route("/api/v1/query_exemplars", methods=["GET", "POST"])
async def prom_query_exemplars():
    # sem exemplars; responder vazio evita erro no painel do Grafana
    return {"status": "success", "data": []}


@app.get("/sqlite/debug")
def sqlite_debug(
    topic: str | None = None,
    granularity: str | None = None,
    limit: int = 100,
):
    return {
        "data": sqlite_repo.list_rows(
            topic=topic,
            granularity=granularity,
            limit=limit
        )
    }
 
 
@app.get("/sqlite/retention")
def sqlite_retention():
    return retention_worker.status()


@app.get("/sqlite/debug-time")
def sqlite_debug_time(
    topic: str | None = None,
    granularity: str | None = None,
    limit: int = 100,
):
    return {
        "data": sqlite_repo.list_rows_with_parsed_time(
            topic=topic,
            granularity=granularity,
            limit=limit
        )
    }
 
 
@app.post("/alert/reload")
def reload_alerts_post():
    alert_manager.load()
    return {"status": "ok"}
 
 
@app.get("/alert/reload")
def reload_alerts():
    alert_manager.load()
    return {"status": "ok"}
 
 
@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
 
    return """
<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="UTF-8" />
<title>Dashboard Kafka</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
 
        body {
 
          font-family: Arial, sans-serif;
 
          margin: 24px;
 
        }
 
        .row {
 
          display: flex;
 
          gap: 12px;
 
          flex-wrap: wrap;
 
          margin-bottom: 16px;
 
          align-items: end;
 
        }
 
        .field {
 
          display: flex;
 
          flex-direction: column;
 
          min-width: 220px;
 
        }
 
        label {
 
          margin-bottom: 6px;
 
          font-weight: bold;
 
        }
 
        input, select, button {
 
          padding: 8px;
 
          font-size: 14px;
 
        }
 
        .hint {
 
          color: #555;
 
          margin-bottom: 12px;
 
        }
 
        .actions {
 
          display: flex;
 
          gap: 8px;
 
          flex-wrap: wrap;
 
        }
 
        canvas {
 
          margin-top: 20px;
 
          max-width: 100%;
 
        }
</style>
</head>
<body>
<h2>Dashboard Kafka</h2>
 
      <div class="row">
<div class="field">
<label for="topic">Tópico</label>
<select id="topic"></select>
</div>
 
        <div class="field">
<label for="granularity">Granularidade</label>
<select id="granularity">
<option value="second">Segundo</option>
<option value="minute" selected>Minuto</option>
<option value="hour">Hora</option>
<option value="day">Dia</option>
</select>
</div>
 
        <div class="field">
<label for="quickRange">Período rápido</label>
<select id="quickRange" onchange="aplicarPeriodoRapido()">
<option value="">Selecione</option>
<option value="5m">Últimos 5 minutos</option>
<option value="15m">Últimos 15 minutos</option>
<option value="1h">Última 1 hora</option>
<option value="24h">Últimas 24 horas</option>
<option value="7d">Últimos 7 dias</option>
</select>
</div>
</div>
 
      <div class="row">
<div class="field">
<label for="start">Início</label>
<input id="start" type="datetime-local" step="1" />
</div>
 
        <div class="field">
<label for="end">Fim</label>
<input id="end" type="datetime-local" step="1" />
</div>
 
        <div class="field actions">
<label>&nbsp;</label>
<div class="actions">
<button onclick="carregarGrafico()">Atualizar</button>
<button onclick="limparPeriodo()">Limpar período</button>
</div>
</div>
</div>
 
      <div class="hint">
 
        A granularidade escolhida controla como o período será enviado:
 
        segundo, minuto, hora ou dia.
</div>
 
      <canvas id="grafico" width="1100" height="420"></canvas>
 
      <script>
 
        let chart = null;
 
        async function carregarTopicos() {
 
          const resp = await fetch('topics');
 
          const data = await resp.json();
 
          const select = document.getElementById('topic');
 
          select.innerHTML = '';
 
          for (const topic of data.topics) {
 
            const opt = document.createElement('option');
 
            opt.value = topic;
 
            opt.textContent = topic;
 
            select.appendChild(opt);
 
          }
 
        }
 
        function pad(n) {
 
          return String(n).padStart(2, '0');
 
        }
 
        function formatDatetimeLocal(date) {
 
          return (
 
            date.getFullYear() + '-' +
 
            pad(date.getMonth() + 1) + '-' +
 
            pad(date.getDate()) + 'T' +
 
            pad(date.getHours()) + ':' +
 
            pad(date.getMinutes()) + ':' +
 
            pad(date.getSeconds())
 
          );
 
        }
 
        function toApiFormat(value, granularity) {
 
          if (!value) return '';
 
          // value vindo do datetime-local: YYYY-MM-DDTHH:MM ou YYYY-MM-DDTHH:MM:SS
 
          const normalized = value.replace('T', ' ');
 
          if (granularity === 'second') {
 
            if (normalized.length === 16) {
 
              return normalized + ':00';
 
            }
 
            return normalized;
 
          }
 
          if (granularity === 'minute') {
 
            return normalized.slice(0, 16);
 
          }
 
          if (granularity === 'hour') {
 
            return normalized.slice(0, 13);
 
          }
 
          if (granularity === 'day') {
 
            return normalized.slice(0, 10);
 
          }
 
          return normalized;
 
        }
 
        function aplicarPeriodoRapido() {
 
          const value = document.getElementById('quickRange').value;
 
          if (!value) return;
 
          const now = new Date();
 
          const start = new Date(now.getTime());
 
          if (value === '5m') {
 
            start.setMinutes(start.getMinutes() - 5);
 
          } else if (value === '15m') {
 
            start.setMinutes(start.getMinutes() - 15);
 
          } else if (value === '1h') {
 
            start.setHours(start.getHours() - 1);
 
          } else if (value === '24h') {
 
            start.setHours(start.getHours() - 24);
 
          } else if (value === '7d') {
 
            start.setDate(start.getDate() - 7);
 
          }
 
          document.getElementById('start').value = formatDatetimeLocal(start);
 
          document.getElementById('end').value = formatDatetimeLocal(now);
 
        }
 
        function limparPeriodo() {
 
          document.getElementById('start').value = '';
 
          document.getElementById('end').value = '';
 
          document.getElementById('quickRange').value = '';
 
        }
 
        async function carregarGrafico() {
 
          const topic = document.getElementById('topic').value;
 
          const granularity = document.getElementById('granularity').value;
 
          const startRaw = document.getElementById('start').value;
 
          const endRaw = document.getElementById('end').value;
 
          const start = toApiFormat(startRaw, granularity);
 
          const end = toApiFormat(endRaw, granularity);
 
          const params = new URLSearchParams();
 
          params.set('granularity', granularity);
 
          if (start) params.set('start', start);
 
          if (end) params.set('end', end);
 
          const resp = await fetch(`timeseries/${encodeURIComponent(topic)}?${params.toString()}`);
 
          const data = await resp.json();
 
          const labels = data.series.map(x => x.time);
 
          const values = data.series.map(x => x.count);
 
          if (chart) {
 
            chart.destroy();
 
          }
 
          chart = new Chart(document.getElementById('grafico'), {
 
            type: 'line',
 
            data: {
 
              labels,
 
              datasets: [{
 
                label: `Mensagens - ${topic} (${granularity})`,
 
                data: values,
 
                fill: false,
 
                tension: 0.15
 
              }]
 
            },
 
            options: {
 
              responsive: true,
 
              animation: false,
 
              scales: {
 
                y: {
 
                  beginAtZero: true,
 
                  title: {
 
                    display: true,
 
                    text: 'Quantidade de mensagens'
 
                  }
 
                },
 
                x: {
 
                  title: {
 
                    display: true,
 
                    text: 'Tempo'
 
                  }
 
                }
 
              }
 
            }
 
          });
 
        }
 
        async function init() {
 
          await carregarTopicos();
 
          aplicarPeriodoRapidoPadrao();
 
          await carregarGrafico();
 
        }
 
        function aplicarPeriodoRapidoPadrao() {
 
          document.getElementById('quickRange').value = '1h';
 
          aplicarPeriodoRapido();
 
        }
 
        document.getElementById('granularity')?.addEventListener('change', () => {
 
          // mantém os valores dos campos; só muda o formato enviado à API
 
        });
 
        init();
 
        setInterval(carregarGrafico, 5000);
</script>
</body>
</html>
 
    """
 
