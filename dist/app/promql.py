"""Mini-PromQL sobre o SQLite do monitor.

Permite usar este app como datasource "Prometheus" no Grafana sem ter um
Prometheus de verdade. As séries vêm das tabelas agregadas por bucket
(topic_metrics, span_metrics e payload_discards), gravadas a cada flush.

Suportado:
  - seletores com filtros = != =~ !~   ex.: nifi_spans_total{flow="log_pix", processor=~"Exec.*"}
  - rate(v[janela]), increase(v[janela])  (só para contadores)
  - sum, avg, min, max, count, topk, bottomk  com  by (...) / without (...)
  - + - * / % ^, comparações (== != > < >= <=, com ou sem bool), and / or / unless
  - time(), vector(n), scalar(v), sort(v), sort_desc(v), abs, ceil, floor, round, clamp_min, clamp_max

Não suportado: subqueries ([5m:1m]), offset, on()/ignoring()/group_left, *_over_time,
histogram_quantile. Essas construções devolvem erro 400 com mensagem clara.

Semântica dos contadores: o SQLite guarda quanto cada contador aumentou em cada
bucket. rate()/increase() somam os buckets cujo fim cai em (t - janela, t]. O
seletor puro de um contador devolve o total acumulado desde o início do banco,
como faria o Prometheus. A resolução é a do bucket escolhido (segundo, minuto,
hora ou dia), conforme o step e a janela.
"""
from __future__ import annotations

import ast
import bisect
import math
import operator
import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Iterable, Optional, Union

from app.retention import finest_available


class PromQLError(ValueError):
    """Erro na consulta. A API devolve HTTP 400 (errorType bad_data)."""


MAX_POINTS = 11000  # mesmo limite do Prometheus por série

# ---------------------------------------------------------------------------
# Durações e buckets
# ---------------------------------------------------------------------------

_DURATION_UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}
_DURATION_PART = re.compile(r"(\d+(?:\.\d+)?)(ms|s|m|h|d|w|y)")


def parse_duration(value: Union[str, float, int]) -> float:
    """"60", "15s", "5m", "1m30s", "1h0m0s" -> segundos."""
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip().lower()
    try:
        return float(s)
    except ValueError:
        pass
    parts = _DURATION_PART.findall(s)
    if not parts or "".join(n + u for n, u in parts) != s:
        raise PromQLError(f"duração inválida: {value!r}")
    return sum(float(n) * _DURATION_UNITS[u] for n, u in parts)


# do maior para o menor
_GRANULARITIES = (
    ("day", 86400, "%Y-%m-%d"),
    ("hour", 3600, "%Y-%m-%d %H"),
    ("minute", 60, "%Y-%m-%d %H:%M"),
    ("second", 1, "%Y-%m-%d %H:%M:%S"),
)
_SIZE = {g: size for g, size, _ in _GRANULARITIES}
_FMT = {g: fmt for g, _, fmt in _GRANULARITIES}


def _pick_granularity(max_bucket_seconds: float, divides: Optional[float] = None) -> str:
    """Maior bucket que cabe no limite pedido (no mínimo, segundo).

    Com `divides`, o bucket também precisa dividir esse valor exatamente: assim
    uma janela de 2m30s nunca usa buckets de minuto (2 ou 3 buckets alternados
    fariam a taxa oscilar).
    """
    for g, size, _ in _GRANULARITIES:
        if size <= max_bucket_seconds and (divides is None or divides % size == 0):
            return g
    return "second"


# Fração da janela que um bucket pode ocupar. O bucket em andamento fica de fora
# (está incompleto), então o resultado chega com atraso de até um bucket:
# instantânea (Stat/Table) até 1/60 da janela; gráfico até 1/4 da janela e nunca maior que o step.
_INSTANT_BUCKETS_PER_WINDOW = 60
_RANGE_BUCKETS_PER_WINDOW = 4


def _bucket_str(ts: float, granularity: str) -> str:
    return datetime.fromtimestamp(ts).strftime(_FMT[granularity])


def _bucket_start(bucket: str, granularity: str) -> float:
    return datetime.strptime(bucket, _FMT[granularity]).timestamp()


def _align(ts: float, granularity: str) -> float:
    """Início do bucket que contém ts."""
    return _bucket_start(_bucket_str(ts, granularity), granularity)


# ---------------------------------------------------------------------------
# Catálogo: métrica PromQL -> tabela/coluna do SQLite
# ---------------------------------------------------------------------------

SPAN_DIMS = (
    "topic", "service_name", "service_namespace", "environment",
    "flow", "processor", "nifi_status", "destination",
)


@dataclass(frozen=True)
class Variant:
    """Uma coluna (ou expressão) que vira série, com rótulos fixos opcionais."""
    value_sql: str
    fixed: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class MetricDef:
    name: str
    kind: str          # "counter" ou "last_seen" (gauge: epoch do último bucket com dados)
    help: str
    table: str
    labels: tuple[str, ...]
    variants: tuple[Variant, ...]
    where: str = ""
    unit: str = ""

    @property
    def prom_type(self) -> str:
        return "counter" if self.kind == "counter" else "gauge"

    @property
    def label_names(self) -> tuple[str, ...]:
        return self.labels + tuple(k for k, _ in self.variants[0].fixed)


def _span_counter(name: str, help_text: str, column: str, unit: str = "") -> MetricDef:
    return MetricDef(name, "counter", help_text, "span_metrics", SPAN_DIMS, (Variant(column),), unit=unit)


CATALOG: dict[str, MetricDef] = {m.name: m for m in (
    MetricDef(
        "kafka_topic_messages_received_total", "counter",
        "Total de mensagens recebidas pelo monitor", "topic_metrics",
        ("topic",), (Variant("count_messages"),),
    ),
    MetricDef(
        "nifi_spans_total", "counter",
        "Spans recebidos, por status do span OTLP (ok inclui unset)", "span_metrics",
        SPAN_DIMS,
        (
            Variant("spans - spans_error", (("span_status", "ok"),)),
            Variant("spans_error", (("span_status", "error"),)),
        ),
    ),
    _span_counter("nifi_processor_flowfiles_total", "FlowFiles processados", "flowfiles"),
    _span_counter("nifi_processor_bytes_total", "Bytes processados", "bytes", unit="bytes"),
    _span_counter("nifi_record_count_total", "Registros processados", "records"),
    _span_counter("nifi_bad_date_count_total", "Registros com data inválida", "bad_dates"),
    _span_counter("nifi_span_duration_seconds_sum", "Soma da duração dos spans", "duration_sum_seconds", unit="seconds"),
    _span_counter("nifi_span_duration_seconds_count", "Quantidade de spans com duração", "spans"),
    MetricDef(
        "nifi_span_last_end_timestamp_seconds", "last_seen",
        "Epoch aproximado do último span (resolução do bucket consultado)", "span_metrics",
        SPAN_DIMS, (Variant("spans"),), where="spans > 0", unit="seconds",
    ),
    MetricDef(
        "kafka_payload_discarded_total", "counter",
        "Mensagens descartadas por não serem OTLP válido, por motivo", "payload_discards",
        ("topic", "reason"), (Variant("count"),), where="reason <> 'invalid_span'",
    ),
    MetricDef(
        "nifi_spans_invalid_total", "counter",
        "Spans malformados ignorados dentro de mensagens OTLP", "payload_discards",
        ("topic",), (Variant("count"),), where="reason = 'invalid_span'",
    ),
)}


# ---------------------------------------------------------------------------
# AST
# ---------------------------------------------------------------------------

Labels = tuple  # tuple[tuple[str, str], ...] ordenada


def _labels(d: dict[str, str]) -> Labels:
    return tuple(sorted(d.items()))


def _drop_name(labels: Labels) -> Labels:
    return tuple((k, v) for k, v in labels if k != "__name__")


@dataclass(frozen=True)
class Matcher:
    name: str
    op: str
    value: str
    regex: Optional[re.Pattern] = field(default=None, compare=False)

    @classmethod
    def build(cls, name: str, op: str, value: str) -> "Matcher":
        regex = None
        if op in ("=~", "!~"):
            try:
                regex = re.compile(value)
            except re.error as e:
                raise PromQLError(f"regex inválida em {name}{op}{value!r}: {e}")
        return cls(name, op, value, regex)

    def matches(self, v: str) -> bool:
        if self.op == "=":
            return v == self.value
        if self.op == "!=":
            return v != self.value
        hit = self.regex.fullmatch(v) is not None  # PromQL ancora a regex
        return hit if self.op == "=~" else not hit


@dataclass
class NumberLit:
    value: float


@dataclass
class StringLit:
    value: str


@dataclass
class Selector:
    name: Optional[str]
    matchers: list[Matcher]
    range: Optional[float] = None


@dataclass
class Call:
    func: str
    args: list


@dataclass
class Aggregate:
    op: str
    expr: Any
    grouping: Optional[list[str]]
    without: bool
    param: Any = None


@dataclass
class Binary:
    op: str
    left: Any
    right: Any
    bool_mod: bool = False


@dataclass
class Unary:
    op: str
    expr: Any


# ---------------------------------------------------------------------------
# Lexer / parser
# ---------------------------------------------------------------------------

_TOKEN = re.compile(r"""
    (?P<ws>\s+)
  | (?P<number>(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?(?![\w:]))
  | (?P<duration>\[[^\[\]]*\])
  | (?P<string>"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`[^`]*`)
  | (?P<ident>[a-zA-Z_:][a-zA-Z0-9_:]*)
  | (?P<op>=~|!~|!=|==|>=|<=|[-+*/%^(){},=<>])
""", re.X)

AGGREGATIONS = {"sum", "avg", "min", "max", "count", "topk", "bottomk"}
FUNCTIONS = {
    "rate", "increase", "time", "vector", "scalar", "sort", "sort_desc",
    "abs", "ceil", "floor", "round", "clamp_min", "clamp_max",
}
_UNSUPPORTED_MODIFIERS = {"on", "ignoring", "group_left", "group_right", "offset", "@"}
_COMPARISONS = {"==", "!=", ">", "<", ">=", "<="}


def _tokenize(expr: str) -> list[tuple[str, str]]:
    tokens, pos = [], 0
    while pos < len(expr):
        m = _TOKEN.match(expr, pos)
        if not m:
            raise PromQLError(f"caractere inesperado na posição {pos}: {expr[pos:pos + 10]!r}")
        pos = m.end()
        if m.lastgroup != "ws":
            tokens.append((m.lastgroup, m.group()))
    tokens.append(("eof", ""))
    return tokens


def _unquote(text: str) -> str:
    if text.startswith("`"):
        return text[1:-1]
    try:
        return ast.literal_eval(text)
    except (ValueError, SyntaxError):
        raise PromQLError(f"string inválida: {text}")


class _Parser:
    def __init__(self, expr: str) -> None:
        self.tokens = _tokenize(expr)
        self.pos = 0

    def peek(self, offset: int = 0) -> tuple[str, str]:
        return self.tokens[min(self.pos + offset, len(self.tokens) - 1)]

    def next(self) -> tuple[str, str]:
        tok = self.tokens[self.pos]
        self.pos += 1
        return tok

    def expect(self, text: str) -> None:
        kind, got = self.next()
        if got != text:
            raise PromQLError(f"esperado {text!r}, encontrado {got or 'fim da consulta'!r}")

    def expect_ident(self) -> str:
        kind, text = self.next()
        if kind != "ident":
            raise PromQLError(f"esperado nome, encontrado {text or 'fim da consulta'!r}")
        return text

    def parse(self) -> Any:
        node = self.expr()
        if self.peek()[0] != "eof":
            raise PromQLError(f"token inesperado: {self.peek()[1]!r}")
        return node

    # precedência (menor -> maior): or, and/unless, comparação, + -, * / %, unário, ^
    def expr(self) -> Any:
        left = self.and_expr()
        while self.peek() == ("ident", "or"):
            self.next()
            left = Binary("or", left, self.and_expr())
        return left

    def and_expr(self) -> Any:
        left = self.comparison()
        while self.peek()[0] == "ident" and self.peek()[1] in ("and", "unless"):
            op = self.next()[1]
            left = Binary(op, left, self.comparison())
        return left

    def _check_modifier(self) -> None:
        kind, text = self.peek()
        if kind == "ident" and text in _UNSUPPORTED_MODIFIERS:
            raise PromQLError(f"modificador {text!r} não suportado")

    def comparison(self) -> Any:
        left = self.additive()
        while self.peek()[0] == "op" and self.peek()[1] in _COMPARISONS:
            op = self.next()[1]
            bool_mod = False
            if self.peek() == ("ident", "bool"):
                self.next()
                bool_mod = True
            self._check_modifier()
            left = Binary(op, left, self.additive(), bool_mod)
        return left

    def additive(self) -> Any:
        left = self.multiplicative()
        while self.peek()[0] == "op" and self.peek()[1] in ("+", "-"):
            op = self.next()[1]
            self._check_modifier()
            left = Binary(op, left, self.multiplicative())
        return left

    def multiplicative(self) -> Any:
        left = self.unary()
        while self.peek()[0] == "op" and self.peek()[1] in ("*", "/", "%"):
            op = self.next()[1]
            self._check_modifier()
            left = Binary(op, left, self.unary())
        return left

    def unary(self) -> Any:
        if self.peek()[0] == "op" and self.peek()[1] in ("-", "+"):
            op = self.next()[1]
            return Unary(op, self.unary())
        return self.power()

    def power(self) -> Any:
        base = self.primary()
        if self.peek() == ("op", "^"):
            self.next()
            return Binary("^", base, self.unary())  # associativo à direita
        return base

    def primary(self) -> Any:
        kind, text = self.peek()
        if kind == "number":
            self.next()
            return NumberLit(float(text))
        if kind == "string":
            self.next()
            return StringLit(_unquote(text))
        if text == "(":
            self.next()
            node = self.expr()
            self.expect(")")
            if self.peek()[0] == "duration":
                raise PromQLError("subquery não suportada")
            return node
        if text == "{":
            return self.selector(None)
        if kind == "ident":
            nxt = self.peek(1)
            low = text.lower()
            if low in AGGREGATIONS and (nxt[1] == "(" or nxt[1] in ("by", "without")):
                return self.aggregate()
            if nxt[1] == "(":
                if low not in FUNCTIONS:
                    raise PromQLError(f"função não suportada: {text}")
                return self.call()
            return self.selector(text)
        raise PromQLError(f"token inesperado: {text or 'fim da consulta'!r}")

    def selector(self, name: Optional[str]) -> Selector:
        if name is not None:
            self.next()
        matchers: list[Matcher] = []
        if self.peek()[1] == "{":
            self.next()
            while self.peek()[1] != "}":
                label = self.expect_ident()
                kind, op = self.next()
                if op not in ("=", "!=", "=~", "!~"):
                    raise PromQLError(f"operador de rótulo inválido: {op!r}")
                kind, value = self.next()
                if kind != "string":
                    raise PromQLError(f"valor do rótulo {label} precisa estar entre aspas")
                matchers.append(Matcher.build(label, op, _unquote(value)))
                if self.peek()[1] == ",":
                    self.next()
                elif self.peek()[1] != "}":
                    raise PromQLError(f"esperado ',' ou '}}', encontrado {self.peek()[1]!r}")
            self.next()
        if name is None and not any(m.name == "__name__" for m in matchers):
            raise PromQLError("o seletor precisa do nome da métrica")
        rng = None
        if self.peek()[0] == "duration":
            text = self.next()[1][1:-1].strip()
            if ":" in text:
                raise PromQLError("subquery não suportada")
            rng = parse_duration(text)
            if rng <= 0:
                raise PromQLError("a janela precisa ser maior que zero")
        self._check_modifier()
        return Selector(name, matchers, rng)

    def _grouping(self) -> tuple[list[str], bool]:
        kw = self.next()[1]
        self.expect("(")
        names = []
        while self.peek()[1] != ")":
            names.append(self.expect_ident())
            if self.peek()[1] == ",":
                self.next()
        self.next()
        return names, kw == "without"

    def aggregate(self) -> Aggregate:
        op = self.next()[1].lower()
        grouping, without = None, False
        if self.peek()[1] in ("by", "without"):
            grouping, without = self._grouping()
        self.expect("(")
        param = None
        if op in ("topk", "bottomk"):
            param = self.expr()
            self.expect(",")
        node = self.expr()
        self.expect(")")
        if grouping is None and self.peek()[1] in ("by", "without"):
            grouping, without = self._grouping()
        return Aggregate(op, node, grouping, without, param)

    def call(self) -> Call:
        func = self.next()[1].lower()
        self.expect("(")
        args = []
        while self.peek()[1] != ")":
            args.append(self.expr())
            if self.peek()[1] == ",":
                self.next()
            elif self.peek()[1] != ")":
                raise PromQLError(f"esperado ',' ou ')' em {func}()")
        self.next()
        return Call(func, args)


def parse(expr: str) -> Any:
    if not expr or not expr.strip():
        raise PromQLError("consulta vazia")
    return _Parser(expr).parse()


def parse_selector(expr: str) -> Selector:
    node = parse(expr)
    if not isinstance(node, Selector) or node.range is not None:
        raise PromQLError(f"match[] precisa ser um seletor simples: {expr}")
    return node


# ---------------------------------------------------------------------------
# Valores
# ---------------------------------------------------------------------------

@dataclass
class Scalar:
    values: list[float]


@dataclass
class Vector:
    series: dict[Labels, list[Optional[float]]]


@dataclass
class _Ctx:
    steps: list[float]
    step: Optional[float]          # None em consulta instantânea
    conn: sqlite3.Connection

    @property
    def is_range(self) -> bool:
        return self.step is not None


def _div(a: float, b: float) -> float:
    if b == 0:
        if a == 0 or math.isnan(a):
            return math.nan
        return math.copysign(math.inf, a) * math.copysign(1.0, b)
    return a / b


def _safe(fn: Callable[[float, float], float], a: float, b: float) -> float:
    try:
        return fn(a, b)
    except (ZeroDivisionError, ValueError):
        return math.nan
    except OverflowError:
        return math.inf


def _pow(a: float, b: float) -> float:
    try:
        r = a ** b
        return math.nan if isinstance(r, complex) else r
    except ZeroDivisionError:
        return math.inf


_ARITH: dict[str, Callable[[float, float], float]] = {
    "+": operator.add, "-": operator.sub, "*": operator.mul,
    "/": _div, "%": math.fmod, "^": _pow,
}
_CMP: dict[str, Callable[[float, float], bool]] = {
    "==": operator.eq, "!=": operator.ne, ">": operator.gt,
    "<": operator.lt, ">=": operator.ge, "<=": operator.le,
}


def _fmt(v: float) -> str:
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "+Inf" if v > 0 else "-Inf"
    if v == int(v) and abs(v) < 1e15:
        return str(int(v))
    return repr(float(v))


# ---------------------------------------------------------------------------
# Motor
# ---------------------------------------------------------------------------

class PromQLEngine:
    def __init__(self, db_path: str, retention_days: Optional[dict[str, float]] = None) -> None:
        self.db_path = db_path
        # {granularidade: dias}; ausente = guardada para sempre
        self.retention_days = dict(retention_days or {})

    def _coarsen(self, g: str, oldest_ts: float) -> str:
        """Troca `g` pela granularidade mais fina que ainda tem dados desde `oldest_ts`."""
        floor = finest_available(oldest_ts, self.retention_days)
        return floor if _SIZE[floor] > _SIZE[g] else g

    def _connect(self) -> sqlite3.Connection:
        # timeout: o monitor grava a cada flush; o leitor espera em vez de falhar
        return sqlite3.connect(self.db_path, timeout=5)

    # ----- API pública -----

    def query(self, expr: str, t: float) -> dict:
        node = parse(expr)
        with closing(self._connect()) as conn:
            result = self._eval(node, _Ctx([t], None, conn))
        if isinstance(result, Scalar):
            return {"resultType": "scalar", "result": [t, _fmt(result.values[0])]}
        if isinstance(result, StringLit):
            return {"resultType": "string", "result": [t, result.value]}
        return {
            "resultType": "vector",
            "result": [
                {"metric": dict(labels), "value": [t, _fmt(values[0])]}
                for labels, values in result.series.items()
                if values[0] is not None
            ],
        }

    def query_range(self, expr: str, start: float, end: float, step: float) -> dict:
        if step <= 0:
            raise PromQLError("step precisa ser maior que zero")
        if end < start:
            raise PromQLError("end precisa ser maior ou igual a start")
        n = int((end - start) // step) + 1
        if n > MAX_POINTS:
            raise PromQLError(
                f"a consulta passaria de {MAX_POINTS} pontos por série; aumente o step (hoje {step:g}s)"
            )
        steps = [start + i * step for i in range(n)]
        node = parse(expr)
        with closing(self._connect()) as conn:
            result = self._eval(node, _Ctx(steps, step, conn))
        if isinstance(result, StringLit):
            raise PromQLError("consulta de intervalo não pode devolver string")
        if isinstance(result, Scalar):
            series = {(): result.values}
        else:
            series = result.series
        out = []
        for labels, values in series.items():
            points = [[t, _fmt(v)] for t, v in zip(steps, values) if v is not None]
            if points:
                out.append({"metric": dict(labels), "values": points})
        return {"resultType": "matrix", "result": out}

    def label_names(self, matches: list[str]) -> list[str]:
        metrics = self._metrics_for_matches(matches)
        names = {"__name__"}
        for m in metrics:
            names.update(m.label_names)
        return sorted(names)

    def label_values(self, name: str, matches: list[str], start: Optional[float], end: Optional[float]) -> list[str]:
        if name == "__name__":
            return sorted(m.name for m in self._metrics_for_matches(matches))
        values = set()
        for labels in self._series_labels(matches, start, end):
            v = dict(labels).get(name)
            if v:
                values.add(v)
        return sorted(values)

    def series(self, matches: list[str], start: Optional[float], end: Optional[float]) -> list[dict]:
        if not matches:
            raise PromQLError("informe ao menos um match[]")
        return [dict(labels) for labels in self._series_labels(matches, start, end)]

    @staticmethod
    def metadata(metric: Optional[str] = None) -> dict:
        return {
            m.name: [{"type": m.prom_type, "help": m.help, "unit": m.unit}]
            for m in CATALOG.values()
            if metric is None or m.name == metric
        }

    # ----- metadados -----

    def _metrics_for_matches(self, matches: list[str]) -> list[MetricDef]:
        if not matches:
            return list(CATALOG.values())
        found: dict[str, MetricDef] = {}
        for expr in matches:
            for m in self._resolve(parse_selector(expr)):
                found[m.name] = m
        return list(found.values())

    def _series_labels(self, matches: list[str], start: Optional[float], end: Optional[float]) -> list[Labels]:
        selectors = [parse_selector(e) for e in matches] if matches else [Selector(None, [Matcher.build("__name__", "=~", ".+")])]
        where_ts = []
        if start is not None:
            where_ts.append((">=", _bucket_str(start, "day")))
        if end is not None:
            where_ts.append(("<=", _bucket_str(end, "day")))
        seen: dict[Labels, None] = {}
        with closing(self._connect()) as conn:
            for sel in selectors:
                for m in self._resolve(sel):
                    for labels, _, _ in self._rows(conn, m, sel.matchers, "day", where_ts, by_ts=False):
                        seen[labels] = None
        return list(seen)

    # ----- avaliação -----

    def _eval(self, node: Any, ctx: _Ctx) -> Union[Scalar, Vector, StringLit]:
        n = len(ctx.steps)
        if isinstance(node, NumberLit):
            return Scalar([node.value] * n)
        if isinstance(node, StringLit):
            return node
        if isinstance(node, Selector):
            if node.range is not None:
                raise PromQLError("vetor com janela [..] só pode ser usado dentro de rate() ou increase()")
            return self._select_raw(node, ctx)
        if isinstance(node, Unary):
            value = self._eval(node.expr, ctx)
            if node.op == "+":
                return value
            return self._map(value, lambda x: -x)
        if isinstance(node, Binary):
            return self._binary(node, ctx)
        if isinstance(node, Call):
            return self._call(node, ctx)
        if isinstance(node, Aggregate):
            return self._aggregate(node, ctx)
        raise PromQLError(f"expressão não suportada: {node!r}")

    def _vector(self, value: Any, where: str) -> Vector:
        if not isinstance(value, Vector):
            raise PromQLError(f"{where} espera um vetor de séries")
        return value

    def _scalar(self, value: Any, where: str) -> Scalar:
        if not isinstance(value, Scalar):
            raise PromQLError(f"{where} espera um número")
        return value

    @staticmethod
    def _map(value: Union[Scalar, Vector], fn: Callable[[float], float]) -> Union[Scalar, Vector]:
        if isinstance(value, Scalar):
            return Scalar([fn(v) for v in value.values])
        if isinstance(value, Vector):
            return Vector({
                _drop_name(k): [None if v is None else fn(v) for v in vals]
                for k, vals in value.series.items()
            })
        raise PromQLError("operação inválida sobre string")

    def _binary(self, node: Binary, ctx: _Ctx) -> Union[Scalar, Vector]:
        left = self._eval(node.left, ctx)
        right = self._eval(node.right, ctx)
        op = node.op

        if op in ("and", "or", "unless"):
            lv, rv = self._vector(left, op), self._vector(right, op)
            return self._set_op(op, lv, rv, len(ctx.steps))

        if isinstance(left, StringLit) or isinstance(right, StringLit):
            raise PromQLError("operação inválida com string")

        is_cmp = op in _CMP
        fn = _CMP[op] if is_cmp else _ARITH[op]

        if isinstance(left, Scalar) and isinstance(right, Scalar):
            if is_cmp and not node.bool_mod:
                raise PromQLError("comparação entre números precisa do modificador bool")
            if is_cmp:
                return Scalar([1.0 if fn(a, b) else 0.0 for a, b in zip(left.values, right.values)])
            return Scalar([_safe(fn, a, b) for a, b in zip(left.values, right.values)])

        def combine(a: Optional[float], b: Optional[float], keep: Optional[float]) -> Optional[float]:
            if a is None or b is None:
                return None
            if is_cmp:
                ok = fn(a, b)
                if node.bool_mod:
                    return 1.0 if ok else 0.0
                return keep if ok else None
            return _safe(fn, a, b)

        # mantém o nome da métrica só no filtro por comparação (como o Prometheus)
        def out_labels(labels: Labels) -> Labels:
            return labels if (is_cmp and not node.bool_mod) else _drop_name(labels)

        if isinstance(left, Vector) and isinstance(right, Scalar):
            return Vector({
                out_labels(k): [combine(a, b, a) for a, b in zip(vals, right.values)]
                for k, vals in left.series.items()
            })
        if isinstance(left, Scalar) and isinstance(right, Vector):
            return Vector({
                out_labels(k): [combine(a, b, b) for a, b in zip(left.values, vals)]
                for k, vals in right.series.items()
            })

        # vetor com vetor: casa séries com os mesmos rótulos (ignorando __name__)
        right_by_sig: dict[Labels, list[Optional[float]]] = {}
        for k, vals in right.series.items():
            sig = _drop_name(k)
            if sig in right_by_sig:
                raise PromQLError("o lado direito tem séries repetidas para os mesmos rótulos; agregue com sum by (...)")
            right_by_sig[sig] = vals
        out: dict[Labels, list[Optional[float]]] = {}
        for k, vals in left.series.items():
            sig = _drop_name(k)
            other = right_by_sig.get(sig)
            if other is None:
                continue
            key = out_labels(k)
            if key in out:
                raise PromQLError("o resultado teria séries repetidas; agregue com sum by (...)")
            out[key] = [combine(a, b, a) for a, b in zip(vals, other)]
        return Vector(out)

    @staticmethod
    def _set_op(op: str, left: Vector, right: Vector, n: int) -> Vector:
        right_present = [
            {_drop_name(k) for k, vals in right.series.items() if vals[i] is not None}
            for i in range(n)
        ]
        out: dict[Labels, list[Optional[float]]] = {}
        if op == "and":
            for k, vals in left.series.items():
                sig = _drop_name(k)
                out[k] = [v if sig in right_present[i] else None for i, v in enumerate(vals)]
        elif op == "unless":
            for k, vals in left.series.items():
                sig = _drop_name(k)
                out[k] = [v if sig not in right_present[i] else None for i, v in enumerate(vals)]
        else:  # or
            left_present = [
                {_drop_name(k) for k, vals in left.series.items() if vals[i] is not None}
                for i in range(n)
            ]
            out = dict(left.series)
            for k, vals in right.series.items():
                sig = _drop_name(k)
                merged = [v if sig not in left_present[i] else None for i, v in enumerate(vals)]
                if k in out:
                    out[k] = [a if a is not None else b for a, b in zip(out[k], merged)]
                else:
                    out[k] = merged
        return Vector(out)

    def _call(self, node: Call, ctx: _Ctx) -> Union[Scalar, Vector]:
        f, args = node.func, node.args
        n = len(ctx.steps)

        def arity(*allowed: int) -> None:
            if len(args) not in allowed:
                raise PromQLError(f"{f}() recebeu {len(args)} argumento(s)")

        if f in ("rate", "increase"):
            arity(1)
            sel = args[0]
            if not isinstance(sel, Selector) or sel.range is None:
                raise PromQLError(f"{f}() precisa de um seletor com janela, ex.: {f}(metrica[5m])")
            raw = self._window_sum(sel, ctx)
            out: dict[Labels, list[Optional[float]]] = {}
            for k, vals in raw.items():
                key = _drop_name(k)
                if key in out:
                    raise PromQLError(f"{f}() sobre métricas diferentes com os mesmos rótulos")
                out[key] = [v / sel.range if f == "rate" else v for v in vals]
            return Vector(out)

        if f == "time":
            arity(0)
            return Scalar(list(ctx.steps))

        if f == "vector":
            arity(1)
            return Vector({(): list(self._scalar(self._eval(args[0], ctx), "vector()").values)})

        if f == "scalar":
            arity(1)
            v = self._vector(self._eval(args[0], ctx), "scalar()")
            values = []
            for i in range(n):
                present = [vals[i] for vals in v.series.values() if vals[i] is not None]
                values.append(present[0] if len(present) == 1 else math.nan)
            return Scalar(values)

        if f in ("sort", "sort_desc"):
            arity(1)
            v = self._vector(self._eval(args[0], ctx), f + "()")
            if n == 1:
                items = [(k, vals) for k, vals in v.series.items() if vals[0] is not None]
                items.sort(key=lambda kv: kv[1][0], reverse=(f == "sort_desc"))
                return Vector(dict(items))
            return v

        if f in ("abs", "ceil", "floor"):
            arity(1)
            fn = {"abs": abs, "ceil": math.ceil, "floor": math.floor}[f]
            return self._map(self._vector(self._eval(args[0], ctx), f + "()"), lambda x: float(fn(x)) if math.isfinite(x) else x)

        if f == "round":
            arity(1, 2)
            v = self._vector(self._eval(args[0], ctx), "round()")
            to = self._scalar(self._eval(args[1], ctx), "round()").values[0] if len(args) == 2 else 1.0
            if to == 0:
                raise PromQLError("round(): to_nearest não pode ser 0")
            return self._map(v, lambda x: math.floor(x / to + 0.5) * to if math.isfinite(x) else x)

        if f in ("clamp_min", "clamp_max"):
            arity(2)
            v = self._vector(self._eval(args[0], ctx), f + "()")
            limit = self._scalar(self._eval(args[1], ctx), f + "()").values[0]
            fn = max if f == "clamp_min" else min
            return self._map(v, lambda x: fn(x, limit))

        raise PromQLError(f"função não suportada: {f}")

    def _aggregate(self, node: Aggregate, ctx: _Ctx) -> Vector:
        v = self._vector(self._eval(node.expr, ctx), node.op + "()")
        n = len(ctx.steps)
        grouping = set(node.grouping or [])

        def group_key(labels: Labels) -> Labels:
            if node.grouping is None:
                return ()
            if node.without:
                return tuple((k, val) for k, val in labels if k not in grouping and k != "__name__")
            return tuple((k, val) for k, val in labels if k in grouping)

        groups: dict[Labels, list[tuple[Labels, list[Optional[float]]]]] = {}
        for labels, vals in v.series.items():
            groups.setdefault(group_key(labels), []).append((labels, vals))

        if node.op in ("topk", "bottomk"):
            k_val = self._scalar(self._eval(node.param, ctx), node.op + "()").values[0]
            k = int(k_val)
            out: dict[Labels, list[Optional[float]]] = {}
            for members in groups.values():
                kept = {labels: [None] * n for labels, _ in members}
                for i in range(n):
                    present = [(labels, vals[i]) for labels, vals in members if vals[i] is not None]
                    present.sort(key=lambda lv: lv[1], reverse=(node.op == "topk"))
                    for labels, value in present[:max(k, 0)]:
                        kept[labels][i] = value
                out.update(kept)
            if n == 1:
                items = [(lab, vals) for lab, vals in out.items() if vals[0] is not None]
                items.sort(key=lambda kv: kv[1][0], reverse=(node.op == "topk"))
                out = dict(items)
            return Vector(out)

        reducers: dict[str, Callable[[list[float]], float]] = {
            "sum": math.fsum,
            "avg": lambda xs: math.fsum(xs) / len(xs),
            "min": min,
            "max": max,
            "count": lambda xs: float(len(xs)),
        }
        reduce = reducers[node.op]
        result: dict[Labels, list[Optional[float]]] = {}
        for key, members in groups.items():
            values: list[Optional[float]] = []
            for i in range(n):
                present = [vals[i] for _, vals in members if vals[i] is not None]
                values.append(reduce(present) if present else None)
            result[key] = values
        return Vector(result)

    # ----- leitura do SQLite -----

    def _resolve(self, sel: Selector) -> list[MetricDef]:
        if sel.name is not None:
            candidates = [CATALOG[sel.name]] if sel.name in CATALOG else []
        else:
            candidates = list(CATALOG.values())
        name_matchers = [m for m in sel.matchers if m.name == "__name__"]
        return [m for m in candidates if all(x.matches(m.name) for x in name_matchers)]

    def _rows(
        self,
        conn: sqlite3.Connection,
        m: MetricDef,
        matchers: list[Matcher],
        granularity: str,
        where_ts: Iterable[tuple[str, str]],
        by_ts: bool = True,
        agg: str = "SUM",
    ) -> Iterable[tuple[Labels, Optional[str], float]]:
        """Executa a consulta e devolve (rótulos completos, ts_event, valor) por variante.

        Nomes de colunas vêm só do catálogo; valores do usuário vão como parâmetros.
        """
        conds, params = ["granularity = ?"], [granularity]
        if m.where:
            conds.append(f"({m.where})")
        for op, value in where_ts:
            conds.append(f"ts_event {op} ?")
            params.append(value)
        for mt in matchers:
            if mt.op == "=" and mt.name in m.labels:
                conds.append(f"{mt.name} = ?")
                params.append(mt.value)

        cols = list(m.labels) + (["ts_event"] if by_ts else [])
        if agg == "MAX_TS":
            selects = ["MAX(ts_event)"]
        else:
            selects = [f"SUM({v.value_sql})" for v in m.variants]
        sql = (
            f"SELECT {', '.join(cols + selects)} FROM {m.table} "
            f"WHERE {' AND '.join(conds)} GROUP BY {', '.join(cols)}"
        )
        try:
            rows = conn.execute(sql, params).fetchall()
        except sqlite3.OperationalError as e:
            if "no such table" in str(e):
                return  # tabela ainda não criada (app recém-atualizado)
            raise

        label_matchers = [mt for mt in matchers if mt.name != "__name__"]
        nlab = len(m.labels)
        for row in rows:
            base = dict(zip(m.labels, row[:nlab]))
            ts_event = row[nlab] if by_ts else None
            vals = row[nlab + (1 if by_ts else 0):]
            variants = [(Variant("", ()), vals[0])] if agg == "MAX_TS" else list(zip(m.variants, vals))
            for variant, value in variants:
                full = {"__name__": m.name, **{k: str(v) for k, v in base.items()}, **dict(variant.fixed)}
                if all(mt.matches(full.get(mt.name, "")) for mt in label_matchers):
                    yield _labels(full), ts_event, value if agg == "MAX_TS" else float(value or 0)

    def _window_sum(self, sel: Selector, ctx: _Ctx) -> dict[Labels, list[Optional[float]]]:
        """Soma dos incrementos com fim de bucket em (t - janela, t], para cada step."""
        window = sel.range
        if ctx.is_range:
            limit = min(ctx.step, window / _RANGE_BUCKETS_PER_WINDOW)
        else:
            limit = window / _INSTANT_BUCKETS_PER_WINDOW
        g = self._coarsen(_pick_granularity(limit, divides=window), ctx.steps[0] - window)
        size = _SIZE[g]
        # Só acontece em período mais antigo que a retenção da granularidade ideal
        # (ex.: rate(x[5m]) de 40 dias atrás, que só tem buckets de hora):
        # cada bucket entra proporcional ao quanto dele cai dentro da janela.
        proportional = window % size != 0
        ts_from = _bucket_str(ctx.steps[0] - window, g)
        ts_to = _bucket_str(ctx.steps[-1], g)

        points: dict[Labels, list[tuple[float, float]]] = {}
        for m in self._resolve(sel):
            if m.kind != "counter":
                raise PromQLError(f"rate()/increase() só vale para contadores; {m.name} é gauge")
            for labels, ts_event, value in self._rows(ctx.conn, m, sel.matchers, g, [(">=", ts_from), ("<=", ts_to)]):
                points.setdefault(labels, []).append((_bucket_start(ts_event, g) + size, value))

        out: dict[Labels, list[Optional[float]]] = {}
        if proportional:
            for labels, pts in points.items():
                pts.sort()
                ends = [end for end, _ in pts]
                values = []
                for t in ctx.steps:
                    acc = 0.0
                    # buckets [end - size, end) que se sobrepõem a (t - janela, t]
                    for i in range(bisect.bisect_right(ends, t - window), bisect.bisect_left(ends, t + size)):
                        end, value = pts[i]
                        overlap = min(end, t) - max(end - size, t - window)
                        if overlap > 0:
                            acc += value * overlap / size
                    values.append(max(round(acc, 9), 0.0))
                out[labels] = values
            return out

        for labels, pts in points.items():
            pts.sort()
            values: list[Optional[float]] = []
            lo = hi = 0
            acc = 0.0
            for t in ctx.steps:
                while hi < len(pts) and pts[hi][0] <= t:
                    acc += pts[hi][1]
                    hi += 1
                while lo < hi and pts[lo][0] <= t - window:
                    acc -= pts[lo][1]
                    lo += 1
                values.append(max(round(acc, 9), 0.0))
            out[labels] = values
        return out

    def _select_raw(self, sel: Selector, ctx: _Ctx) -> Vector:
        out: dict[Labels, list[Optional[float]]] = {}
        for m in self._resolve(sel):
            series = self._raw_counter(m, sel, ctx) if m.kind == "counter" else self._raw_last_seen(m, sel, ctx)
            out.update(series)
        return Vector(out)

    def _raw_counter(self, m: MetricDef, sel: Selector, ctx: _Ctx) -> dict[Labels, list[Optional[float]]]:
        """Total acumulado: tudo antes do 1º bucket + incrementos com fim <= t."""
        g = _pick_granularity(ctx.step) if ctx.is_range else "second"
        g = self._coarsen(g, ctx.steps[0])
        size = _SIZE[g]
        a0 = _align(ctx.steps[0], g)

        # base exata usando a granularidade mais grossa possível em cada trecho
        base: dict[Labels, float] = {}
        day_a, hour_a = _bucket_str(a0, "day"), _bucket_str(a0, "hour")
        minute_a, second_a = _bucket_str(a0, "minute"), _bucket_str(a0, "second")
        pieces = (
            ("day", [("<", day_a)]),
            ("hour", [(">=", day_a + " 00"), ("<", hour_a)]),
            ("minute", [(">=", hour_a + ":00"), ("<", minute_a)]),
            ("second", [(">=", minute_a + ":00"), ("<", second_a)]),
        )
        for gran, where in pieces:
            for labels, _, value in self._rows(ctx.conn, m, sel.matchers, gran, where, by_ts=False):
                base[labels] = base.get(labels, 0.0) + value

        incs: dict[Labels, list[tuple[float, float]]] = {}
        where = [(">=", _bucket_str(a0, g)), ("<=", _bucket_str(ctx.steps[-1], g))]
        for labels, ts_event, value in self._rows(ctx.conn, m, sel.matchers, g, where):
            incs.setdefault(labels, []).append((_bucket_start(ts_event, g) + size, value))

        out: dict[Labels, list[Optional[float]]] = {}
        for labels in set(base) | set(incs):
            pts = sorted(incs.get(labels, []))
            acc = base.get(labels)
            idx = 0
            values: list[Optional[float]] = []
            for t in ctx.steps:
                while idx < len(pts) and pts[idx][0] <= t:
                    acc = (acc or 0.0) + pts[idx][1]
                    idx += 1
                values.append(acc)
            out[labels] = values
        return out

    def _raw_last_seen(self, m: MetricDef, sel: Selector, ctx: _Ctx) -> dict[Labels, list[Optional[float]]]:
        """Gauge com o epoch do último bucket com dados, até cada step."""
        # resolução de até 1/10 do step, para "tempo sem span" não zerar a cada bucket
        g = _pick_granularity(ctx.step / 10) if ctx.is_range else "second"
        g = self._coarsen(g, ctx.steps[0])
        size = _SIZE[g]
        a0 = _align(ctx.steps[0], g)
        day_a = _bucket_str(a0, "day")

        # Último bucket com dados antes de a0, do dia até o segundo. Vale o bucket
        # que começa mais tarde; no empate, o mais fino (mais preciso). Se os segundos
        # daquele momento já saíram pela retenção, fica o fim do minuto (ou da hora).
        prev_days = {
            labels: ts for labels, _, ts in
            self._rows(ctx.conn, m, sel.matchers, "day", [("<", day_a)], by_ts=False, agg="MAX_TS")
        }
        scan_from = min(prev_days.values()) if prev_days else day_a
        best: dict[Labels, tuple[float, int]] = {
            labels: (_bucket_start(ts, "day"), _SIZE["day"]) for labels, ts in prev_days.items() if ts
        }
        for gran, suffix in (("hour", " 00"), ("minute", " 00:00"), ("second", " 00:00:00")):
            where = [(">=", scan_from + suffix), ("<", _bucket_str(a0, gran))]
            for labels, _, ts in self._rows(ctx.conn, m, sel.matchers, gran, where, by_ts=False, agg="MAX_TS"):
                if not ts:
                    continue
                start = _bucket_start(ts, gran)
                if labels not in best or start >= best[labels][0]:
                    best[labels] = (start, _SIZE[gran])
        last: dict[Labels, float] = {labels: start + bsize for labels, (start, bsize) in best.items()}

        buckets: dict[Labels, list[float]] = {}
        where = [(">=", _bucket_str(a0, g)), ("<=", _bucket_str(ctx.steps[-1], g))]
        for labels, ts_event, _ in self._rows(ctx.conn, m, sel.matchers, g, where):
            buckets.setdefault(labels, []).append(_bucket_start(ts_event, g))

        out: dict[Labels, list[Optional[float]]] = {}
        for labels in set(last) | set(buckets):
            starts = sorted(buckets.get(labels, []))
            last_start: Optional[float] = None
            idx = 0
            values: list[Optional[float]] = []
            for t in ctx.steps:
                while idx < len(starts) and starts[idx] <= t:
                    last_start = starts[idx]
                    idx += 1
                if last_start is not None:
                    # o bucket pode ainda estar em andamento: não passa do instante t
                    values.append(min(last_start + size, t))
                else:
                    values.append(last.get(labels))
            out[labels] = values
        return out
