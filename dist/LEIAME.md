# Deploy: kafka-topics-monitor

## 1. Aplicação

Copie o conteúdo de `app/` por cima da pasta `app/` do servidor e reinicie o serviço.
Não há dependências novas.

| Arquivo | O que mudou |
|---|---|
| `retention.py` | **novo**: limpeza periódica do SQLite por granularidade (ver seção 4) |
| `promql.py` | **novo**: mini-PromQL sobre o SQLite, para o Grafana consultar as métricas `nifi_*` |
| `main.py` | inicia a limpeza junto com o app; rota `/sqlite/retention`; consultas antigas usam a granularidade que ainda existe; API Prometheus: `/api/v1/label/{nome}/values`, `/api/v1/series`, `/api/v1/query_exemplars`; `query`, `query_range`, `labels` e `metadata` passam pelo mini-PromQL (as consultas antigas de `kafka_topic_messages_received_total` seguem no código antigo); `eval` seguro; `rate()` corrigido; `LOG_LEVEL` do config |
| `metrics.py` | métricas OTLP/NiFi, descarte de payload inválido, acumuladores de spans e descartes para o SQLite |
| `monitor.py` | grava spans e descartes no flush; `register_count` no timeseries |
| `sqlite_metrics.py` | `purge_older_than()` (limpeza em lotes); tabelas `span_metrics` e `payload_discards` (criadas sozinhas ao subir) e índices novos |
| `health.py` | remove `MetricsRegistry` duplicado; `readiness_max_seconds_without_message` passa a funcionar |
| `timeseries.py` | limpeza por idade (sem vazamento de memória) |
| `config.py` | `sqlite_db_path` com padrão `data/metrics.db`; variáveis `SQLITE_RETENTION_*` |

Não incluídos (ficam como estão): `topic_alerts.py`, `__init__.py`.
`prom_api.py` não é mais importado e pode ser apagado do servidor.

O banco existente não é alterado; só ganha tabelas e índices novos.
As métricas `nifi_*` aparecem no Grafana a partir do momento do deploy (não há histórico anterior).

## 2. Grafana

1. *Dashboards → New → Import* → envie `grafana/nifi-dashboard.json`.
2. No campo **Monitor Kafka (Prometheus)**, escolha o datasource que já aponta para este app.

## 3. Conferência

```bash
curl -s 'http://HOST:PORTA/api/v1/query?query=1%2B1'
curl -s 'http://HOST:PORTA/api/v1/label/processor/values?match[]=nifi_spans_total'
curl -s 'http://HOST:PORTA/api/v1/query' --data-urlencode 'query=sum by (processor) (rate(nifi_processor_bytes_total[5m]))'
```

Para ver as mensagens descartadas da fila no log: `LOG_LEVEL=DEBUG` no `.env`.

## 4. Retenção do SQLite

Ao subir (após 30 s) e depois a cada hora, o app apaga os buckets antigos das tabelas
`topic_metrics`, `span_metrics` e `payload_discards`. Os prazos, em dias, vêm do `.env`:

| Variável | Padrão | Significado |
|---|---|---|
| `SQLITE_RETENTION_ENABLED` | `true` | `false` desliga a limpeza |
| `SQLITE_RETENTION_SECOND_DAYS` | `2` | buckets de segundo |
| `SQLITE_RETENTION_MINUTE_DAYS` | `30` | buckets de minuto |
| `SQLITE_RETENTION_HOUR_DAYS` | `365` | buckets de hora |
| `SQLITE_RETENTION_DAY_DAYS` | `0` | buckets de dia (`0` = para sempre) |
| `SQLITE_RETENTION_INTERVAL_MINUTES` | `60` | intervalo entre limpezas (mínimo 1) |

Regra: uma granularidade mais fina não pode durar mais que uma mais grossa; se durar, o app não sobe e
o log diz qual valor está errado. Mantenha os buckets de dia por mais tempo (ou para sempre): as listas
das variáveis do Grafana (`label_values`) são montadas a partir deles.

**Atenção no primeiro deploy:** a primeira limpeza apaga de uma vez todo o histórico além dos prazos
(por exemplo, todos os segundos com mais de 2 dias). Se quiser guardar uma cópia antes:
`sqlite3 data/metrics.db ".backup data/metrics-antes-retencao.db"`.

O Grafana continua funcionando para períodos antigos: quando a granularidade ideal já foi apagada,
a consulta usa a próxima mais grossa (ex.: um painel de 40 dias passa a usar buckets de hora).
O efeito é perder resolução no período antigo, não perder dados.

O arquivo do banco **não diminui** com a limpeza: o SQLite reaproveita o espaço nas próximas gravações.
Para devolver o espaço ao disco depois da primeira limpeza, com o serviço parado:
`sqlite3 data/metrics.db "VACUUM"`.

Acompanhamento: `curl -s http://HOST:PORTA/sqlite/retention` mostra os prazos, o horário da última
limpeza e quantas linhas foram apagadas por tabela. O log também registra cada rodada
(`Retenção do SQLite: N linhas apagadas`).

## PromQL suportado

Seletores com `= != =~ !~`; `rate`, `increase`; `sum avg min max count topk bottomk` com `by`/`without`;
`+ - * / % ^`; comparações (com ou sem `bool`); `and or unless`; `time() vector() scalar() sort() sort_desc()
abs() ceil() floor() round() clamp_min() clamp_max()`.

Não suportado (devolve erro 400 com a explicação): subquery `[5m:1m]`, `offset`, `on()`/`ignoring()`/`group_left`,
`*_over_time`, `histogram_quantile`.
