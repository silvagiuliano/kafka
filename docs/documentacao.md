# App de métricas NiFi/Kafka: documentação

Atualizado em 30/11/2026

## Visão geral

O `kafka-topics-monitor` lê tópicos do Kafka, transforma os spans OTLP publicados pelo NiFi em métricas e grava essas métricas no SQLite. O Grafana consulta o próprio app como se ele fosse um Prometheus, então não é preciso ter um Prometheus instalado.

O app faz três coisas:

- **Conta mensagens por tópico**: quantas chegaram e quando chegou a última.
- **Extrai métricas dos spans do NiFi**: FlowFiles, bytes, registros, datas inválidas, duração e status, separados por fluxo e processador.
- **Descarta o que não é OTLP**: payload vazio, JSON inválido, JSON sem `resourceSpans` ou sem spans aproveitáveis. Cada descarte é contado por motivo.

É uma aplicação FastAPI que roda numa porta só (8080 por padrão). Nessa porta ficam a API compatível com Prometheus, o `/metrics` no formato de exposição, as rotas de saúde e as rotas de diagnóstico.

## Arquitetura

```
NiFi ──► Kafka ──► monitor.py ──► metrics.py
(spans    (tópicos   (consumidor   (OTLP vira
 OTLP)    configurados) Kafka)      métricas)
                                       │ flush a cada 5 s
                                       ▼
Grafana ◄── main.py ◄── promql.py ◄── sqlite_metrics.py
(como       (API         (mini-        (4 granularidades)
 Prometheus) /api/v1/*)   PromQL)            ▲
                                             │ apaga buckets antigos
                                        retention.py
                                        (limpeza periódica)
```

O consumidor acumula as métricas em memória e, a cada flush, grava a janela no SQLite em quatro granularidades: segundo, minuto, hora e dia. O Grafana nunca lê a memória, só o SQLite, pela API PromQL.

| Módulo | Papel |
| --- | --- |
| `main.py` | Sobe o app, inicia o consumidor e a retenção, e expõe todas as rotas |
| `config.py` | Lê e valida as configurações do `.env` |
| `monitor.py` | Consumidor Kafka: poll, contagem por tópico e flush periódico |
| `metrics.py` | Interpreta o OTLP, descarta o que não é válido e acumula a janela de spans |
| `sqlite_metrics.py` | Cria as tabelas e grava `topic_metrics`, `span_metrics` e `payload_discards` |
| `promql.py` | Interpreta PromQL e traduz para consultas no SQLite |
| `retention.py` | Apaga os buckets que passaram do prazo de cada granularidade |
| `health.py` | Regras do `/health` e do `/ready` |
| `timeseries.py` | Série recente em memória, usada por `/timeseries` e `/dashboard` |

## Instalação e execução

O pacote de deploy fica em `dist/app/`. Copie o conteúdo por cima da pasta `app/` do servidor e reinicie o serviço. Não há dependências novas.

1. Os módulos importam `app.*`, então o código precisa estar dentro de um pacote `app/`. Os arquivos `topic_alerts.py` e `__init__.py` já existem no servidor e não fazem parte do pacote.
2. O arquivo `.env` é indicado pela variável de ambiente `APP_ENV_FILE`. As variáveis também podem vir direto do ambiente.
3. O app sobe com um servidor ASGI apontando para `app.main:app`, na porta de `APP_PORT`.
4. Ao subir, o consumidor Kafka começa a ler os tópicos. A primeira rodada de limpeza do SQLite acontece 30 s depois.
5. As tabelas e índices novos (`span_metrics`, `payload_discards`) são criados automaticamente. O banco que já existe não é alterado.
6. O `prom_api.py` não é mais importado e pode ser apagado do servidor.

Para conferir se subiu:

```bash
curl -s http://HOST:PORTA/health
curl -s 'http://HOST:PORTA/api/v1/query?query=1%2B1'
curl -s 'http://HOST:PORTA/api/v1/label/processor/values?match[]=nifi_spans_total'
```

As métricas `nifi_*` só começam a ser contadas a partir do deploy. Não existe histórico anterior.

**No primeiro deploy**, a primeira limpeza apaga de uma vez todo o histórico que passou dos prazos. Para guardar uma cópia antes: `sqlite3 data/metrics.db ".backup data/metrics-antes-retencao.db"`.

## Configuração

As configurações vêm do `.env` ou do ambiente, e o nome da variável não diferencia maiúsculas de minúsculas. Um valor inválido impede o app de subir, e o log diz qual campo está errado.

| Variável | Padrão | Para que serve |
| --- | --- | --- |
| `APP_NAME` | `kafka-topics-monitor-sgn` | Nome exibido na API e nos alertas |
| `APP_HOST` / `APP_PORT` | `0.0.0.0` / `8080` | Endereço em que o app escuta |
| `LOG_LEVEL` | `INFO` | Com `DEBUG`, o log mostra cada mensagem descartada |
| `KAFKA_ENABLED` | `true` | Liga ou desliga o consumidor |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Brokers. Não pode ficar vazio |
| `KAFKA_TOPICS` | `topico.a,topico.b` | Tópicos lidos, separados por vírgula |
| `KAFKA_GROUP_ID` | `monitor-topicos-prometheus` | Grupo de consumidores |
| `KAFKA_CLIENT_ID` | `kafka-topics-monitor-py` | Identificação do cliente |
| `KAFKA_AUTO_OFFSET_RESET` | `latest` | `latest`, `earliest` ou `error` |
| `KAFKA_ENABLE_AUTO_COMMIT` | `true` | Commit automático de offset |
| `KAFKA_FLUSH_INTERVAL_SECONDS` | `5` | De quanto em quanto tempo a janela é gravada no SQLite (mínimo 1) |
| `KAFKA_POLL_TIMEOUT_SECONDS` | `1.0` | Espera de cada poll |
| `KAFKA_THREAD_SLEEP_ON_ERROR_SECONDS` | `2.0` | Pausa antes de tentar de novo depois de um erro |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` ou `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `GSSAPI` | Mecanismo SASL (Kerberos) |
| `KAFKA_SASL_KERBEROS_SERVICE_NAME` | `kafka` | Nome do serviço Kerberos |
| `KAFKA_SASL_KERBEROS_PRINCIPAL` | vazio | Principal Kerberos |
| `KAFKA_SASL_KERBEROS_KEYTAB` | vazio | Caminho do keytab |
| `KAFKA_SASL_KERBEROS_KINIT_CMD` | vazio | Comando kinit customizado |
| `KAFKA_SASL_KERBEROS_MIN_TIME_BEFORE_RELOGIN_MS` | `60000` | Intervalo mínimo entre relogins |
| `KAFKA_SSL_CA_LOCATION` | vazio | CA para TLS |
| `READINESS_MAX_SECONDS_WITHOUT_POLL` | `30` | `/ready` falha se o consumidor ficar esse tempo sem fazer poll |
| `READINESS_MAX_SECONDS_WITHOUT_MESSAGE` | `-1` | `/ready` falha se ficar esse tempo sem mensagem (`-1` desliga) |
| `SQLITE_DB_PATH` | `data/metrics.db` | Arquivo do banco |
| `TOPIC_ALERTS_CONFIG_PATH` | vazio | Arquivo de regras de alerta por tópico |

### Retenção do SQLite

O app apaga os buckets antigos das tabelas `topic_metrics`, `span_metrics` e `payload_discards`. Os prazos são em dias.

| Variável | Padrão | O que guarda |
| --- | --- | --- |
| `SQLITE_RETENTION_ENABLED` | `true` | `false` desliga a limpeza |
| `SQLITE_RETENTION_SECOND_DAYS` | `2` | Buckets de segundo |
| `SQLITE_RETENTION_MINUTE_DAYS` | `30` | Buckets de minuto |
| `SQLITE_RETENTION_HOUR_DAYS` | `365` | Buckets de hora |
| `SQLITE_RETENTION_DAY_DAYS` | `0` | Buckets de dia (`0` guarda para sempre) |
| `SQLITE_RETENTION_INTERVAL_MINUTES` | `60` | Intervalo entre limpezas (mínimo 1) |

Uma granularidade mais fina não pode durar mais que uma mais grossa. Se isso acontecer, o app não sobe. Deixe os buckets de dia por mais tempo, ou para sempre, porque as listas de valores das variáveis do Grafana saem deles.

Limpar o banco não diminui o arquivo: o SQLite reaproveita o espaço nas próximas gravações. Para devolver o espaço ao disco, pare o serviço e rode `sqlite3 data/metrics.db "VACUUM"`.

## Métricas expostas

As métricas abaixo podem ser consultadas pela API PromQL, que lê do SQLite. Por isso elas sobrevivem a um reinício do app. A resolução depende do bucket usado na consulta (segundo, minuto, hora ou dia).

| Métrica | Tipo | Rótulos | O que mede |
| --- | --- | --- | --- |
| `kafka_topic_messages_received_total` | counter | `topic` | Mensagens recebidas no tópico |
| `nifi_spans_total` | counter | span + `span_status` (`ok`, `error`) | Spans recebidos. `ok` inclui os spans com status `unset` |
| `nifi_processor_flowfiles_total` | counter | span | FlowFiles processados (`nifi.processor.flowfiles`) |
| `nifi_processor_bytes_total` | counter | span | Bytes processados (`nifi.processor.bytes`) |
| `nifi_record_count_total` | counter | span | Registros processados (`nifi.record.count`) |
| `nifi_bad_date_count_total` | counter | span | Registros com data inválida (`nifi.bad_date.count`) |
| `nifi_span_duration_seconds_sum` | counter | span | Soma das durações dos spans (fim menos início) |
| `nifi_span_duration_seconds_count` | counter | span | Quantidade de spans com duração |
| `nifi_span_last_end_timestamp_seconds` | gauge | span | Horário aproximado do último span, com a precisão do bucket |
| `kafka_payload_discarded_total` | counter | `topic`, `reason` | Mensagens descartadas: `empty`, `invalid_json`, `not_otlp`, `no_spans` |
| `nifi_spans_invalid_total` | counter | `topic` | Spans malformados ignorados dentro de mensagens OTLP |

Os **rótulos de span** vêm dos atributos OTLP:

| Rótulo | Origem |
| --- | --- |
| `topic` | tópico Kafka de onde veio a mensagem |
| `service_name` | resource `service.name` |
| `service_namespace` | resource `service.namespace` |
| `environment` | resource `deployment.environment.name` |
| `flow` | span `nifi.flow.name` |
| `processor` | span `nifi.processor.name` |
| `nifi_status` | span `nifi.status` |
| `destination` | span `messaging.destination.name` |

Campos como `traceId`, `spanId`, `flowfile.uuid`, nome do arquivo e partição não viram rótulo, porque mudam a cada mensagem e criariam uma série nova por mensagem.

Duração média = `rate(nifi_span_duration_seconds_sum[5m]) / rate(nifi_span_duration_seconds_count[5m])`.

O `/metrics` também publica, só em memória, o estado do consumidor: `kafka_topic_last_message_unixtime`, `kafka_topic_seconds_since_last_message`, `kafka_topic_last_poll_records`, `kafka_monitor_last_successful_poll_unixtime`, `kafka_monitor_consumer_loop_running`, `kafka_monitor_assigned_partitions` e `nifi_span_last_duration_seconds`. Essas métricas só aparecem se um Prometheus de verdade fizer scrape do `/metrics`. A API PromQL do app não as conhece.

## API compatível com Prometheus

O Grafana usa o app como um datasource do tipo **Prometheus**, apontando para `http://HOST:PORTA`. As rotas aceitam GET e POST.

| Rota | Uso |
| --- | --- |
| `/api/v1/query` | Consulta instantânea (Stat, Table) |
| `/api/v1/query_range` | Consulta por período (Time series) |
| `/api/v1/labels` | Nomes de rótulos |
| `/api/v1/label/{nome}/values` | Valores de um rótulo, usado pelas variáveis do Grafana |
| `/api/v1/series` | Séries que batem com `match[]` |
| `/api/v1/metadata` | Tipo e descrição das métricas |
| `/api/v1/query_exemplars` | Sempre vazio. Existe só para o Grafana não mostrar erro |
| `/api/v1/status/buildinfo` | Versão informada ao Grafana |

### PromQL suportado

- Seletores com `=`, `!=`, `=~` e `!~`
- `rate()` e `increase()`, só em contadores
- `sum`, `avg`, `min`, `max`, `count`, `topk` e `bottomk`, com `by` ou `without`
- `+ - * / % ^`, comparações (com ou sem `bool`) e `and`, `or`, `unless`
- `time()`, `vector()`, `scalar()`, `sort()`, `sort_desc()`, `abs()`, `ceil()`, `floor()`, `round()`, `clamp_min()` e `clamp_max()`

Não são suportados: subquery (`[5m:1m]`), `offset`, `on()`, `ignoring()`, `group_left`, `*_over_time` e `histogram_quantile`. Uma consulta com qualquer um deles volta com erro 400 e uma mensagem explicando o motivo.

### Como os números são calculados

- O SQLite guarda quanto cada contador aumentou em cada bucket. `rate()` e `increase()` somam os buckets cujo fim cai dentro da janela.
- Um contador consultado sem função devolve o total acumulado desde o início do banco, como no Prometheus.
- O bucket que ainda está sendo preenchido fica de fora, então o valor chega com até um bucket de atraso.
- O bucket é escolhido pelo step e pela janela. Se a granularidade ideal já foi apagada pela retenção, a consulta usa a próxima mais grossa: perde resolução, mas não perde dados.
- Cada série tem no máximo 11.000 pontos, o mesmo limite do Prometheus.

## Dashboard do Grafana

Há duas versões do dashboard em `dist/grafana/`. As duas têm os mesmos 13 painéis e usam o app como datasource Prometheus.

| Arquivo | Título | Quando usar |
| --- | --- | --- |
| `nifi-dashboard.json` | NiFi log_pix: spans OTLP | Com as variáveis **Fluxo** (`$flow`) e **Processador** (`$processor`) para filtrar |
| `nifi-dashboard-sem-variaveis.json` | NiFi log_pix: spans OTLP (sem variáveis) | Quando as variáveis não carregam no ambiente. Cada painel mostra todos os fluxos e processadores |

Para importar: **Dashboards → New → Import**, envie o arquivo e escolha o datasource que aponta para o app. Como os títulos são diferentes, as duas versões podem ficar instaladas ao mesmo tempo.

**Painéis**: 5 indicadores (Registros/s, Vazão de entrada do `ConsumeKafka_2_6`, % de spans com erro, Tempo sem span, Lixo descartado em 1h) e 8 gráficos e tabelas (bytes e FlowFiles por processador, registros por fluxo, duração média, spans por status, qualidade, mensagens por tópico e um resumo por processador).

**Variáveis**: as duas são do tipo Query, com Label values sobre `nifi_spans_total` (rótulos `flow` e `processor`), Multi-value e Include All ligados e valor de All `.*`. Uma alternativa que não depende da API do app é a variável do tipo **Custom**, com os valores digitados à mão. O passo a passo está em [grafana-variaveis.md](grafana-variaveis.md).

Na versão sem variáveis, para um painel mostrar só um fluxo, coloque o filtro direto na consulta, por exemplo `nifi_record_count_total{flow="log_pix"}`.

## Solução de problemas

| Sintoma | Provável causa | O que fazer |
| --- | --- | --- |
| App não sobe e o log cita retenção | Uma granularidade mais fina dura mais que uma mais grossa | Ajuste as variáveis `SQLITE_RETENTION_*` |
| App não sobe com erro de validação | `KAFKA_SECURITY_PROTOCOL`, `KAFKA_AUTO_OFFSET_RESET` ou `KAFKA_BOOTSTRAP_SERVERS` inválido | Corrija o `.env` indicado por `APP_ENV_FILE` |
| `/ready` responde 503 | Consumidor sem poll há mais de `READINESS_MAX_SECONDS_WITHOUT_POLL` | Verifique a conexão com o Kafka e o Kerberos no log |
| Variável do Grafana com lista vazia | Ainda não chegou nenhum span, ou os buckets de dia foram apagados | Rode `curl -s 'http://HOST:PORTA/api/v1/label/flow/values?match[]=nifi_spans_total'`. Se vier `data: []`, espere chegar tráfego |
| `label/.../values` responde 404 | O `main.py` novo não está no ar | Refaça o deploy e reinicie |
| Painel com erro 400 | A consulta usa PromQL não suportado | Reescreva sem `offset`, subquery, `*_over_time` ou `histogram_quantile` |
| `kafka_payload_discarded_total` crescendo | Chegam mensagens que não são OTLP | Ligue `LOG_LEVEL=DEBUG` para ver o início de cada mensagem descartada |
| Arquivo do banco não diminui após a limpeza | O SQLite reaproveita o espaço, mas não o devolve ao disco | Com o serviço parado, rode `VACUUM` |

Rotas de diagnóstico:

- `/sqlite/retention`: prazos, horário da última limpeza e linhas apagadas por tabela
- `/sqlite/debug` e `/sqlite/debug-time`: últimas linhas de `topic_metrics`, com filtros `topic`, `granularity` e `limit`
- `/topics` e `/timeseries/{topic}`: tópicos monitorados e série em memória
- `/alert/reload`: recarrega as regras de alerta por tópico
- `/dashboard`: página HTML simples com as contagens
