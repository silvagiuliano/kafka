# Grafana: como criar as variáveis Fluxo e Processador

Atualizado em 30/11/2026

## Antes de começar

O dashboard tem duas variáveis: **Fluxo** (`$flow`) e **Processador** (`$processor`). Os painéis filtram por elas, então crie as duas antes dos painéis e na ordem em que aparecem aqui. A Processador depende da Fluxo.

As listas de valores vêm da API do app. Antes de abrir o Grafana, confira se ela responde:

```bash
curl -s 'http://HOST:PORTA/api/v1/label/flow/values?match[]=nifi_spans_total'
```

| Resposta | O que significa |
| --- | --- |
| `{"status":"success","data":["log_pix", ...]}` | Tudo certo, pode seguir |
| `data: []` | Ainda não chegou nenhum span. Espere entrar tráfego |
| HTTP 404 | O `main.py` com a rota `/api/v1/label/.../values` não está no ar. Confira também se a URL diz `label`, e não `lable` |

Também é preciso ter um datasource do tipo **Prometheus** apontando para `http://HOST:PORTA` do app.

**Onde criar:** abra o dashboard e vá em **Edit → Settings** (engrenagem) **→ Variables → Add variable**.

## Variável 1: Fluxo

Em **Add variable**, preencha:

| Campo | Valor |
| --- | --- |
| Variable type | `Query` |
| Name | `flow` |
| Label | `Fluxo` |
| Data source | o datasource Prometheus que aponta para o app |
| Query type | `Label values` |
| Label | `flow` |
| Metric | `nifi_spans_total` |
| Refresh | `On time range change` |
| Sort | `Alphabetical (asc)` |
| Multi-value | ligado |
| Include All option | ligado |
| Custom all value | `.*` |

Para digitar a consulta em vez de usar os campos, mude **Query type** para `Classic query` e cole:

```
label_values(nifi_spans_total, flow)
```

Em **Preview of values** devem aparecer os fluxos, por exemplo `log_pix`. Clique em **Apply**.

O **Custom all value** `.*` é obrigatório. Sem ele, o Grafana manda a lista inteira de valores quando alguém escolhe *All*, e um fluxo novo que ainda não está na lista fica de fora.

## Variável 2: Processador

Clique em **New variable** e repita os passos da Fluxo, trocando estes campos:

| Campo | Valor |
| --- | --- |
| Name | `processor` |
| Label | `Processador` |
| Label (do Query type `Label values`) | `processor` |
| Metric | `nifi_spans_total` |
| Label filters | `flow` `=~` `$flow` |

Em `Classic query`:

```
label_values(nifi_spans_total{flow=~"$flow"}, processor)
```

O filtro `flow=~"$flow"` faz a lista mostrar só os processadores dos fluxos escolhidos. Use `=~`, e não `=`: com vários fluxos marcados ou com *All*, o Grafana monta uma expressão regular (`log_pix|outro` ou `.*`).

Clique em **Apply** e depois em **Save dashboard**. Confira se a Fluxo aparece antes da Processador na lista de variáveis. Se não aparecer, arraste para corrigir a ordem.

## Alternativa: variável Custom

Se a variável do tipo Query não carregar no seu ambiente, use o tipo **Custom**. Os valores são digitados à mão e o Grafana não consulta o app para montá-la. Os painéis continuam funcionando sem nenhuma mudança.

| Campo | Fluxo | Processador |
| --- | --- | --- |
| Variable type | `Custom` | `Custom` |
| Name | `flow` | `processor` |
| Label | `Fluxo` | `Processador` |
| Values separated by comma | `log_pix` | os nomes dos processadores, separados por vírgula (ex.: `ConsumeKafka_2_6`) |
| Multi-value | ligado | ligado |
| Include All option | ligado | ligado |
| Custom all value | `.*` | `.*` |

Para saber os nomes exatos dos processadores, rode:

```bash
curl -s 'http://HOST:PORTA/api/v1/label/processor/values?match[]=nifi_spans_total'
```

O custo dessa alternativa é que um fluxo ou processador novo só aparece na lista depois de ser digitado. Com *All* selecionado, ele aparece nos painéis mesmo assim, porque `.*` pega tudo.

## Como os painéis usam as variáveis

Cada consulta filtra pelos dois rótulos com `=~`:

```
sum(rate(nifi_record_count_total{flow=~"$flow", processor=~"$processor"}[5m]))
```

- Com *All*, as duas viram `.*` e o painel mostra tudo.
- Com vários valores marcados, viram `valor1|valor2`.
- O painel **Vazão de entrada** só filtra por `$flow`. O processador desse painel é fixo (`ConsumeKafka_2_6`).

## Problemas comuns

| Sintoma | Causa provável | O que fazer |
| --- | --- | --- |
| Preview of values vazio | Ainda não chegou nenhum span, ou os buckets de dia foram apagados pela retenção | Rode o `curl` de "Antes de começar". Mantenha `SQLITE_RETENTION_DAY_DAYS=0` |
| Erro em vermelho na variável | Datasource errado ou `main.py` antigo, sem a rota `/api/v1/label/.../values` | Confira a URL do datasource e refaça o deploy |
| Lista aparece, mas os painéis ficam em *No data* | Falta o Custom all value `.*`, ou o filtro usa `=` em vez de `=~` | Corrija os dois campos |
| Processador vazio depois de escolher um fluxo | A Processador foi criada antes da Fluxo, ou o filtro aponta para outro nome | Reordene as variáveis e confira se o filtro é `flow=~"$flow"` |
| Nada disso resolve | O problema está entre o Grafana e o app | Use a variável Custom ou importe `nifi-dashboard-sem-variaveis.json` |
