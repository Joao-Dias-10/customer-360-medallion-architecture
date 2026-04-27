# Customer 360 — Production-Grade Data Engineering Project

> **Ambiente:** Databricks Community Edition · **Arquitetura:** Medallion (Bronze / Silver / Gold) · **Storage:** Delta Lake ACID · **Modelagem:** Star Schema

---

## Índice

1. [Visão Geral](#visão-geral)
2. [Arquitetura](#arquitetura)
3. [Estrutura do Projeto](#estrutura-do-projeto)
4. [Decisões Técnicas](#decisões-técnicas)
5. [Como Rodar](#como-rodar)
6. [Queries de Exemplo](#queries-de-exemplo)
7. [Observabilidade](#observabilidade)
8. [Diferenciais Técnicos](#diferenciais-técnicos)
9. [Por que é Nível Sênior](#por-que-é-nível-sênior)

---

## Visão Geral

Este projeto implementa um pipeline de dados completo para **Customer 360** e **Behavioral Analytics**, projetado para rodar exclusivamente no **Databricks Community Edition** (sem dependências de cloud: sem S3, sem ADLS, sem GCS).

### O que o pipeline entrega

| Camada | O que faz |
|---|---|
| **Bronze** | Landing zone com schema enforcement, idempotência via MERGE, quarentena, lineage |
| **Silver** | CDC completo (I/U/D), dedup determinístico, SCD Type 2, DQ com severidade, out-of-order handling |
| **Gold** | Star Schema com dims + facts + mart Customer 360 agregado |
| **Observability** | Logs persistidos como Delta, DQ metrics queryáveis via SQL |

### Domínios cobertos

- **Customers** — perfil + histórico SCD2
- **Orders** — transações de compra
- **Events** — comportamento digital (clickstream)
- **Marketing** — interações de campanha com atribuição de receita

---

## Arquitetura

```
┌─────────────────────────────────────────────────────────────────────┐
│                        FONTES (CSV simulado)                        │
│         customers · orders · events · marketing                     │
└────────────────────────────┬────────────────────────────────────────┘
                             │ CSV batch upload
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│  BRONZE  (Delta Lake)                                               │
│  • Schema enforcement (StructType explícito)                        │
│  • MERGE INTO ON (pk, record_hash) → idempotência total             │
│  • Quarantine pattern → registros inválidos NÃO são descartados     │
│  • Lineage: _source_file, _batch_id, _load_ts, _record_hash         │
└────────────────────────────┬────────────────────────────────────────┘
                             │ Incremental (checkpoint por timestamp)
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│  SILVER  (Delta Lake)                                               │
│  • CDC completo: processa op=I/U/D de cada domínio                  │
│  • Dedup determinístico: ROW_NUMBER() OVER PARTITION BY pk          │
│  • SCD Type 2: MERGE INTO com expiração de versão antiga            │
│  • Out-of-order events: quarentena se lag > 48h                     │
│  • Data Quality: regras com severidade ERROR (remove) / WARN (flag) │
│  • Particionamento: state (customers), order_date, event_date       │
└────────────────────────────┬────────────────────────────────────────┘
                             │ Transformação e modelagem dimensional
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│  GOLD  (Delta Lake · Star Schema)                                   │
│                                                                     │
│  DIMENSÕES                    FATOS                                 │
│  ┌─────────────────┐          ┌──────────────────┐                  │
│  │  dim_customer   │──────────│  fact_orders     │                  │
│  │  (SCD2 snap.)   │    ┌─────│  fact_events     │                  │
│  ├─────────────────┤    │     │  fact_marketing  │                  │
│  │  dim_date       │────┘     └──────────────────┘                  │
│  ├─────────────────┤                                                │
│  │  dim_channel    │          ┌──────────────────────────────────┐  │
│  └─────────────────┘          │  customer_360_view (mart)        │  │
│                               │  = dim_customer + agg de todos   │  │
│                               │    os fatos por customer_sk      │  │
│                               └──────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│  OBSERVABILITY  (Delta Lake)                                        │
│  • pipeline_logs    : todo evento de pipeline persistido            │
│  • data_quality_logs: métrica por regra, por run, queryável SQL     │
│  • quarantine       : dados inválidos com motivo de rejeição        │
└─────────────────────────────────────────────────────────────────────┘
```

### Fluxo de dados com CDC

```
Bronze (op=I/U/D)
       │
       ├─ op=I → INSERT novo registro Silver
       ├─ op=U → MERGE: expira versão antiga (SCD2), insere nova
       └─ op=D → MERGE: marca is_current=false, is_deleted=true
```

---

## Estrutura do Projeto

```
customer-360/
├── config/
│   └── settings.py              # Configuração centralizada (sem hardcode)
│
├── data/
│   └── generator/
│       └── generate_data.py     # Gerador sintético (duplicatas, CDC, OOO, nulls)
│
├── src/
│   ├── ingestion/
│   │   └── bronze_ingestion.py  # Landing zone com schema enforcement + quarantine
│   │
│   ├── transformations/
│   │   ├── silver/
│   │   │   ├── silver_customers.py  # CDC + SCD2 + dedup + DQ
│   │   │   ├── silver_orders.py     # CDC + dedup + DQ
│   │   │   ├── silver_events.py     # CDC + out-of-order + dedup + DQ
│   │   │   ├── silver_marketing.py  # CDC + dedup + DQ
│   │   │   └── data_quality.py      # Engine de DQ com ERROR/WARN
│   │   └── gold/
│   │       └── gold_star_schema.py  # Dims + Facts + Customer 360 mart
│   │
│   └── observability/
│       ├── pipeline_logger.py   # Logger estruturado → Delta
│       └── delta_maintenance.py # OPTIMIZE + VACUUM + Z-ORDER
│
├── notebooks/
│   └── 01_main_pipeline.py      # Notebook Databricks end-to-end
│
├── sql/
│   └── analytics/
│       └── queries.sql          # RFM, Funnel, YoY Revenue, etc.
│
├── tests/
│   └── test_pipeline.py         # Testes unitários (pytest)
│
└── README.md
```

### Por que esta estrutura (vs. a referência do prompt)?

| Decisão | Justificativa |
|---|---|
| `src/ingestion/` separado de `transformations/` | Anti-pattern proibido: misturar ingestion com lógica de negócio. Cada camada tem responsabilidade única. |
| `transformations/silver/` e `transformations/gold/` separados | Permite evoluir Silver sem quebrar Gold; decouplagem clara de contratos. |
| `observability/` como módulo próprio | Logs e manutenção não são "transformação". Separar permite desabilitar/testar independentemente. |
| `config/settings.py` único ponto de verdade | Elimina hardcode em qualquer outro arquivo. Permite override via env var para staging vs prod. |
| Sem `notebooks/` como orquestrador principal | O notebook `01_main_pipeline.py` é apenas um runner que chama módulos Python — não contém lógica. |

---

## Decisões Técnicas

### 1. Deduplicação: ROW_NUMBER vs dropDuplicates

| | ROW_NUMBER (adotado) | dropDuplicates |
|---|---|---|
| **Determinismo** | ✅ Sempre o mesmo resultado | ❌ Depende da ordem de particionamento Spark |
| **Critério** | Baseado em updated_at + op_rank | Baseado em hash (não garante "mais recente") |
| **Auditoria** | Rastreável qual linha foi mantida | Opaco |
| **Escala** | O(n log n) por partição | O(n) porém não-determinístico |

**Impacto em produção:** Com dropDuplicates, dois runs consecutivos com os mesmos dados podem produzir resultados diferentes — inaceitável para pipelines auditáveis.

---

### 2. SCD Type 2 via MERGE INTO

**Problema:** Precisamos rastrear mudanças de segmento, email, estado ao longo do tempo para análise histórica e auditoria.

**Solução:**
```sql
MERGE INTO silver.customers AS tgt
USING staging AS src ON tgt.customer_id = src.customer_id AND tgt.is_current = true

WHEN MATCHED AND tgt._row_hash != src._row_hash AND src.op != 'D'
THEN UPDATE SET tgt.is_current = false, tgt._valid_to = src._valid_from

WHEN MATCHED AND src.op = 'D'
THEN UPDATE SET tgt.is_current = false, tgt.is_deleted = true

WHEN NOT MATCHED AND src.op != 'D'
THEN INSERT *
```

**Trade-off:** Write amplification: cada UPDATE gera 2 operações (expire + insert). Aceitável pois customers mudam raramente (~1-5%/dia).

---

### 3. Incremental Processing via Checkpoint

**Problema:** Full scan de Bronze a cada run seria O(n) mesmo com 0 novos dados.

**Solução:** Checkpoint como mini-tabela Delta com `last_processed_ts`. Cada run de Silver lê apenas Bronze rows onde `_load_ts > last_processed_ts`.

**Alternativa descartada:** Structured Streaming — requer cluster sempre ativo (inviável no Community Edition).

**Impacto em escala:** Com 100M eventos/dia, incremental reduz leitura de 100M para ~1M rows por run horário.

---

### 4. Quarantine Pattern

**Problema:** Registros inválidos descartados silenciosamente → impossível debugar anomalias de métricas.

**Solução:**
```
Registro inválido → quarantine Delta table com:
  - _quarantine_reason: "null_primary_key" | "schema_violation" | "out_of_order_event"
  - _quarantine_ts
  - _source_layer: "bronze" | "silver_customers" | etc.
```

**Trade-off:** Storage adicional (~5-10% do volume principal). Negligível diante do custo de investigar perda silenciosa de dados.

---

### 5. Observabilidade como Dado

**Problema:** Logs em arquivo não são queryáveis. Impossível criar alertas SQL ou calcular SLAs históricos.

**Solução:** Cada log event é um row em `observability.pipeline_logs` (Delta). DQ metrics em `observability.data_quality_logs`.

**Benefício:** Queries como "quantos eventos de ERROR na última semana por pipeline?" rodam em segundos via Databricks SQL.

---

### 6. Surrogate Keys Determinísticas

```python
customer_sk = MD5(customer_id + "|" + valid_from)
```

**Por que MD5 e não UUID aleatório?**

| | MD5 determinístico (adotado) | UUID aleatório |
|---|---|---|
| **Idempotência** | ✅ Mesma entrada → mesma chave | ❌ Nova chave em cada run |
| **Reprocessamento** | ✅ Não quebra Foreign Keys | ❌ Facts perdem referência ao dim |
| **Colisão** | 1:2^128 (negligível) | N/A |

---

## Como Rodar

### Pré-requisitos

- Conta gratuita no [Databricks Community Edition](https://community.cloud.databricks.com/)
- Cluster com DBR 13.x+ (Python 3.10+, Spark 3.4+, Delta Lake 2.4+)

### Passo 1 — Upload do projeto

```bash
# Opção A: Databricks CLI
pip install databricks-cli
databricks configure --token
databricks fs cp --recursive ./customer-360 dbfs:/FileStore/customer_360

# Opção B: Interface web
# Databricks UI → Data → Add Data → DBFS → Upload folder
```

### Passo 2 — Importar o notebook

```
Databricks UI → Workspace → Import
→ Selecionar notebooks/01_main_pipeline.py
→ Format: Source (Python)
```

### Passo 3 — Executar célula a célula

O notebook está dividido em células independentes:

| Célula | O que faz | Tempo estimado |
|---|---|---|
| 1 | Setup e imports | 5s |
| 2 | Upload do código ao DBFS | 30s |
| 3 | Geração dos dados sintéticos | 10s |
| 4 | Upload para DBFS raw zone | 20s |
| 5 | Bronze ingestion (3 batches) | 2-3 min |
| 6 | Silver transformations | 3-5 min |
| 7 | Gold Star Schema | 2-4 min |
| 8 | Delta Maintenance | 2-3 min |
| 9-10 | Observabilidade e verificação | 1 min |

**Total:** ~15-20 minutos na primeira execução.

### Passo 4 — Reprocessamento (teste de idempotência)

Execute novamente as células 5-7. O resultado deve ser idêntico — nenhum dado duplicado, nenhum erro.

### Passo 5 — Testes unitários (opcional, local)

```bash
pip install pyspark==3.5.0 delta-spark==3.1.0 pytest
cd customer-360
pytest tests/test_pipeline.py -v
```

---

## Queries de Exemplo

### Top clientes por valor vitalício

```sql
SELECT
    c.customer_id, c.name, c.segment,
    v.total_orders,
    ROUND(v.lifetime_value, 2)  AS ltv,
    v.days_since_last_order
FROM gold.customer_360_view v
JOIN gold.dim_customer c USING (customer_sk)
ORDER BY ltv DESC
LIMIT 10;
```

### Segmentação RFM completa

```sql
-- Ver sql/analytics/queries.sql → Query #2
```

### Funil de marketing por campanha

```sql
SELECT
    campaign_id,
    COUNT(*)                                AS sent,
    ROUND(SUM(opened_flag)/COUNT(*)*100,1)  AS open_rate_pct,
    ROUND(SUM(converted_flag)/COUNT(*)*100,2) AS cvr_pct,
    ROUND(SUM(revenue_attributed),2)        AS revenue
FROM gold.fact_marketing
GROUP BY campaign_id ORDER BY revenue DESC;
```

### Histórico SCD2 de um cliente

```sql
SELECT customer_id, name, segment, _valid_from, _valid_to, is_current
FROM silver.customers_cleansed
WHERE customer_id = 'C000001'
ORDER BY _valid_from;
```

### Receita mensal com comparação YoY

```sql
-- Ver sql/analytics/queries.sql → Query #3
```

---

## Observabilidade

### Pipeline Health Dashboard

```sql
SELECT pipeline, DATE(logged_at) AS date, level, COUNT(*) AS events
FROM observability.pipeline_logs
WHERE logged_at >= CURRENT_DATE() - INTERVAL 7 DAYS
GROUP BY 1,2,3 ORDER BY date DESC;
```

### DQ Violations por Tabela

```sql
SELECT table_name, column_name, severity,
       SUM(failed_rows)          AS total_failures,
       ROUND(AVG(failure_rate)*100,2) AS avg_failure_rate_pct
FROM observability.data_quality_logs
GROUP BY 1,2,3
ORDER BY total_failures DESC;
```

### Quarantine Analysis

```sql
-- Entender QUAL problema causa mais rejeições
SELECT _quarantine_reason, COUNT(*) AS registros
FROM delta.`/dbfs/FileStore/customer_360/quarantine/customers`
GROUP BY 1 ORDER BY 2 DESC;
```

---

## Diferenciais Técnicos

| Prática | Como implementado |
|---|---|
| **Medallion Architecture** | Bronze / Silver / Gold com contratos claros entre camadas |
| **Delta Lake ACID** | Todas as tabelas são Delta; zero risco de leitura de arquivo parcialmente escrito |
| **CDC completo** | `op` column (I/U/D) processada em todas as camadas |
| **SCD Type 2** | MERGE INTO com expiração de versão via `_valid_from/_valid_to/is_current` |
| **Dedup determinístico** | ROW_NUMBER() — nunca dropDuplicates() |
| **Out-of-order events** | Tolerância configurável (48h); excedentes vão para quarentena, não lixo |
| **Incremental processing** | Checkpoint por timestamp; zero full scan após primeira carga |
| **Particionamento** | `event_date`, `order_date`, `state` — alinhado com padrão de acesso |
| **Z-ORDER** | `customer_id` em Silver; `customer_sk + date_sk` em Gold facts |
| **Data Quality com severidade** | ERROR remove + quarentena; WARN flag + log; zero dados silenciosamente perdidos |
| **Quarantine pattern** | Dados inválidos preservados com motivo, timestamp, camada de origem |
| **Observabilidade como dado** | Logs e DQ metrics em Delta; queryáveis via SQL; base para alertas |
| **Idempotência** | MERGE ON (pk, record_hash); re-runs são seguros por design |
| **Schema enforcement** | StructType explícito no Bronze; `mergeSchema=false` por padrão no Silver |
| **Surrogate keys determinísticas** | MD5(natural_key + valid_from) — reprocessamento não quebra FKs |
| **Star Schema real** | dim_customer, dim_date, dim_channel → fact_orders, fact_events, fact_marketing |
| **OPTIMIZE + VACUUM** | Job de manutenção separado; Z-ORDER configurável por tabela |
| **Configuração centralizada** | `settings.py` — zero hardcode em qualquer outro arquivo |

---

## Por que é Nível Sênior

### 1. Idempotência por design (não por acidente)
Não é "eu acho que vai funcionar se rodar duas vezes". O MERGE ON `(pk, record_hash)` garante matematicamente que re-runs produzem o mesmo resultado. Testado em `test_idempotency_via_record_hash`.

### 2. Dedup determinístico
dropDuplicates() é um anti-pattern comum em pipelines de nível júnior/pleno. Este projeto usa ROW_NUMBER() com ordenação explícita — determinístico independente de particionamento do cluster.

### 3. Zero dados silenciosamente perdidos
Toda filtragem (DQ ERROR, schema violation, out-of-order, null PK) escreve na quarentena com motivo, timestamp e camada de origem. Um engenheiro de dados pode rastrear cada rejeição meses depois.

### 4. Separação de responsabilidades reforçada por código
Bronze não sabe o que é "segmento válido". Silver não sabe o que é "lifetime value". Gold não sabe de onde vêm os raw files. Cada camada tem uma única responsabilidade e uma única direção de dependência.

### 5. Observabilidade como produto de dados
Logs e métricas de DQ são dados de primeira classe — armazenados em Delta, queryáveis via SQL, base para alertas. Não são apenas arquivos de texto que alguém lê quando há problema.

### 6. Projetado para escala mesmo rodando no Community Edition
Incremental processing, partition pruning, Z-ORDER, OPTIMIZE — todas as decisões de design são corretas para produção com centenas de milhões de registros, mesmo que o ambiente de demonstração seja modesto.

### 7. Testes que testam comportamento, não implementação
Os testes unitários verificam propriedades: "dedup é determinístico", "out-of-order é detectado corretamente", "idempotência funciona" — não "este método retorna X". Isso é qualidade de engenharia de software aplicada a dados.

---

## Trade-offs Documentados

| Decisão | Trade-off aceito | Por quê |
|---|---|---|
| Checkpoint por timestamp | Possível re-processamento se clock skew | Mais simples que Kafka offsets; aceitável para batch horário |
| MD5 como surrogate key | Colisão teórica (1:2^128) | Imutável e determinístico supera esse risco negligível |
| Quarentena com mergeSchema=true | Schema drift na quarentena | Preferível a perder dados com schema inesperado |
| SCD2 write amplification | 2× writes por UPDATE | Auditabilidade temporal justifica o custo de storage |
| OPTIMIZE semanal (não por run) | Small files entre otimizações | OPTIMIZE é caro; semanal é o equilíbrio custo/benefício |
| Logs síncronos (não async) | Overhead por evento de log | Falha no log nunca mata o pipeline (try/except no logger) |
# customer-360-medallion-architecture
