# Diccionario de datos · Silver, Gold y Serving

Proyecto integrador · Big Data · ITBA · 2C 2026 · Entrega final (consigna, Sección 7.5)

Columnas, tipos, reglas y linaje de cada tabla de Silver y Gold y de las tablas de Cassandra. Las fuentes de Landing y Bronze (mismas columnas que la fuente + columnas técnicas) están en [`02_inventario_fuentes.md`](02_inventario_fuentes.md). Los tipos son los de Spark; los esquemas reales se regeneran en `evidence/final/esquemas/` con `PYTHONPATH=src python -m cpa.evidence`.

**Convenciones** (diseño, Sección 7.3): `snake_case` en inglés; Silver con prefijos `dim_` y `fact_`; montos con sufijo de moneda (`*_usd`, `*_local`); fechas en UTC (D-07); `flag_*` marca una regla de calidad que corrige o advierte sin descartar la fila.

**Columnas técnicas** (linaje, presentes donde se indica):

| Columna | Tipo | Descripción |
|---|---|---|
| `ingest_ts` | timestamp | Momento de la ingesta a Bronze |
| `source_file` | string | Archivo de Landing del que salió la fila |
| `run_id` | string | Corrida que ingirió la fila (une con `_metadata/run_log`) |
| `ingest_date` | date | Fecha de ingesta: partición de Bronze en los maestros |
| `record_hash` | string | SHA-256 de las columnas de negocio: huella de la fila y detección de cambios (SCD2) |
| `silver_run_id` · `silver_ts` | string · timestamp | Corrida y momento en que se escribió la fila en Silver |
| `gold_run_id` | string | Corrida que escribió la fila en Gold |

---

## Silver

### `silver/dim_org` · SCD tipo 2
- **Grano:** organización × versión · **Clave:** `org_id` + `valid_from` · **Partición:** ninguna · **Origen:** Bronze `customers_orgs` (último snapshot) · **Función:** `conform_orgs` + `scd2_merge`

| Columna | Tipo | Descripción / regla |
|---|---|---|
| `org_id` | string | Identificador de la organización (cliente) |
| `org_name` | string | Nombre comercial |
| `industry` | string | Industria |
| `hq_region` | string | Región de la casa central, normalizada a minúsculas |
| `plan_tier` | string | Plan contratado, normalizado a minúsculas |
| `is_enterprise` | boolean | Cliente enterprise según la fuente |
| `signup_date` | date | Fecha de alta |
| `sales_rep` | string | Ejecutivo de cuenta |
| `lifecycle_stage` | string | Etapa del ciclo de vida (lead, active, churned, …) |
| `marketing_source` | string | Canal de adquisición |
| `nps_score` | double | NPS informado; nulo si estaba fuera de [−100, 100] |
| `flag_nps_out_of_range` | boolean | El NPS original estaba fuera de [−100, 100] |
| `flag_plan_incoherent` | boolean | `plan_tier = enterprise` no coincide con `is_enterprise` |
| `valid_from` · `valid_to` | date | Vigencia de la versión (`valid_to` nulo = vigente) |
| `is_current` | boolean | Versión vigente |
| técnicas | | `record_hash`, `ingest_ts`, `source_file`, `run_id` |

### `silver/dim_user`
- **Grano:** usuario · **Clave:** `user_id` · **Partición:** ninguna · **Origen:** Bronze `users` · **Función:** `conform_users`

| Columna | Tipo | Descripción / regla |
|---|---|---|
| `user_id` | string | Identificador del usuario |
| `org_id` | string | Organización a la que pertenece |
| `role` | string | Rol del usuario |
| `active` | boolean | Usuario activo |
| `created_at` | date | Fecha de alta |
| `last_login` | date | Último ingreso |
| `email_hash` | string | SHA-256 del email normalizado (D-10: el email no sale de Bronze) |
| `flag_login_inconsistent` | boolean | Q07: `last_login < created_at` (advertencia) |
| técnicas | | `record_hash`, `ingest_ts`, `source_file`, `run_id` |

### `silver/dim_resource`
- **Grano:** recurso cloud · **Clave:** `resource_id` · **Partición:** ninguna · **Origen:** Bronze `resources` · **Función:** `conform_resources`

| Columna | Tipo | Descripción / regla |
|---|---|---|
| `resource_id` | string | Identificador del recurso |
| `org_id` | string | Organización dueña |
| `service` | string | Servicio (compute, storage, database, networking, analytics, genai), en minúsculas |
| `region` | string | Región, en minúsculas |
| `created_at` | date | Fecha de creación |
| `state` | string | running / stopped / terminated |
| `tags` | array&lt;string&gt; | `tags_json` parseado; vacío si no había tags |
| `resource_has_pii` | boolean | El recurso tiene el tag `pii:true` |
| técnicas | | `record_hash`, `ingest_ts`, `source_file`, `run_id` |

### `silver/fact_usage_events`
- **Grano:** evento de uso · **Clave:** `event_id` · **Partición:** `event_date` · **Origen:** Bronze `usage_events` (streaming) · **Función:** `conform_events` + `event_features` + `enrich_events` · **Inválidos:** `quarantine/silver_usage_events` (Q00, Q01, Q02, Q05)

| Columna | Tipo | Descripción / regla |
|---|---|---|
| `event_id` | string | Identificador del evento. Q01: no nulo y único (se conserva la primera ingesta) |
| `timestamp` | string | Timestamp original (ISO-8601) |
| `event_ts` | timestamp | `timestamp` parseado en UTC; Q00 si no parsea |
| `event_date` | date | Fecha del evento (partición) |
| `org_id` · `resource_id` | string | Q05: deben existir en `dim_org` y `dim_resource` |
| `service` · `region` · `metric` | string | Normalizados a minúsculas |
| `value` | double | Valor de la métrica; Q04: `try_cast`, nulo si no castea |
| `value_raw` | string | Valor original, conservado para auditoría |
| `unit` | string | Unidad; Q03: si falta se deriva de `metric` |
| `cost_usd_increment` | double | Incremento de costo en USD; Q02: < −0,01 va a quarantine |
| `schema_version` | integer | 1 o 2 (v2 desde el 18/07/2025) |
| `carbon_kg` · `genai_tokens` | double | Sólo en v2; nulos en v1 |
| `flag_value_unparseable` | boolean | Q04: había valor pero no era numérico |
| `flag_unit_derived` | boolean | Q03: la unidad se derivó de la métrica |
| `flag_cost_negative` | boolean | Costo negativo tolerado (entre −0,01 y 0) |
| `cost_usd` | double | Feature: costo del evento (= `cost_usd_increment`) |
| `requests` · `cpu_hours` · `storage_gb_hours` | double | Features: `value` pivotado según `metric` (0 en las demás métricas) |
| `org_name` · `industry` · `plan_tier` · `hq_region` | string | Enriquecimiento con la versión vigente de `dim_org` |
| `resource_state` · `resource_has_pii` | string · boolean | Enriquecimiento con `dim_resource` |
| técnicas | | `ingest_ts`, `source_file`, `run_id`, `silver_run_id`, `silver_ts` |

### `silver/fact_billing`
- **Grano:** factura · **Clave:** `invoice_id` · **Partición:** `month` · **Origen:** Bronze `billing_monthly` · **Función:** `conform_billing` (D-06)

| Columna | Tipo | Descripción / regla |
|---|---|---|
| `invoice_id` | string | Identificador de la factura |
| `org_id` | string | Organización facturada |
| `month` | date | Mes facturado (primer día del mes; partición) |
| `subtotal` · `credits` · `taxes` | decimal(12,2) | Montos en moneda local; Q10: `credits` nulo → 0 |
| `currency` | string | Moneda (USD, ARS, EUR), en mayúsculas |
| `exchange_rate_to_usd` | double | FX informado por la fuente, aplicado tal cual (D-06) |
| `total_local` | decimal(14,2) | `subtotal − credits + taxes` en moneda local |
| `subtotal_usd` · `credits_usd` · `taxes_usd` · `total_usd` | double | Montos × `exchange_rate_to_usd`, redondeados a 2 decimales |
| `flag_credits_imputed` | boolean | Q10: `credits` venía nulo |
| `flag_credit_note` | boolean | Q09: `subtotal < 0` (nota de crédito) |
| `flag_fx_suspicious` | boolean | Q08: factura en USD con FX fuera de [0,99; 1,01] |
| técnicas | | `record_hash`, `ingest_ts`, `source_file`, `run_id`, `ingest_date` |

### `silver/fact_tickets` (entrega final)
- **Grano:** ticket de soporte · **Clave:** `ticket_id` · **Partición:** `created_month` · **Origen:** Bronze `support_tickets` (último snapshot) · **Función:** `conform_tickets`

| Columna | Tipo | Descripción / regla |
|---|---|---|
| `ticket_id` | string | Identificador del ticket |
| `org_id` | string | Organización que abrió el ticket |
| `category` | string | Categoría (6 valores), en minúsculas |
| `severity` | string | low / medium / high / critical, en minúsculas |
| `created_at` | date | Fecha de creación |
| `resolved_at` | date | Fecha de resolución; nula si el ticket sigue abierto |
| `csat` | double | Satisfacción [1, 5]; Q06: nulo si estaba fuera de rango |
| `sla_breached` | boolean | Se incumplió el SLA |
| `flag_csat_out_of_range` | boolean | Q06: el CSAT original estaba fuera de [1, 5] (un CSAT nulo de origen no se marca) |
| `is_open` | boolean | Sin `resolved_at` |
| `resolution_days` | integer | Días entre `created_at` y `resolved_at` (nulo si está abierto) |
| `created_month` | date | Primer día del mes de creación (partición) |
| técnicas | | `record_hash`, `ingest_ts`, `source_file`, `run_id` |

---

## Gold

### `gold/org_daily_usage_by_service` · FinOps
- **Grano:** `org_id` × `usage_date` × `service` · **Partición:** `usage_date` · **Origen:** `silver/fact_usage_events` · **Etapa:** `silver_gold` (`foreachBatch`) · **Función:** `build_daily_usage` · **Sirve a:** Q1 y Q2

| Columna | Tipo | Descripción |
|---|---|---|
| `org_id` · `usage_date` · `service` | string · date · string | Clave del grano |
| `daily_cost_usd` | double | Σ `cost_usd` del día |
| `requests` · `cpu_hours` · `storage_gb_hours` | double | Σ de cada métrica |
| `genai_tokens` | long | Σ tokens (los eventos v1 suman 0) |
| `carbon_kg` | double | Σ carbono (los eventos v1 suman 0) |
| `events` | long | Eventos del día |
| `events_value_unparseable` | long | Eventos con Q04 |
| `max_schema_version` | integer | Versión de esquema más alta del día |
| `org_name` · `plan_tier` | string | Atributos de la org vigente |
| `gold_run_id` | string | Técnica |

### `gold/cost_anomaly_mart` · FinOps
- **Grano:** `org_id` × `date` × `service` · **Partición:** `date` · **Origen:** `silver/fact_usage_events` · **Etapa:** `anomalies` · **Función:** `build_cost_anomaly_mart` (D-08)

| Columna | Tipo | Descripción |
|---|---|---|
| `org_id` · `date` · `service` | string · date · string | Clave del grano |
| `daily_cost_usd` | double | Σ `cost_usd_increment` del día |
| `events` | long | Eventos del día |
| `anomalous_events` | long | Eventos con \|z robusto\| > umbral (3,5) |
| `anomalous_cost_usd` | double | Costo de los eventos anómalos |
| `max_abs_robust_z` | double | Mayor \|z robusto\| del día |
| `is_anomaly` | boolean | Hay al menos un evento anómalo |
| `method` | string | Método, agrupación y umbral usados |

### `gold/revenue_by_org_month` · FinOps (entrega final)
- **Grano:** `org_id` × `month` · **Partición:** `month` · **Origen:** `silver/fact_billing` + `silver/dim_org` (nombre vigente) · **Etapa:** `gold_batch` · **Función:** `build_revenue_by_org_month` · **Sirve a:** Q4

| Columna | Tipo | Descripción |
|---|---|---|
| `org_id` · `month` | string · date | Clave del grano |
| `org_name` | string | Nombre de la versión vigente de la org |
| `invoices` | long | Facturas del mes |
| `currencies` | string | Monedas facturadas en el mes, ordenadas y separadas por coma |
| `subtotal_usd` · `credits_usd` · `taxes_usd` | double | Σ de cada componente en USD |
| `revenue_usd` | double | Σ `total_usd` = Σ (subtotal − credits + taxes) × FX. Cuadra con `fact_billing` (control en el run_log) |
| `fx_rate_to_usd` | double | FX aplicado si el mes tiene una sola moneda; nulo si tiene varias |
| `invoices_fx_suspicious` | long | Facturas con Q08 |
| `invoices_credit_note` | long | Facturas con Q09 |
| `invoices_credits_imputed` | long | Facturas con Q10 |
| `gold_run_id` | string | Técnica |

### `gold/tickets_by_org_date` · Soporte (entrega final)
- **Grano:** `org_id` × `date` × `severity` (`date` = día de creación) · **Partición:** `date` · **Origen:** `silver/fact_tickets` · **Etapa:** `gold_batch` · **Función:** `build_tickets_by_org_date` · **Sirve a:** Q3 (re-agregado, D-16)

| Columna | Tipo | Descripción |
|---|---|---|
| `org_id` · `date` · `severity` | string · date · string | Clave del grano |
| `tickets` | long | Tickets creados |
| `sla_breached_tickets` | long | Tickets con SLA incumplido |
| `open_tickets` | long | Tickets todavía abiertos |
| `csat_responses` | long | Tickets con CSAT válido |
| `csat_sum` | double | Σ CSAT válido (permite re-agregar el promedio) |
| `sla_breach_rate` | double | `sla_breached_tickets / tickets` |
| `csat_avg` | double | `csat_sum / csat_responses`; nulo sin respuestas |
| `gold_run_id` | string | Técnica |

### `gold/genai_tokens_by_org_date` · Producto / GenAI (entrega final)
- **Grano:** `org_id` × `date` (sólo `service = genai`) · **Partición:** `date` · **Origen:** `silver/fact_usage_events` · **Etapa:** `silver_gold` (`foreachBatch`, mismas fechas que el mart de uso) · **Función:** `build_genai_tokens_by_org_date` · **Sirve a:** Q5 (D-17)

| Columna | Tipo | Descripción |
|---|---|---|
| `org_id` · `date` | string · date | Clave del grano |
| `genai_tokens` | long | Σ tokens; **nulo** en los días con sólo eventos v1 (antes del 18/07/2025): sin dato, no 0 |
| `genai_cost_usd` | double | Σ `cost_usd_increment` de los eventos genai (costo estimado) |
| `cost_with_tokens_usd` | double | Costo de los eventos que traen tokens |
| `cost_per_1k_tokens_usd` | double | `cost_with_tokens_usd × 1000 / genai_tokens`; nulo sin tokens |
| `events` · `events_with_tokens` | long | Eventos genai del día y cuántos traen tokens |
| `max_schema_version` | integer | 1 si el día sólo tiene eventos v1 |
| `org_name` | string | Atributo de la org vigente |
| `gold_run_id` | string | Técnica |

---

## Serving · Cassandra / AstraDB (keyspace `cpa`)

Una tabla por consulta (D-09); cada consulta lee una sola partición. Todas tienen además `run_id` (corrida que cargó la fila) y `updated_at` (momento de la carga). Las escrituras son `INSERT` por clave primaria completa: re-ejecutar no duplica (upsert). Esquema en [`infra/cql/01_schema.cql`](../infra/cql/01_schema.cql) y consultas en [`infra/cql/02_consultas.cql`](../infra/cql/02_consultas.cql).

| Tabla | Consulta (7.4) | PRIMARY KEY | Origen Gold | Columnas |
|---|---|---|---|---|
| `usage_by_org_day_service` | Q1 · costos y requests diarios por org y servicio | `((org_id), usage_date, service)` | `org_daily_usage_by_service` | `daily_cost_usd`, `requests`, `cpu_hours`, `storage_gb_hours`, `genai_tokens`, `carbon_kg`, `events`, `events_value_unparseable`, `org_name`, `plan_tier` |
| `cost_14d_by_org_service` | Q2 · top-N servicios por costo en 14 días | `((org_id, as_of_date), cost_14d_usd, service)` | `org_daily_usage_by_service` (ventana de 14 días) | `requests_14d`, `window_start` |
| `tickets_by_severity_day` | Q3 · tickets críticos y SLA breach por día | `((severity), ticket_date)` | `tickets_by_org_date` sumado sobre las orgs | `tickets`, `sla_breached_tickets`, `sla_breach_rate`, `open_tickets`, `csat_avg`, `csat_responses`, `orgs` |
| `revenue_by_org_month` | Q4 · revenue mensual en USD | `((org_id), month)` | `revenue_by_org_month` | `org_name`, `invoices`, `currencies`, `subtotal_usd`, `credits_usd`, `taxes_usd`, `revenue_usd`, `fx_rate_to_usd`, `invoices_fx_suspicious`, `invoices_credit_note`, `invoices_credits_imputed` |
| `genai_by_org_day` | Q5 · tokens GenAI y costo estimado por día | `((org_id), usage_date)` | `genai_tokens_by_org_date` (`date` → `usage_date`, D-19) | `genai_tokens`, `genai_cost_usd`, `cost_with_tokens_usd`, `cost_per_1k_tokens_usd`, `events`, `events_with_tokens`, `org_name` |

En Cassandra los conteos son `int` (o `bigint` en `genai_tokens`), los montos y tasas `double` y las fechas `date`. En todas las tablas el *clustering* de fecha es descendente: lo más reciente primero.

---

## Linaje resumido

```
Landing (CSV / JSONL) → Bronze (+ ingest_ts, source_file, run_id) → Silver (dim_*, fact_*) → Gold (5 marts) → Cassandra (5 tablas)
                                    └→ quarantine (rule_id + reason)
```

Cada fila de Gold lleva `gold_run_id`; cada fila de Silver, `silver_run_id`, `run_id` y `source_file`; cada fila de Cassandra, `run_id`. Con esos identificadores y `_metadata/run_log` se recorre el camino de una cifra de Cassandra hasta el archivo de Landing que la originó.
