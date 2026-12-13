-- Keyspace y tablas query-first de la Entrega 2 (D-09, D-12). Idempotente: IF NOT EXISTS.
-- Local (Docker): SimpleStrategy RF=1. En AstraDB el keyspace se crea desde la consola y esta sentencia se omite.
CREATE KEYSPACE IF NOT EXISTS cpa
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Q1 · Costos y requests diarios por organización y servicio en un rango de fechas.
-- Partición = org_id: una consulta = una partición (O6). Clustering por fecha permite el rango con WHERE usage_date >= ... AND <= ...
-- Tamaño: 80 orgs × 60 días × 6 servicios → ~140 filas por partición (muy por debajo de los 100 MB recomendados).
CREATE TABLE IF NOT EXISTS cpa.usage_by_org_day_service (
  org_id                    text,
  usage_date                date,
  service                   text,
  daily_cost_usd            double,
  requests                  double,
  cpu_hours                 double,
  storage_gb_hours          double,
  genai_tokens              bigint,
  carbon_kg                 double,
  events                    int,
  events_value_unparseable  int,
  org_name                  text,
  plan_tier                 text,
  run_id                    text,
  updated_at                timestamp,
  PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- Q2 · Top-N servicios por costo acumulado en los últimos 14 días para una organización.
-- El costo es clustering (DESC) para que el top-N sea un LIMIT sin ordenar en el cliente. Como las columnas de la clave
-- no se actualizan, la partición (org_id, as_of_date) se borra y se reescribe en cada corrida (versión 1.1 del diseño).
CREATE TABLE IF NOT EXISTS cpa.cost_14d_by_org_service (
  org_id        text,
  as_of_date    date,
  cost_14d_usd  double,
  service       text,
  requests_14d  double,
  window_start  date,
  run_id        text,
  PRIMARY KEY ((org_id, as_of_date), cost_14d_usd, service)
) WITH CLUSTERING ORDER BY (cost_14d_usd DESC, service ASC);

-- Q3 · Evolución de tickets críticos y tasa de SLA breach por día durante los últimos 30 días.
-- Partición = severity: la consulta lee una sola (severity = 'critical') y el clustering por fecha DESC resuelve el
-- rango de 30 días sin ordenar en el cliente. Suma todas las orgs del mart tickets_by_org_date; la tasa se recalcula
-- desde los conteos (no se promedian tasas). Tamaño: 4 particiones de ~115 días. A escala (años de historia) se
-- agregaría un bucket de mes a la partición para acotarla.
CREATE TABLE IF NOT EXISTS cpa.tickets_by_severity_day (
  severity              text,
  ticket_date           date,
  tickets               int,
  sla_breached_tickets  int,
  sla_breach_rate       double,
  open_tickets          int,
  csat_avg              double,
  csat_responses        int,
  orgs                  int,
  run_id                text,
  updated_at            timestamp,
  PRIMARY KEY ((severity), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- Q4 · Revenue mensual con créditos e impuestos aplicados, normalizado a USD (D-06).
-- Partición = org_id: el historial de facturación de una org es una sola partición, del mes más reciente al más viejo.
-- Tamaño: 3 meses por org (una fila por mes).
CREATE TABLE IF NOT EXISTS cpa.revenue_by_org_month (
  org_id                    text,
  month                     date,
  org_name                  text,
  invoices                  int,
  currencies                text,
  subtotal_usd              double,
  credits_usd               double,
  taxes_usd                 double,
  revenue_usd               double,
  fx_rate_to_usd            double,
  invoices_fx_suspicious    int,
  invoices_credit_note      int,
  invoices_credits_imputed  int,
  run_id                    text,
  updated_at                timestamp,
  PRIMARY KEY ((org_id), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Q5 · Tokens GenAI y costo estimado por día, cuando existan.
-- Partición = org_id, clustering por fecha DESC: rango de fechas de una org en una sola partición (como Q1).
-- genai_tokens es nulo en los días con sólo eventos v1 (antes del 18/07/2025): sin dato, no 0.
CREATE TABLE IF NOT EXISTS cpa.genai_by_org_day (
  org_id                  text,
  usage_date              date,
  genai_tokens            bigint,
  genai_cost_usd          double,
  cost_with_tokens_usd    double,
  cost_per_1k_tokens_usd  double,
  events                  int,
  events_with_tokens      int,
  org_name                text,
  run_id                  text,
  updated_at              timestamp,
  PRIMARY KEY ((org_id), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);
