-- Consultas mínimas del MVP final (consigna 7.4: cinco consultas con CQL y captura de resultados).
-- Q1 y Q2 son las de la Entrega 2; Q3, Q4 y Q5 se agregan para la entrega final.
-- Ejecutar: docker exec -i cpa-cassandra cqlsh < infra/cql/02_consultas.cql
-- La captura en evidence/e2/serving/cqlsh_consultas.txt se regenera con: PYTHONPATH=src python -m cpa.evidence

-- Q1 · Costos y requests diarios de una organización por servicio en un rango de fechas (una partición).
SELECT usage_date, service, daily_cost_usd, requests, cpu_hours, storage_gb_hours, genai_tokens, events
FROM cpa.usage_by_org_day_service
WHERE org_id = 'org_pbhsahxt' AND usage_date >= '2025-08-05' AND usage_date <= '2025-08-07';

-- Q2 · Top-5 servicios por costo acumulado en los 14 días que terminan en as_of_date (una partición, ya ordenada).
SELECT service, cost_14d_usd, requests_14d, window_start, as_of_date
FROM cpa.cost_14d_by_org_service
WHERE org_id = 'org_pbhsahxt' AND as_of_date = '2025-08-31'
LIMIT 5;

-- Q3 · Tickets críticos y tasa de SLA breach por día en los últimos 30 días (02/08 a 31/08/2025, una partición).
-- Los días sin tickets críticos no tienen fila (0 tickets).
SELECT ticket_date, tickets, sla_breached_tickets, sla_breach_rate, open_tickets, csat_avg, orgs
FROM cpa.tickets_by_severity_day
WHERE severity = 'critical' AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';

-- Q4 · Revenue mensual de una organización con créditos e impuestos aplicados, normalizado a USD (una partición).
SELECT month, currencies, subtotal_usd, credits_usd, taxes_usd, revenue_usd, fx_rate_to_usd, invoices_fx_suspicious
FROM cpa.revenue_by_org_month
WHERE org_id = 'org_pbhsahxt';

-- Q5 · Tokens GenAI y costo estimado por día de una organización (una partición). El rango cruza el 18/07/2025:
-- antes de esa fecha los eventos son v1 y genai_tokens queda nulo (sin dato), pero el costo se conserva.
SELECT usage_date, genai_tokens, genai_cost_usd, cost_per_1k_tokens_usd, events, events_with_tokens
FROM cpa.genai_by_org_day
WHERE org_id = 'org_pbhsahxt' AND usage_date >= '2025-07-14' AND usage_date <= '2025-07-21';