| Tabla | Ruta | Filas | Particiones | Archivos | Tamaño (KB) | KB/archivo | Claves duplicadas |
|---|---|---|---|---|---|---|---|
| bronze.customers_orgs | `datalake/bronze/customers_orgs` | 80 | 1 | 1 | 13.3 | 13.3 | 0 |
| bronze.users | `datalake/bronze/users` | 800 | 1 | 1 | 74.7 | 74.7 | 0 |
| bronze.resources | `datalake/bronze/resources` | 400 | 1 | 1 | 38.1 | 38.1 | 0 |
| bronze.billing_monthly | `datalake/bronze/billing_monthly` | 240 | 3 | 3 | 38.9 | 13.0 | 0 |
| bronze.support_tickets | `datalake/bronze/support_tickets` | 1,000 | 1 | 1 | 86.1 | 86.1 | 0 |
| bronze.marketing_touches | `datalake/bronze/marketing_touches` | 1,500 | 1 | 1 | 123.3 | 123.3 | 0 |
| bronze.nps_surveys | `datalake/bronze/nps_surveys` | 92 | 1 | 1 | 10.9 | 10.9 | 0 |
| bronze.usage_events | `datalake/bronze/usage_events` | 43,200 | 60 | 720 | 7,280.1 | 10.1 | 0 |
| silver.dim_org | `datalake/silver/dim_org` | 80 | 0 | 1 | 14.6 | 14.6 | 0 |
| silver.dim_user | `datalake/silver/dim_user` | 800 | 0 | 1 | 120.2 | 120.2 | 0 |
| silver.dim_resource | `datalake/silver/dim_resource` | 400 | 0 | 1 | 37.0 | 37.0 | 0 |
| silver.fact_billing | `datalake/silver/fact_billing` | 240 | 3 | 3 | 52.2 | 17.4 | 0 |
| silver.fact_usage_events | `datalake/silver/fact_usage_events` | 42,989 | 60 | 60 | 3,782.5 | 63.0 | 0 |
| silver.fact_tickets | `datalake/silver/fact_tickets` | 1,000 | 4 | 4 | 106.1 | 26.5 | 0 |
| gold.org_daily_usage_by_service | `datalake/gold/org_daily_usage_by_service` | 11,050 | 60 | 60 | 731.1 | 12.2 | 0 |
| gold.cost_anomaly_mart | `datalake/gold/cost_anomaly_mart` | 11,050 | 60 | 60 | 428.3 | 7.1 | 0 |
| gold.revenue_by_org_month | `datalake/gold/revenue_by_org_month` | 240 | 3 | 3 | 24.5 | 8.2 | 0 |
| gold.tickets_by_org_date | `datalake/gold/tickets_by_org_date` | 984 | 115 | 115 | 413.0 | 3.6 | 0 |
| gold.genai_tokens_by_org_date | `datalake/gold/genai_tokens_by_org_date` | 1,131 | 60 | 60 | 250.6 | 4.2 | 0 |
| quarantine.silver_usage_events | `datalake/quarantine/silver_usage_events` | 211 | 58 | 58 | 504.5 | 8.7 | — |
| quarantine.late_events | `datalake/quarantine/late_events` | 0 | 0 | 1 | 2.1 | 2.1 | — |

Cassandra: {'usage_by_org_day_service': 11050, 'cost_14d_by_org_service': 262, 'tickets_by_severity_day': 364, 'revenue_by_org_month': 240, 'genai_by_org_day': 1131}
