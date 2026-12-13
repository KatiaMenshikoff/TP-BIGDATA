"""Pruebas de las transformaciones de Silver/Gold (src/cpa/transforms.py) con DataFrames chicos."""
from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from cpa import transforms as T
from cpa.schemas import EVENT_SCHEMA


def events(spark, rows):
    """Arma un Bronze mínimo: campos del evento + columnas técnicas + event_ts/event_date."""
    base = dict(event_id="e1", timestamp="2025-07-20T10:00:00Z", org_id="org_a", resource_id="res_a",
                service="genai", region="us-east", metric="requests", value="10", unit="count",
                cost_usd_increment=1.5, schema_version=2, carbon_kg=0.1, genai_tokens=100.0)
    data = [[{**base, **r}[f] for f in EVENT_SCHEMA.fieldNames()] for r in rows]
    df = spark.createDataFrame(data, EVENT_SCHEMA)
    df = df.withColumn("ingest_ts", F.current_timestamp()).withColumn("source_file", F.lit("p0.jsonl"))
    return T.parse_event_time(df)


@pytest.fixture
def dims(spark):
    org = spark.createDataFrame([("org_a", "Org A", "tech", "pro", "us-east", True)],
                                "org_id string, org_name string, industry string, plan_tier string, hq_region string, is_current boolean")
    res = spark.createDataFrame([("res_a", "running", False)], "resource_id string, state string, resource_has_pii boolean")
    return org, res


def test_q04_value_string_se_castea_y_conserva_value_raw(spark, dims):
    valid, q = T.conform_events(events(spark, [dict(value="12.5"), dict(event_id="e2", value="abc")]), *dims)
    rows = {r.event_id: r for r in valid.collect()}
    assert rows["e1"].value == 12.5 and not rows["e1"].flag_value_unparseable
    assert rows["e2"].value is None and rows["e2"].value_raw == "abc" and rows["e2"].flag_value_unparseable
    assert q.count() == 0


def test_q03_unit_nula_se_deriva_de_metric(spark, dims):
    valid, _ = T.conform_events(events(spark, [dict(unit=None, metric="cpu_hours")]), *dims)
    r = valid.first()
    assert r.unit == "hours" and r.flag_unit_derived


@pytest.mark.parametrize("override,rule", [
    (dict(event_id=None), "Q01"),
    (dict(cost_usd_increment=-5.0), "Q02"),
    (dict(org_id="org_x"), "Q05"),
    (dict(resource_id="res_x"), "Q05"),
    (dict(timestamp="no-es-fecha"), "Q00"),
])
def test_reglas_bloqueantes_van_a_quarantine_con_rule_id(spark, dims, override, rule):
    valid, q = T.conform_events(events(spark, [override]), *dims)
    assert valid.count() == 0
    assert [r.rule_id for r in q.collect()] == [rule]


def test_q02_tolera_redondeo_y_marca_anomalia(spark, dims):
    valid, q = T.conform_events(events(spark, [dict(cost_usd_increment=-0.01), dict(event_id="e2", cost_usd_increment=-0.02)]), *dims)
    assert [r.event_id for r in valid.collect()] == ["e1"] and valid.first().flag_cost_negative
    assert q.first().flag_cost_anomaly


def test_q01_duplicados_conservan_la_primera_ingesta(spark, dims):
    valid, q = T.conform_events(events(spark, [dict(), dict(), dict(event_id="e2")]), *dims)
    assert sorted(r.event_id for r in valid.collect()) == ["e1", "e2"]
    assert [(r.event_id, r.reason) for r in q.collect()] == [("e1", "event_id duplicado")]


def test_v1_sin_campos_v2_queda_nulo_y_suma_cero_en_gold(spark, dims):
    df = events(spark, [dict(schema_version=1, carbon_kg=None, genai_tokens=None), dict(event_id="e2")])
    valid, _ = T.conform_events(df, *dims)
    gold = T.build_daily_usage(T.enrich_events(T.event_features(valid), *dims)).first()
    assert gold.genai_tokens == 100 and gold.carbon_kg == pytest.approx(0.1) and gold.max_schema_version == 2


def test_gold_agrega_por_org_dia_servicio(spark, dims):
    df = events(spark, [dict(), dict(event_id="e2", metric="cpu_hours", value="2.5", unit="hours"),
                        dict(event_id="e3", timestamp="2025-07-21T00:00:00Z"),
                        dict(event_id="e4", service="compute")])
    valid, _ = T.conform_events(df, *dims)
    gold = {(r.usage_date, r.service): r for r in T.build_daily_usage(T.event_features(valid).withColumn(
        "org_name", F.lit("x")).withColumn("plan_tier", F.lit("pro"))).collect()}
    r = gold[(date(2025, 7, 20), "genai")]
    assert len(gold) == 3 and r.events == 2 and r.requests == 10 and r.cpu_hours == 2.5 and r.daily_cost_usd == 3.0


def test_robust_z_marca_spike_y_tolera_mad_cero(spark):
    rows = [("a", "m", float(x)) for x in [1, 1.1, 0.9, 1.0, 1.05, 50]] + [("b", "m", 2.0)] * 3
    z = T.robust_z(spark.createDataFrame(rows, "service string, metric string, cost_usd_increment double"),
                   ["service", "metric"])
    out = {(r.service, r.cost_usd_increment): r.robust_z for r in z.collect()}
    assert out[("a", 50.0)] > 3.5 and abs(out[("a", 1.0)]) < 3.5
    assert out[("b", 2.0)] == 0.0                      # MAD = 0 → z = 0, sin división por cero


def test_scd2_cambios_abren_version_y_reaplicar_es_idempotente(spark):
    cols = "org_id string, plan_tier string, record_hash string"
    v1 = spark.createDataFrame([("o1", "free", "h1"), ("o2", "pro", "h2")], cols)
    dim1 = T.scd2_merge(None, v1, "org_id", "2025-07-01")
    v2 = spark.createDataFrame([("o1", "pro", "h1b"), ("o2", "pro", "h2")], cols)
    dim2 = T.scd2_merge(dim1, v2, "org_id", "2025-08-01")
    rows = sorted((r.org_id, r.plan_tier, str(r.valid_to), r.is_current) for r in dim2.collect())
    assert rows == [("o1", "free", "2025-08-01", False), ("o1", "pro", "None", True), ("o2", "pro", "None", True)]
    dim3 = T.scd2_merge(dim2, v2, "org_id", "2025-08-01")
    assert dim3.count() == 3 and dim3.filter("is_current").count() == 2


def test_billing_usd_credits_nulos_y_flags(spark):
    df = spark.sql("""SELECT * FROM VALUES
        ('i1', CAST(100 AS DECIMAL(12,2)), CAST(NULL AS DECIMAL(12,2)), CAST(21 AS DECIMAL(12,2)), 'usd', 1.05D),
        ('i2', CAST(-10 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(12,2)), 'ARS', 0.0015D)
        AS t(invoice_id, subtotal, credits, taxes, currency, exchange_rate_to_usd)""")
    out = {r.invoice_id: r for r in T.conform_billing(df, (0.99, 1.01)).collect()}
    assert float(out["i1"].total_usd) == pytest.approx(127.05) and out["i1"].flag_credits_imputed
    assert out["i1"].flag_fx_suspicious and out["i1"].currency == "USD"
    assert out["i2"].flag_credit_note and not out["i2"].flag_fx_suspicious


def test_users_email_hasheado_y_q07(spark):
    df = spark.createDataFrame([("u1", "A@x.com ", date(2025, 7, 10), date(2025, 7, 1))],
                               "user_id string, email string, created_at date, last_login date")
    r = T.conform_users(df).first()
    assert "email" not in r.asDict() and len(r.email_hash) == 64 and r.flag_login_inconsistent


def test_resources_tags_json_y_pii(spark):
    df = spark.createDataFrame([("r1", "Compute ", "US-East", '["env:prod","pii:true"]'), ("r2", "storage", "x", None)],
                               "resource_id string, service string, region string, tags_json string")
    out = {r.resource_id: r for r in T.conform_resources(df).collect()}
    assert out["r1"].resource_has_pii and out["r1"].service == "compute" and out["r1"].region == "us-east"
    assert out["r2"].tags == [] and not out["r2"].resource_has_pii


def test_top_14_dias_respeta_la_ventana(spark):
    daily = spark.createDataFrame([("o", date(2025, 8, 31), "genai", 5.0, 1.0), ("o", date(2025, 8, 18), "genai", 1.0, 1.0),
                                   ("o", date(2025, 8, 17), "genai", 100.0, 1.0)],
                                  "org_id string, usage_date date, service string, daily_cost_usd double, requests double")
    r = T.top_services_window(daily, "2025-08-31", 14).first()
    assert r.cost_14d_usd == 6.0                      # 17/08 queda fuera: ventana 18/08–31/08


TICKETS = ("ticket_id string, org_id string, category string, severity string, created_at date, resolved_at date, "
           "csat double, sla_breached boolean")


def test_q06_csat_fuera_de_rango_queda_nulo_con_flag(spark):
    d = date(2025, 8, 1)
    df = spark.createDataFrame([("t1", "o1", "Billing ", "CRITICAL", d, date(2025, 8, 3), 7.0, True),
                                ("t2", "o1", "billing", "low", d, None, 4.0, False),
                                ("t3", "o1", "billing", "low", d, None, None, False)], TICKETS)
    out = {r.ticket_id: r for r in T.conform_tickets(df, (1, 5)).collect()}
    assert out["t1"].csat is None and out["t1"].flag_csat_out_of_range
    assert out["t1"].severity == "critical" and out["t1"].category == "billing"
    assert out["t1"].resolution_days == 2 and not out["t1"].is_open and out["t1"].created_month == d
    assert out["t2"].csat == 4.0 and not out["t2"].flag_csat_out_of_range and out["t2"].is_open
    assert out["t3"].csat is None and not out["t3"].flag_csat_out_of_range      # nulo de origen: no es Q06


def test_tickets_mart_y_q3_recalculan_tasas_desde_conteos(spark):
    d, d2 = date(2025, 8, 30), date(2025, 8, 31)
    df = spark.createDataFrame([("t1", "a", "x", "critical", d, None, 5.0, True),
                                ("t2", "a", "x", "critical", d, d, None, False),
                                ("t3", "b", "x", "critical", d, d, 3.0, True),
                                ("t4", "a", "x", "low", d, d, 2.0, False),
                                ("t5", "b", "x", "high", d2, None, None, False)], TICKETS)
    mart = T.build_tickets_by_org_date(T.conform_tickets(df, (1, 5)))
    rows = {(r.org_id, r.severity): r for r in mart.collect()}
    a = rows[("a", "critical")]
    assert a.tickets == 2 and a.sla_breached_tickets == 1 and a.sla_breach_rate == 0.5 and a.open_tickets == 1
    assert a.csat_responses == 1 and a.csat_avg == 5.0

    q3 = {(r.severity, r.ticket_date): r for r in T.tickets_by_severity_day(mart).collect()}
    c = q3[("critical", d)]
    # 2 breaches / 3 tickets = 0,6667 (promediar las tasas de las orgs daría 0,75)
    assert c.tickets == 3 and c.sla_breached_tickets == 2 and c.sla_breach_rate == pytest.approx(0.6667)
    assert c.csat_avg == 4.0 and c.csat_responses == 2 and c.orgs == 2 and c.open_tickets == 1
    h = q3[("high", d2)]
    assert h.csat_responses == 0 and h.csat_avg is None # sin CSAT: nulo, no error
    assert len(q3) == 3


def test_revenue_suma_usd_y_fx_nulo_con_varias_monedas(spark):
    billing = T.conform_billing(spark.sql("""SELECT * FROM VALUES
        ('i1', 'o1', DATE'2025-06-01', CAST(100 AS DECIMAL(12,2)), CAST(NULL AS DECIMAL(12,2)), CAST(21 AS DECIMAL(12,2)), 'USD', 1.0D),
        ('i2', 'o2', DATE'2025-06-01', CAST(1000 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(12,2)), 'ARS', 0.0015D),
        ('i3', 'o2', DATE'2025-06-01', CAST(10 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(12,2)), 'eur', 1.1D)
        AS t(invoice_id, org_id, month, subtotal, credits, taxes, currency, exchange_rate_to_usd)"""), (0.99, 1.01))
    dim_org = spark.createDataFrame([("o1", "Org 1", True), ("o1", "Org 1 vieja", False)],
                                    "org_id string, org_name string, is_current boolean")
    out = {r.org_id: r for r in T.build_revenue_by_org_month(billing, dim_org).collect()}
    o1, o2 = out["o1"], out["o2"]
    assert o1.revenue_usd == pytest.approx(121.0) and o1.fx_rate_to_usd == 1.0 and o1.currencies == "USD"
    assert o1.invoices == 1 and o1.invoices_credits_imputed == 1 and o1.org_name == "Org 1" # sólo la versión vigente
    assert o2.invoices == 2 and o2.currencies == "ARS,EUR" and o2.fx_rate_to_usd is None # dos monedas: sin FX único
    assert o2.revenue_usd == pytest.approx(1.5 + 11.0) and o2.org_name is None
    # Cuadre: el revenue del mart es igual a la suma de total_usd de fact_billing
    assert sum(r.revenue_usd for r in out.values()) == pytest.approx(sum(r.total_usd for r in billing.collect()))


def test_genai_v1_sin_tokens_queda_nulo_y_conserva_el_costo(spark, dims):
    v1 = dict(schema_version=1, carbon_kg=None, genai_tokens=None)
    df = events(spark, [dict(event_id="e1", timestamp="2025-07-17T10:00:00Z", cost_usd_increment=2.0, **v1),
                        dict(event_id="e2", genai_tokens=1000.0, cost_usd_increment=3.0),
                        dict(event_id="e3", genai_tokens=500.0, cost_usd_increment=1.5),
                        dict(event_id="e4", service="compute", genai_tokens=None, cost_usd_increment=9.0),
                        dict(event_id="e5", cost_usd_increment=0.5, **v1)])
    valid, _ = T.conform_events(df, *dims)
    mart = T.build_genai_tokens_by_org_date(T.enrich_events(T.event_features(valid), *dims))
    out = {r.date: r for r in mart.collect()}
    assert len(out) == 2 # compute no entra al mart
    old = out[date(2025, 7, 17)]
    assert old.genai_tokens is None and old.genai_cost_usd == 2.0 and old.cost_per_1k_tokens_usd is None
    assert old.events == 1 and old.events_with_tokens == 0 and old.max_schema_version == 1
    new = out[date(2025, 7, 20)]
    assert new.genai_tokens == 1500 and new.genai_cost_usd == pytest.approx(5.0)
    # el costo por 1.000 tokens usa sólo los eventos con tokens: 4,5 USD / 1.500 tokens
    assert new.cost_with_tokens_usd == pytest.approx(4.5) and new.cost_per_1k_tokens_usd == pytest.approx(3.0)
    assert new.events == 3 and new.events_with_tokens == 2 and new.org_name == "Org A"
