"""Phase 2 BI serving layer: DuckDB IER mart -> Postgres schema inv_bi (built aside, swapped atomically).

fact_inventory_snapshot is published as a Postgres table PARTITIONED BY RANGE (snapshot_date), one partition per
snapshot month, so dashboard queries on recent months only touch recent partitions (partition pruning).
"""
import os
import time
import logging
import datetime as dt
from pathlib import Path

import duckdb

from ..config import DUCKDB_PATH, WORK_DIR
from ..db import pg_conn, pg_query, mart_lock
from .publish import PG_TYPE, BI_READER, ensure_ops as ensure_sdi_ops

log = logging.getLogger(__name__)
INV_SCHEMA = "inv_bi"

MED = """m.generic_name, m.brand_name, m.therapeutic_class, m.disease_category, m.cold_chain_flag, m.storage_condition"""
WH = """w.warehouse_name, coalesce(w.census_region, 'Unknown') AS region, w.warehouse_type, w.state_code"""

INV_BI_TABLES = {
    # warehouse x medicine x day with all dynamic metrics (main BI table)
    "inv_daily": f"""
        SELECT a.snapshot_date, date_trunc('month', a.snapshot_date)::DATE AS month_date, a.snapshot_month,
               a.warehouse_id, {WH}, a.medicine_id, {MED},
               a.lots, a.closing_packs, a.available_packs, a.reserved_packs, a.quarantine_packs, a.picked_packs,
               a.outflow_packs, a.received_packs, a.expired_packs, a.damaged_packs, a.bin_capacity_packs,
               a.closing_value_usd, a.exp_0_30_value_usd, a.exp_31_60_value_usd, a.exp_61_90_value_usd,
               a.exp_expired_value_usd, a.exp_0_30_packs, a.exp_31_60_packs, a.exp_61_90_packs, a.exp_expired_packs,
               a.min_days_to_expiry, a.weighted_days_to_expiry, a.stockout_lots, a.wms_fefo_picked_packs,
               a.fefo_picked_packs, a.avg_daily_outflow, least(a.days_of_cover, 999) AS days_of_cover,
               a.reorder_point_days, a.safety_stock_days, a.stock_risk_band,
               CASE a.stock_risk_band WHEN 'Stockout' THEN 1 WHEN 'High risk' THEN 2 WHEN 'Medium risk' THEN 3
                    WHEN 'Healthy' THEN 4 ELSE 5 END AS risk_order,
               a.overstock_flag, a.stockout_flag, a.refresh_tag
        FROM agg_inventory_daily a
        JOIN dim_warehouse w ON w.warehouse_id = a.warehouse_id
        JOIN dim_medicine m ON m.medicine_key = a.medicine_key_current""",
    # current position (latest snapshot day) per warehouse x medicine: the 'real-time' monitor
    "inv_position_latest": f"""
        SELECT a.snapshot_date, a.warehouse_id, {WH}, a.medicine_id, {MED},
               a.available_packs, a.closing_packs, a.bin_capacity_packs, a.closing_value_usd,
               round(a.avg_daily_outflow, 1) AS avg_daily_outflow, round(least(a.days_of_cover, 999), 1) AS days_of_cover,
               round(a.reorder_point_days, 1) AS reorder_point_days, a.safety_stock_days,
               round(a.closing_packs * 1.0 / nullif(a.bin_capacity_packs, 0), 3) AS bin_utilisation,
               a.stock_risk_band, a.min_days_to_expiry, 1000 - least(a.days_of_cover, 999) AS urgency, a.refresh_tag
        FROM agg_inventory_daily a
        JOIN dim_warehouse w ON w.warehouse_id = a.warehouse_id
        JOIN dim_medicine m ON m.medicine_key = a.medicine_key_current
        WHERE a.snapshot_date = (SELECT max(snapshot_date) FROM agg_inventory_daily)""",
    # month-end expiry exposure per lot bucket (near-expiry risk matrix), lot grain at the last day of each month
    "inv_expiry_monthly": f"""
        WITH me AS (SELECT snapshot_month, max(snapshot_date) d FROM fact_inventory_snapshot GROUP BY 1)
        SELECT date_trunc('month', f.snapshot_date)::DATE AS month_date, f.snapshot_date, f.snapshot_month,
               w.warehouse_id, {WH}, m.medicine_id, {MED}, ip.expiry_bucket,
               CASE ip.expiry_bucket WHEN 'Expired' THEN 0 WHEN '0-30 days' THEN 1 WHEN '31-60 days' THEN 2
                    WHEN '61-90 days' THEN 3 WHEN '91-180 days' THEN 4 ELSE 5 END AS bucket_order,
               count(*) AS lots, sum(f.closing_packs) AS packs, sum(f.closing_value_usd) AS value_usd,
               max(f.refresh_tag) AS refresh_tag
        FROM fact_inventory_snapshot f JOIN me ON me.snapshot_month = f.snapshot_month AND me.d = f.snapshot_date
        JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine m USING (medicine_key)
        JOIN dim_inventory_profile ip USING (inventory_profile_key)
        WHERE f.closing_packs > 0
        GROUP BY ALL""",
    # every lot in stock on the latest day with its remaining shelf life (shortest-dated first = action list)
    "inv_lots_at_risk": f"""
        SELECT f.snapshot_date, l.warehouse_lot_id, l.production_batch_id, w.warehouse_id, {WH}, m.medicine_id, {MED},
               l.batch_expiry_date, f.days_to_expiry, ip.expiry_bucket, ip.inventory_status, f.closing_packs,
               f.available_packs, round(f.closing_value_usd, 2) AS value_usd, z.storage_zone_id, z.zone_type
        FROM fact_inventory_snapshot f JOIN dim_lot l USING (lot_key) JOIN dim_warehouse w USING (warehouse_key)
        JOIN dim_medicine m USING (medicine_key) JOIN dim_inventory_profile ip USING (inventory_profile_key)
        JOIN dim_storage_zone z USING (zone_key)
        WHERE f.snapshot_date = (SELECT max(snapshot_date) FROM fact_inventory_snapshot) AND f.closing_packs > 0""",
    # FEFO per warehouse x zone type x month
    "inv_fefo_monthly": f"""
        SELECT date_trunc('month', f.snapshot_date)::DATE AS month_date, f.snapshot_month, w.warehouse_id, {WH},
               z.zone_type, z.storage_zone_id, m.therapeutic_class, m.disease_category, m.cold_chain_flag,
               sum(f.picked_packs) AS picked_packs, sum(f.picked_packs * f.fefo_compliant_flag) AS wms_fefo_packs,
               count(*) FILTER (WHERE f.picked_packs > 0) AS pick_lot_days,
               count(*) FILTER (WHERE f.picked_packs > 0 AND f.fefo_compliant_flag = 0) AS wms_fefo_breaches,
               avg(f.picking_accuracy_pct) AS picking_accuracy_pct, avg(f.dock_to_stock_hours) AS dock_to_stock_hours,
               sum(abs(f.cycle_count_variance_packs)) AS cycle_count_abs_variance, max(f.refresh_tag) AS refresh_tag
        FROM fact_inventory_snapshot f JOIN dim_warehouse w USING (warehouse_key)
        JOIN dim_storage_zone z USING (zone_key) JOIN dim_medicine m USING (medicine_key)
        GROUP BY ALL""",
    # strict FEFO (re-computed) per warehouse x month, from the aggregate
    "inv_fefo_strict_monthly": f"""
        SELECT date_trunc('month', a.snapshot_date)::DATE AS month_date, a.warehouse_id, {WH},
               sum(a.picked_packs) AS picked_packs, sum(a.fefo_picked_packs) AS fefo_picked_packs,
               sum(a.wms_fefo_picked_packs) AS wms_fefo_packs
        FROM agg_inventory_daily a JOIN dim_warehouse w ON w.warehouse_id = a.warehouse_id GROUP BY ALL""",
    # replenishment pipeline: production batches by release month
    "inv_production": f"""
        SELECT date_trunc('month', d.full_date)::DATE AS month_date, p.plant_id, coalesce(p.plant_name, p.plant_id) AS plant_name,
               m.medicine_id, {MED}, b.manufacturing_order_id, b.batch_status, b.quality_test_status,
               b.manufacturing_priority, b.demand_signal_source, b.delay_reason, b.deviation_flag,
               b.planned_packs, b.actual_packs, b.rejected_packs, b.released_packs, b.yield_pct, b.delay_days,
               b.order_to_release_days, b.planned_lead_time_days, b.downtime_hours, b.total_cost_usd,
               b.released_shelf_life_days, b.refresh_tag
        FROM fact_production_batch b JOIN dim_plant p USING (plant_key) JOIN dim_medicine m USING (medicine_key)
        JOIN dim_date d ON d.date_key = coalesce(b.release_date_key, b.order_date_key)""",
    # replenishment pipeline: plant -> warehouse shipments by delivery month
    "inv_shipments": f"""
        SELECT date_trunc('month', d.full_date)::DATE AS month_date, s.shipment_id, s.shipment_line_number,
               coalesce(p.plant_name, p.plant_id) AS plant_name, w.warehouse_id, {WH}, c.carrier_name, m.medicine_id, {MED},
               s.transport_mode, s.shipment_status, s.delivery_exception_reason, s.cold_chain_required,
               s.temperature_excursion, s.shipped_packs, s.received_packs, s.damaged_packs, s.short_packs,
               s.transit_hours, s.on_time_flag, s.in_full_flag, s.otif_flag, s.delay_days, s.freight_cost_usd,
               s.refresh_tag
        FROM fact_shipment_line s JOIN dim_plant p USING (plant_key) JOIN dim_warehouse w USING (warehouse_key)
        JOIN dim_carrier c USING (carrier_key) JOIN dim_medicine m USING (medicine_key)
        JOIN dim_date d ON d.date_key = coalesce(s.delivery_date_key, s.dispatch_date_key)""",
}
INV_STAR_TABLES = ["dim_warehouse", "dim_plant", "dim_carrier", "dim_storage_zone", "dim_lot", "dim_inventory_profile",
                   "fact_production_batch", "fact_shipment_line"]
PARTITIONED = "fact_inventory_snapshot"
INDEXES = {"inv_daily": ["snapshot_date", "warehouse_id", "medicine_id", "stock_risk_band"],
           "inv_expiry_monthly": ["month_date", "warehouse_id"], "inv_fefo_monthly": ["month_date", "warehouse_id"],
           PARTITIONED: ["snapshot_date", "warehouse_key"]}

OPS_DDL = """
CREATE TABLE IF NOT EXISTS ops.inv_bi_refresh_log (
    refresh_id BIGSERIAL PRIMARY KEY, published_at TIMESTAMPTZ NOT NULL DEFAULT now(), run_id TEXT, refresh_tag TEXT,
    data_as_of DATE, snapshot_rows BIGINT, snapshot_partitions INT, lots INT, production_orders INT,
    shipment_lines INT, tables_published INT, rows_published BIGINT, publish_seconds NUMERIC(10,2));
CREATE TABLE IF NOT EXISTS ops.inv_kpi_snapshot (
    snapshot_id BIGSERIAL PRIMARY KEY, snapshot_ts TIMESTAMPTZ NOT NULL DEFAULT now(), run_id TEXT, refresh_tag TEXT,
    dashboard TEXT, kpi_order INT, kpi_name TEXT, kpi_value DOUBLE PRECISION, unit TEXT);
"""

LATEST = "snapshot_date = (SELECT max(snapshot_date) FROM {s}.inv_daily)"
INV_KPIS = [
    ("INV-1 Stock", 1, "Warehouse x medicine positions at stockout (latest day)", "count",
     "SELECT count(*) FROM {s}.inv_position_latest WHERE stock_risk_band='Stockout'"),
    ("INV-1 Stock", 2, "Positions at high stockout risk (latest day)", "count",
     "SELECT count(*) FROM {s}.inv_position_latest WHERE stock_risk_band='High risk'"),
    ("INV-1 Stock", 3, "Positions overstocked (latest day)", "count",
     "SELECT count(*) FROM {s}.inv_position_latest WHERE stock_risk_band='Overstock'"),
    ("INV-1 Stock", 4, "Stock on hand value USD (latest day)", "USD",
     "SELECT sum(closing_value_usd) FROM {s}.inv_position_latest"),
    ("INV-1 Stock", 5, "Median days of cover (latest day)", "days",
     "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY days_of_cover) FROM {s}.inv_position_latest WHERE available_packs > 0"),
    ("INV-1 Stock", 6, "Stockout days % (all history)", "%",
     "SELECT 100.0*sum(stockout_flag)/count(*) FROM {s}.inv_daily"),
    ("INV-2 Expiry", 10, "Value expiring within 90 days USD (latest month-end)", "USD",
     "SELECT coalesce(sum(value_usd),0) FROM {s}.inv_expiry_monthly WHERE bucket_order BETWEEN 1 AND 3 "
     "AND month_date = (SELECT max(month_date) FROM {s}.inv_expiry_monthly)"),
    ("INV-2 Expiry", 11, "Peak 90-day at-risk value USD (any month-end)", "USD",
     "SELECT max(v) FROM (SELECT sum(value_usd) v FROM {s}.inv_expiry_monthly WHERE bucket_order BETWEEN 1 AND 3 GROUP BY month_date) x"),
    ("INV-2 Expiry", 12, "Expired packs written off (all history)", "packs", "SELECT sum(expired_packs) FROM {s}.inv_daily"),
    ("INV-2 Expiry", 13, "Lots expiring within 12 months (latest day)", "count",
     "SELECT count(*) FROM {s}.inv_lots_at_risk WHERE days_to_expiry <= 365"),
    ("INV-2 Expiry", 14, "Shortest remaining shelf life in stock (days)", "days", "SELECT min(days_to_expiry) FROM {s}.inv_lots_at_risk"),
    ("INV-3 FEFO", 20, "FEFO compliance % (WMS-reported)", "%",
     "SELECT 100.0*sum(wms_fefo_packs)/nullif(sum(picked_packs),0) FROM {s}.inv_fefo_strict_monthly"),
    ("INV-3 FEFO", 21, "FEFO compliance % (strict, re-computed)", "%",
     "SELECT 100.0*sum(fefo_picked_packs)/nullif(sum(picked_packs),0) FROM {s}.inv_fefo_strict_monthly"),
    ("INV-3 FEFO", 22, "Lowest warehouse strict FEFO %", "%",
     "SELECT min(v) FROM (SELECT 100.0*sum(fefo_picked_packs)/nullif(sum(picked_packs),0) v FROM {s}.inv_fefo_strict_monthly GROUP BY warehouse_id) x"),
    ("INV-4 Replenishment", 30, "Shipment OTIF %", "%", "SELECT 100.0*avg(otif_flag) FROM {s}.inv_shipments"),
    ("INV-4 Replenishment", 31, "Average order-to-release days", "days", "SELECT avg(order_to_release_days) FROM {s}.inv_production"),
    ("INV-4 Replenishment", 32, "Production yield %", "%",
     "SELECT 100.0*sum(released_packs)/nullif(sum(actual_packs),0) FROM {s}.inv_production"),
    ("Refresh", 40, "Inventory snapshot rows in mart", "rows", "SELECT count(*) FROM {s}.fact_inventory_snapshot"),
    ("Refresh", 41, "Snapshot partitions (months)", "count",
     "SELECT count(*) FROM pg_inherits i JOIN pg_class p ON p.oid=i.inhparent JOIN pg_namespace n ON n.oid=p.relnamespace "
     "WHERE p.relname='fact_inventory_snapshot' AND n.nspname='{s}'"),
    ("Refresh", 42, "Production orders in mart", "rows", "SELECT count(*) FROM {s}.fact_production_batch"),
    ("Refresh", 43, "Shipment lines in mart", "rows", "SELECT count(*) FROM {s}.fact_shipment_line"),
]


def _pg_columns(con, sql):
    return [(name, PG_TYPE.get(str(typ).split("(")[0].upper(), "NUMERIC" if str(typ).upper().startswith("DECIMAL") else "TEXT"))
            for name, typ, *_ in con.execute(f"DESCRIBE ({sql})").fetchall()]


def ensure_ops():
    ensure_sdi_ops()                    # bi_reader role + shared ops tables
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(OPS_DDL)


def publish(run_id: str = None, refresh_tag: str = None) -> dict:
    run_id = run_id or f"INVBI-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    ensure_ops()
    t_all = time.perf_counter()
    stage = Path(WORK_DIR) / f"invbi_{run_id.replace(':', '_').replace('+', '_')}"
    stage.mkdir(parents=True, exist_ok=True)
    plan = [(t, f"SELECT * FROM {t}") for t in INV_STAR_TABLES] + list(INV_BI_TABLES.items()) + \
           [(PARTITIONED, f"SELECT * EXCLUDE (snapshot_month) FROM {PARTITIONED}")]
    specs = {}
    with mart_lock():
        con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        for name, sql in plan:
            t0 = time.perf_counter()
            cols = _pg_columns(con, sql)
            f = stage / f"{name}.csv"
            con.execute(f"COPY ({sql}) TO '{f}' (HEADER, DELIMITER ',', NULLSTR '\\N')")
            specs[name] = (cols, f, time.perf_counter() - t0)
        tag = con.execute("""SELECT refresh_tag FROM (SELECT DISTINCT refresh_tag FROM fact_inventory_snapshot) t
                             WHERE refresh_tag IS NOT NULL
                             ORDER BY CASE WHEN refresh_tag='BASE' THEN 0 ELSE coalesce(TRY_CAST(regexp_extract(refresh_tag,
                                      '[0-9]+') AS INTEGER), 0) END DESC LIMIT 1""").fetchone()[0]
        if refresh_tag and refresh_tag != tag:
            log.warning("trigger said refresh_tag=%s but the newest inventory data is %s - using %s", refresh_tag, tag, tag)
        as_of, n_snap, n_lots = con.execute("SELECT max(snapshot_date), count(*), count(DISTINCT lot_key) "
                                            "FROM fact_inventory_snapshot").fetchone()
        months = [r[0] for r in con.execute("SELECT DISTINCT snapshot_month FROM fact_inventory_snapshot ORDER BY 1").fetchall()]
        n_po = con.execute("SELECT count(*) FROM fact_production_batch").fetchone()[0]
        n_sh = con.execute("SELECT count(*) FROM fact_shipment_line").fetchone()[0]
        con.close()
    new = f"{INV_SCHEMA}_new"
    total = 0
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {new} CASCADE; CREATE SCHEMA {new}")
        for name, (cols, f, extract_s) in specs.items():
            t0 = time.perf_counter()
            coldef = ", ".join(f"{n} {t}" for n, t in cols)
            if name == PARTITIONED:        # declarative range partitioning: one partition per snapshot month
                cur.execute(f"CREATE TABLE {new}.{name} ({coldef}) PARTITION BY RANGE (snapshot_date)")
                for mo in months:
                    lo = dt.date.fromisoformat(f"{mo}-01")
                    hi = (lo.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
                    cur.execute(f"CREATE TABLE {new}.{name}_{mo.replace('-', '_')} PARTITION OF {new}.{name} "
                                f"FOR VALUES FROM ('{lo}') TO ('{hi}')")
            else:
                cur.execute(f"CREATE TABLE {new}.{name} ({coldef})")
            with open(f) as fh:
                cur.copy_expert(f"COPY {new}.{name} FROM STDIN WITH (FORMAT csv, HEADER, NULL '\\N')", fh)
            cur.execute(f"SELECT count(*) FROM {new}.{name}")
            n = cur.fetchone()[0]
            total += n
            for col in INDEXES.get(name, []):
                cur.execute(f"CREATE INDEX ON {new}.{name} ({col})")
            cur.execute("INSERT INTO ops.bi_publish_log (run_id, table_name, row_count, seconds) VALUES (%s,%s,%s,%s)",
                        (run_id, f"{INV_SCHEMA}.{name}", n, round(extract_s + time.perf_counter() - t0, 3)))
            os.remove(f)
        cur.execute(f"""CREATE VIEW {new}.inv_refresh_history AS
            SELECT refresh_id, published_at, refresh_tag, data_as_of, snapshot_rows, snapshot_partitions, lots,
                   production_orders, shipment_lines, rows_published, publish_seconds, publishes
            FROM (SELECT *, count(*) OVER (PARTITION BY refresh_tag) publishes,
                         row_number() OVER (PARTITION BY refresh_tag ORDER BY published_at DESC) rn
                  FROM ops.inv_bi_refresh_log) t WHERE rn = 1""")
        cur.execute(f"""CREATE VIEW {new}.inv_kpi_history AS
            SELECT DISTINCT ON (refresh_tag, kpi_name) refresh_tag, dashboard, kpi_order, kpi_name, kpi_value, unit, snapshot_ts
            FROM ops.inv_kpi_snapshot ORDER BY refresh_tag, kpi_name, snapshot_ts DESC""")
        cur.execute(f"""CREATE VIEW {new}.inv_partitions AS
            SELECT c.relname AS partition_name, pg_get_expr(c.relpartbound, c.oid) AS bounds,
                   pg_total_relation_size(c.oid) AS bytes, c.reltuples::bigint AS est_rows
            FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent
            JOIN pg_namespace n ON n.oid = p.relnamespace
            WHERE p.relname = '{PARTITIONED}' AND n.nspname = '{INV_SCHEMA}'""")
        cur.execute("ANALYZE")
        cur.execute(f"DROP SCHEMA IF EXISTS {INV_SCHEMA}_old CASCADE")
        cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (INV_SCHEMA,))
        if cur.fetchone():
            cur.execute(f"ALTER SCHEMA {INV_SCHEMA} RENAME TO {INV_SCHEMA}_old")
        cur.execute(f"ALTER SCHEMA {new} RENAME TO {INV_SCHEMA}")
        cur.execute(f"DROP SCHEMA IF EXISTS {INV_SCHEMA}_old CASCADE")
        cur.execute(f"GRANT USAGE ON SCHEMA {INV_SCHEMA} TO {BI_READER}")
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {INV_SCHEMA} TO {BI_READER}")
        cur.execute(f"GRANT USAGE ON SCHEMA ops TO {BI_READER}")
        cur.execute(f"GRANT SELECT ON ops.inv_bi_refresh_log, ops.inv_kpi_snapshot TO {BI_READER}")
        secs = round(time.perf_counter() - t_all, 2)
        cur.execute("""INSERT INTO ops.inv_bi_refresh_log (run_id, refresh_tag, data_as_of, snapshot_rows, snapshot_partitions,
                       lots, production_orders, shipment_lines, tables_published, rows_published, publish_seconds)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id, tag, as_of, n_snap, len(months), n_lots, n_po, n_sh, len(specs), total, secs))
    try:
        stage.rmdir()
    except OSError:
        pass
    return {"run_id": run_id, "refresh_tag": tag, "data_as_of": str(as_of), "tables": len(specs), "rows": total,
            "partitions": len(months), "seconds": secs}


def snapshot_kpis(run_id: str = None, refresh_tag: str = None) -> dict:
    ensure_ops()
    if refresh_tag is None:
        refresh_tag = pg_query("SELECT refresh_tag FROM ops.inv_bi_refresh_log ORDER BY refresh_id DESC LIMIT 1")[0][0]
    out = {}
    with pg_conn() as c, c.cursor() as cur:
        for dash, order, name, unit, sql in INV_KPIS:
            cur.execute(sql.format(s=INV_SCHEMA))
            v = cur.fetchone()[0]
            v = float(v) if v is not None else None
            out[name] = v
            cur.execute("""INSERT INTO ops.inv_kpi_snapshot (run_id, refresh_tag, dashboard, kpi_order, kpi_name, kpi_value,
                           unit) VALUES (%s,%s,%s,%s,%s,%s,%s)""", (run_id, refresh_tag, dash, order, name, v, unit))
    return out


if __name__ == "__main__":
    print(publish())
    print(snapshot_kpis())
