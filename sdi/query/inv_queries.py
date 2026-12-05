"""Phase 2 query layer: inventory business questions benchmarked across 4 tiers, timed into ops.query_log.

Tiers (same answer from each, verified by a result-equivalence check):
  oltp_staging      Postgres staging tables (no model, no partitions)
  star_schema       DuckDB IER star schema (fact_inventory_snapshot + dims / accumulating facts)
  lake_parquet_full Hive-partitioned Parquet copy of the snapshot fact, reading every partition
  lake_parquet_pruned  same Parquet, filtered on snapshot_month -> DuckDB opens only the needed partition(s)
"""
import time
import datetime as dt

import duckdb
import psycopg2.extras

from ..config import DUCKDB_PATH
from ..db import pg_conn, mart_lock
from ..warehouse.inventory import SNAP_PARQUET

PQ = f"read_parquet('{SNAP_PARQUET}/*/data.parquet', hive_partitioning = true)"
# {d} = latest snapshot date, {m} = its month 'YYYY-MM', {m6} = first month of the last 6 months
QUERIES = [
    dict(id="IQ1", q="Stock on hand by warehouse on the latest snapshot day (packs)",
         oltp_staging="""SELECT warehouse_id, sum(closing_quantity_packs) FROM (SELECT DISTINCT ON (inventory_snapshot_id) *
                         FROM staging.stg_warehouse_data WHERE snapshot_date = DATE '{d}') s GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT w.warehouse_id, sum(f.closing_packs) FROM fact_inventory_snapshot f JOIN dim_warehouse w
                        USING (warehouse_key) WHERE f.snapshot_date = DATE '{d}' GROUP BY 1 ORDER BY 1""",
         lake_parquet_full="""SELECT w.warehouse_id, sum(f.closing_packs) FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                              WHERE f.snapshot_date = DATE '{d}' GROUP BY 1 ORDER BY 1""",
         lake_parquet_pruned="""SELECT w.warehouse_id, sum(f.closing_packs) FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                                WHERE f.snapshot_month = '{m}' AND f.snapshot_date = DATE '{d}' GROUP BY 1 ORDER BY 1"""),
    dict(id="IQ2", q="FEFO compliance % (WMS) per warehouse in the latest month",
         oltp_staging="""SELECT warehouse_id, round(100.0*sum(CASE WHEN fefo_compliance_flag='Y' THEN picked_quantity_packs ELSE 0 END)
                         / nullif(sum(picked_quantity_packs),0), 2) FROM (SELECT DISTINCT ON (inventory_snapshot_id) *
                         FROM staging.stg_warehouse_data WHERE to_char(snapshot_date,'YYYY-MM') = '{m}') s GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT w.warehouse_id, round(100.0*sum(f.picked_packs*f.fefo_compliant_flag)/nullif(sum(f.picked_packs),0), 2)
                        FROM fact_inventory_snapshot f JOIN dim_warehouse w USING (warehouse_key)
                        WHERE f.snapshot_month = '{m}' GROUP BY 1 ORDER BY 1""",
         lake_parquet_full="""SELECT w.warehouse_id, round(100.0*sum(f.picked_packs*f.fefo_compliant_flag)/nullif(sum(f.picked_packs),0), 2)
                              FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                              WHERE strftime(f.snapshot_date, '%Y-%m') = '{m}' GROUP BY 1 ORDER BY 1""",
         lake_parquet_pruned="""SELECT w.warehouse_id, round(100.0*sum(f.picked_packs*f.fefo_compliant_flag)/nullif(sum(f.picked_packs),0), 2)
                                FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                                WHERE f.snapshot_month = '{m}' GROUP BY 1 ORDER BY 1"""),
    dict(id="IQ3", q="Stock value expiring within 90 days at each of the last 6 month-ends (USD)",
         oltp_staging="""WITH s AS (SELECT DISTINCT ON (inventory_snapshot_id) * FROM staging.stg_warehouse_data
                                    WHERE snapshot_date >= DATE '{m6}-01'),
                         me AS (SELECT to_char(snapshot_date,'YYYY-MM') mo, max(snapshot_date) d FROM s GROUP BY 1),
                         p AS (SELECT DISTINCT ON (medicine_id) medicine_id, wholesale_price_usd FROM staging.stg_master_data
                               ORDER BY medicine_id, _stg_id DESC)
                         SELECT me.mo, round(sum(s.closing_quantity_packs * p.wholesale_price_usd)::numeric, 0)
                         FROM s JOIN me ON me.d = s.snapshot_date JOIN p USING (medicine_id)
                         WHERE s.batch_expiry_date - s.snapshot_date BETWEEN 1 AND 90 GROUP BY 1 ORDER BY 1""",
         star_schema="""WITH me AS (SELECT snapshot_month mo, max(snapshot_date) d FROM fact_inventory_snapshot
                                    WHERE snapshot_month >= '{m6}' GROUP BY 1)
                        SELECT me.mo, round(sum(f.closing_packs * cur.wholesale_price_usd), 0)
                        FROM fact_inventory_snapshot f JOIN me ON me.d = f.snapshot_date
                        JOIN dim_medicine m USING (medicine_key)
                        JOIN dim_medicine cur ON cur.medicine_id = m.medicine_id AND cur.is_current
                        WHERE f.days_to_expiry BETWEEN 1 AND 90 GROUP BY 1 ORDER BY 1""",
         lake_parquet_full="""WITH f AS (SELECT * FROM {pq}),
                              me AS (SELECT strftime(snapshot_date,'%Y-%m') mo, max(snapshot_date) d FROM f
                                     WHERE snapshot_date >= DATE '{m6}-01' GROUP BY 1)
                              SELECT me.mo, round(sum(f.closing_packs * cur.wholesale_price_usd), 0)
                              FROM f JOIN me ON me.d = f.snapshot_date JOIN dim_medicine m USING (medicine_key)
                              JOIN dim_medicine cur ON cur.medicine_id = m.medicine_id AND cur.is_current
                              WHERE f.days_to_expiry BETWEEN 1 AND 90 GROUP BY 1 ORDER BY 1""",
         lake_parquet_pruned="""WITH f AS (SELECT * FROM {pq} WHERE snapshot_month >= '{m6}'),
                                me AS (SELECT snapshot_month mo, max(snapshot_date) d FROM f GROUP BY 1)
                                SELECT me.mo, round(sum(f.closing_packs * cur.wholesale_price_usd), 0)
                                FROM f JOIN me ON me.d = f.snapshot_date JOIN dim_medicine m USING (medicine_key)
                                JOIN dim_medicine cur ON cur.medicine_id = m.medicine_id AND cur.is_current
                                WHERE f.days_to_expiry BETWEEN 1 AND 90 GROUP BY 1 ORDER BY 1"""),
    dict(id="IQ4", q="Stockout lot-days per warehouse in the last 6 months",
         oltp_staging="""SELECT warehouse_id, count(*) FROM (SELECT DISTINCT ON (inventory_snapshot_id) * FROM staging.stg_warehouse_data
                         WHERE snapshot_date >= DATE '{m6}-01') s WHERE stockout_flag = 'Y' GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT w.warehouse_id, count(*) FROM fact_inventory_snapshot f JOIN dim_warehouse w USING (warehouse_key)
                        WHERE f.snapshot_month >= '{m6}' AND f.stockout_flag = 1 GROUP BY 1 ORDER BY 1""",
         lake_parquet_full="""SELECT w.warehouse_id, count(*) FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                              WHERE f.snapshot_date >= DATE '{m6}-01' AND f.stockout_flag = 1 GROUP BY 1 ORDER BY 1""",
         lake_parquet_pruned="""SELECT w.warehouse_id, count(*) FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                                WHERE f.snapshot_month >= '{m6}' AND f.stockout_flag = 1 GROUP BY 1 ORDER BY 1"""),
    dict(id="IQ5", q="Shipment OTIF % by carrier (all history)",
         oltp_staging="""SELECT carrier_id, round(100.0*avg(CASE WHEN otif_flag='Y' THEN 1 ELSE 0 END), 2) FROM
                         (SELECT DISTINCT ON (shipment_id, shipment_line_number) * FROM staging.stg_manufacturer_delivery_data) s
                         GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT c.carrier_id, round(100.0*avg(s.otif_flag), 2) FROM fact_shipment_line s JOIN dim_carrier c
                        USING (carrier_key) GROUP BY 1 ORDER BY 1"""),
    dict(id="IQ6", q="Release yield % and order-to-release days by plant",
         oltp_staging="""SELECT plant_id, round(100.0*sum(released_quantity_packs)/nullif(sum(actual_quantity_packs),0), 2),
                         round(avg(batch_release_date - order_date)::numeric, 2) FROM
                         (SELECT DISTINCT ON (manufacturing_order_id) * FROM staging.stg_manufacturing_data) s GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT p.plant_id, round(100.0*sum(b.released_packs)/nullif(sum(b.actual_packs),0), 2),
                        round(avg(b.order_to_release_days), 2) FROM fact_production_batch b JOIN dim_plant p USING (plant_key)
                        GROUP BY 1 ORDER BY 1"""),
    dict(id="IQ7", q="Positions at stockout or high risk on the latest day (days of cover < reorder point)",
         star_schema="""SELECT warehouse_id, count(*) FROM agg_inventory_daily WHERE snapshot_date = DATE '{d}'
                        AND stock_risk_band IN ('Stockout', 'High risk') GROUP BY 1 ORDER BY 1"""),
]
TIERS = ["oltp_staging", "star_schema", "lake_parquet_full", "lake_parquet_pruned"]


def _params(con):
    d = con.execute("SELECT max(snapshot_date) FROM fact_inventory_snapshot").fetchone()[0]
    m6 = (d.replace(day=1) - dt.timedelta(days=150)).replace(day=1)
    return {"d": d.isoformat(), "m": d.strftime("%Y-%m"), "m6": m6.strftime("%Y-%m"), "pq": PQ}


def _norm(rows):
    return [tuple(round(float(v), 1) if isinstance(v, (int, float)) or hasattr(v, "as_integer_ratio") else str(v)
                  for v in r) for r in rows]


def benchmark(run_id=None, refresh_tag=None, repeats=3, caller="inv_benchmark"):
    run_id = run_id or f"IQ-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    if not DUCKDB_PATH.exists():
        return {"executions": 0}
    log, results = [], {}
    with mart_lock():
        duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        if duck.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='fact_inventory_snapshot'").fetchone()[0] == 0:
            duck.close()
            return {"executions": 0}
        p = _params(duck)
        with pg_conn() as pg, pg.cursor() as cur:
            for q in QUERIES:
                for tier in TIERS:
                    if tier not in q:
                        continue
                    sql = q[tier].format(**p)
                    for i in range(repeats):
                        started = dt.datetime.now(dt.timezone.utc)
                        t0 = time.perf_counter()
                        err, rows = None, []
                        try:
                            if tier == "oltp_staging":
                                cur.execute(sql)
                                rows = cur.fetchall()
                            else:
                                rows = duck.execute(sql).fetchall()
                        except Exception as e:
                            err = str(e)[:500]
                            pg.rollback()
                        ms = (time.perf_counter() - t0) * 1000
                        log.append((started, run_id, refresh_tag, caller, q["id"], tier, q["q"], tier,
                                    "postgres" if tier == "oltp_staging" else "duckdb", round(ms, 3), len(rows),
                                    "FAILED" if err else "SUCCESS", err))
                        if i == 0:
                            results[(q["id"], tier)] = _norm(rows)
        duck.close()
    equivalence = {}
    for q in QUERIES:
        ref = results.get((q["id"], "star_schema"))
        for tier in TIERS:
            if tier != "star_schema" and (q["id"], tier) in results:
                other = results[(q["id"], tier)]
                equivalence[f"{q['id']}/{tier}"] = len(ref) == len(other) and all(
                    all(a == b or (isinstance(a, float) and abs(a - b) <= max(1.0, abs(b) * 0.001)) for a, b in zip(r1, r2))
                    for r1, r2 in zip(ref, other))
    with pg_conn() as c, c.cursor() as cur:
        psycopg2.extras.execute_values(cur, """INSERT INTO ops.query_log (executed_at, run_id, refresh_tag, caller, query_id,
            widget_name, business_question, tier, engine, exec_ms, rows_returned, status, error_message) VALUES %s""", log)
    return {"executions": len(log), "equivalence": equivalence,
            "failed": [f"{r[4]}/{r[5]}" for r in log if r[11] == "FAILED"]}


if __name__ == "__main__":
    import json
    print(json.dumps(benchmark(), indent=1, default=str))
