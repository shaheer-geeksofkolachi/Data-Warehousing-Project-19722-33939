"""Phase 3 query layer: cold-chain questions benchmarked across tiers, timed into ops.query_log (caller tcp_benchmark).

Tiers (same answer from each, verified by a result-equivalence check):
  oltp_staging        Postgres staging sensor log (raw, no model)
  star_schema         DuckDB fact_sensor_reading (reading grain) + dims
  hourly_aggregate    DuckDB fact_thermal_exposure_hourly (pre-aggregated by the micro-batch DAG)
  lake_parquet_pruned Hive-partitioned Parquet of the readings, filtered on event_month (partition pruning)
"""
import time
import datetime as dt

import duckdb
import psycopg2.extras

from ..config import DUCKDB_PATH
from ..db import pg_conn, mart_lock
from ..warehouse.telemetry import SENSOR_PARQUET

PQ = f"read_parquet('{SENSOR_PARQUET}/*/data.parquet', hive_partitioning = true)"
MKT = "10000 / -ln({s} / {n}) - 273.15"
QUERIES = [
    dict(id="TQ1", q="Temperature breach readings per warehouse in the latest month",
         oltp_staging="""SELECT warehouse_id, count(*) FROM (SELECT DISTINCT ON (sensor_reading_id) * FROM staging.stg_iot_streaming_data
                         WHERE asset_type='WarehouseZone' AND to_char(event_timestamp_utc AT TIME ZONE 'UTC','YYYY-MM') = '{m}') s
                         WHERE temperature_breach_flag='Y' AND reading_quality='Valid' GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT w.warehouse_id, count(*) FROM fact_sensor_reading f JOIN dim_warehouse w USING (warehouse_key)
                        WHERE f.event_month = '{m}' AND f.temp_breach_flag = 1 AND f.valid_flag = 1 GROUP BY 1 ORDER BY 1""",
         hourly_aggregate="""SELECT w.warehouse_id, sum(h.temp_breach_readings) FROM fact_thermal_exposure_hourly h
                             JOIN dim_warehouse w USING (warehouse_key) WHERE h.event_month = '{m}' GROUP BY 1
                             HAVING sum(h.temp_breach_readings) > 0 ORDER BY 1""",
         lake_parquet_pruned="""SELECT w.warehouse_id, count(*) FROM {pq} f JOIN dim_warehouse w USING (warehouse_key)
                                WHERE f.event_month = '{m}' AND f.temp_breach_flag = 1 AND f.valid_flag = 1 GROUP BY 1 ORDER BY 1"""),
    dict(id="TQ2", q="Mean kinetic temperature (MKT) per cold room over the last 3 months",
         star_schema=f"""SELECT z.storage_zone_id, round({MKT.format(s='sum(exp(-10000/(f.temperature_c+273.15)))', n='count(*)')}, 2)
                        FROM fact_sensor_reading f JOIN dim_storage_zone z USING (zone_key)
                        WHERE f.event_month >= '{{m3}}' AND f.valid_flag = 1 AND z.storage_condition = '2-8 C' GROUP BY 1 ORDER BY 1""",
         hourly_aggregate=f"""SELECT z.storage_zone_id, round({MKT.format(s='sum(h.arrhenius_sum)', n='sum(h.valid_readings)')}, 2)
                             FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key)
                             WHERE h.event_month >= '{{m3}}' AND z.storage_condition = '2-8 C' GROUP BY 1 ORDER BY 1""",
         lake_parquet_pruned=f"""SELECT z.storage_zone_id, round({MKT.format(s='sum(exp(-10000/(f.temperature_c+273.15)))', n='count(*)')}, 2)
                                FROM {{pq}} f JOIN dim_storage_zone z USING (zone_key)
                                WHERE f.event_month >= '{{m3}}' AND f.valid_flag = 1 AND z.storage_condition = '2-8 C' GROUP BY 1 ORDER BY 1"""),
    dict(id="TQ3", q="Minutes out of range per zone per day (last 30 days of data)",
         star_schema="""WITH iv AS (SELECT device_key, any_value(sampling_interval_min) iv FROM fact_thermal_exposure_hourly GROUP BY 1)
                        SELECT z.storage_zone_id, CAST(f.event_ts_utc AS DATE) d, sum(f.temp_breach_flag * f.valid_flag) * least(any_value(iv.iv), 60)
                        FROM fact_sensor_reading f JOIN dim_storage_zone z USING (zone_key) JOIN iv USING (device_key)
                        WHERE f.event_ts_utc >= TIMESTAMP '{d}' - INTERVAL 30 DAY GROUP BY 1, 2
                        HAVING sum(f.temp_breach_flag * f.valid_flag) > 0 ORDER BY 1, 2""",
         hourly_aggregate="""SELECT z.storage_zone_id, CAST(h.event_hour_utc AS DATE) d, sum(h.minutes_out_of_range)
                             FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key)
                             WHERE h.event_hour_utc >= TIMESTAMP '{d}' - INTERVAL 30 DAY GROUP BY 1, 2
                             HAVING sum(h.temp_breach_readings) > 0 ORDER BY 1, 2"""),
    dict(id="TQ4", q="Shock events per carrier (in-transit loggers, all history)",
         oltp_staging="""SELECT d.carrier_id, count(*) FROM (SELECT DISTINCT ON (sensor_reading_id) * FROM staging.stg_iot_streaming_data
                         WHERE asset_type='Shipment' AND shock_g > 2.5) s
                         JOIN (SELECT DISTINCT shipment_id, carrier_id FROM staging.stg_manufacturer_delivery_data) d USING (shipment_id)
                         GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT c.carrier_id, count(*) FROM fact_sensor_reading f JOIN dim_carrier c USING (carrier_key)
                        WHERE f.shock_flag = 1 GROUP BY 1 ORDER BY 1""",
         hourly_aggregate="""SELECT c.carrier_id, sum(h.shock_events) FROM fact_thermal_exposure_hourly h JOIN dim_carrier c USING (carrier_key)
                             GROUP BY 1 HAVING sum(h.shock_events) > 0 ORDER BY 1"""),
    dict(id="TQ5", q="Carrier OTIF % and freight cost per pack",
         oltp_staging="""SELECT carrier_id, round(100.0*avg(CASE WHEN otif_flag='Y' THEN 1 ELSE 0 END), 2),
                         round((sum(freight_cost_usd)/nullif(sum(shipped_quantity_packs),0))::numeric, 4)
                         FROM (SELECT DISTINCT ON (shipment_id, shipment_line_number) * FROM staging.stg_manufacturer_delivery_data) s
                         GROUP BY 1 ORDER BY 1""",
         star_schema="""SELECT c.carrier_id, round(100.0*avg(s.otif_flag), 2), round(sum(s.freight_cost_usd)/nullif(sum(s.shipped_packs),0), 4)
                        FROM fact_shipment_line s JOIN dim_carrier c USING (carrier_key) GROUP BY 1 ORDER BY 1"""),
    dict(id="TQ6", q="Batches by integrity status and release decision",
         star_schema="""SELECT integrity_status, release_decision, count(*) FROM fact_batch_integrity GROUP BY 1, 2 ORDER BY 1, 2"""),
]
TIERS = ["oltp_staging", "star_schema", "hourly_aggregate", "lake_parquet_pruned"]


def _params(con):
    d = con.execute("SELECT max(event_ts_utc) FROM fact_sensor_reading").fetchone()[0]
    m3 = (d.replace(day=1) - dt.timedelta(days=62)).replace(day=1)
    return {"d": d.strftime("%Y-%m-%d %H:%M:%S"), "m": d.strftime("%Y-%m"), "m3": m3.strftime("%Y-%m"), "pq": PQ}


def _norm(rows):
    out = []
    for r in rows:
        out.append(tuple(round(float(v), 1) if isinstance(v, (int, float)) or hasattr(v, "as_integer_ratio") else str(v)
                         for v in r))
    return out


def benchmark(run_id=None, refresh_tag=None, repeats=3, caller="tcp_benchmark"):
    run_id = run_id or f"TQ-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    if not DUCKDB_PATH.exists():
        return {"executions": 0}
    log, results = [], {}
    with mart_lock():
        duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        duck.execute("SET TimeZone = 'UTC'")
        if duck.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='fact_sensor_reading'").fetchone()[0] == 0 \
                or duck.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0] == 0:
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
    eq = {}
    for q in QUERIES:
        ref = results.get((q["id"], "star_schema"))
        for tier in TIERS:
            if tier != "star_schema" and (q["id"], tier) in results:
                o = results[(q["id"], tier)]
                eq[f"{q['id']}/{tier}"] = len(ref) == len(o) and all(
                    all(a == b or (isinstance(a, float) and abs(a - b) <= max(0.11, abs(b) * 0.001)) for a, b in zip(r1, r2))
                    for r1, r2 in zip(ref, o))
    with pg_conn() as c, c.cursor() as cur:
        psycopg2.extras.execute_values(cur, """INSERT INTO ops.query_log (executed_at, run_id, refresh_tag, caller, query_id,
            widget_name, business_question, tier, engine, exec_ms, rows_returned, status, error_message) VALUES %s""", log)
    return {"executions": len(log), "equivalence": eq, "failed": [f"{r[4]}/{r[5]}" for r in log if r[11] == "FAILED"]}


if __name__ == "__main__":
    import json
    print(json.dumps(benchmark(), indent=1, default=str))
