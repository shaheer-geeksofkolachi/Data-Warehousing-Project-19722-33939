"""Phase 3 - End-to-End Traceability & Cold Chain Performance (TCP) mart: IoT staging -> DuckDB.

Tasks (dags/tcp_03_telemetry_microbatch.py, every 2 minutes; each under the cross-process mart lock):
  init_telemetry_mart         DDL (idempotent) + ops tables
  extract_telemetry_delta     staging sensor readings above the TCP watermark -> Parquet hand-off
  load_telemetry_dimensions   dim_device, dim_vehicle (transport unit = carrier x mode x seal)
  validate_sensor_ranges      DYNAMIC RANGE VALIDATION: allowed limits from the medicine on the shipment / the zone's
                              storage condition; breach, deviation, limit-mismatch and validity flags -> ops log
  load_sensor_readings        fact_sensor_reading (insert-or-ignore) + Parquet partition per event month touched
  build_thermal_exposure      fact_thermal_exposure_hourly for every device-hour touched (minutes out of range,
                              degree-minutes, MKT Arrhenius sums)
  detect_excursions           fact_excursion + bridge_excursion_lot for the devices touched (gaps-and-islands)
  build_batch_integrity       fact_batch_integrity: batch -> shipments -> transit telemetry -> lots -> zone excursions
  reconcile_telemetry         staging vs mart checks; the TCP watermark advances only if all pass
"""
import json
import time
import datetime as dt

from ..config import PROJECT_ROOT, WORK_DIR, PARQUET_DIR
from ..db import pg_conn, pg_query, duck_conn, mart_lock
from ..sources import SOURCES
from .transform import log_step, locked, snake

STG = "stg_iot_streaming_data"
SENSOR_PARQUET = PARQUET_DIR / "fact_sensor_reading"
SHOCK_G = 2.5
MKT_DH_R = 10000.0
GAP_FACTOR = 4                 # a gap longer than 4 sampling intervals closes an excursion
OPS_DDL = f"""
CREATE TABLE IF NOT EXISTS ops.tcp_watermark (staging_table TEXT PRIMARY KEY, last_stg_id BIGINT NOT NULL DEFAULT 0,
                                              updated_at TIMESTAMPTZ DEFAULT now());
INSERT INTO ops.tcp_watermark (staging_table) VALUES ('{STG}') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS ops.tcp_validation_log (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, refresh_tag TEXT, logged_at TIMESTAMPTZ DEFAULT now(), readings BIGINT,
    valid_readings BIGINT, invalid_readings BIGINT, dyn_temp_breaches BIGINT, src_temp_breaches BIGINT,
    breach_agreement BIGINT, dyn_humidity_breaches BIGINT, shock_events BIGINT, limit_mismatches BIGINT,
    late_arrivals BIGINT, avg_latency_s NUMERIC, seconds NUMERIC);
CREATE TABLE IF NOT EXISTS ops.tcp_partition_log (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, refresh_tag TEXT, partition_month TEXT, rows_inserted BIGINT,
    partition_rows BIGINT, parquet_bytes BIGINT, seconds NUMERIC, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS ops.tcp_alerts (
    excursion_id TEXT PRIMARY KEY, first_alerted_at TIMESTAMPTZ DEFAULT now(), run_id TEXT, refresh_tag TEXT,
    asset_type TEXT, excursion_type TEXT, severity TEXT, location TEXT, start_ts_utc TIMESTAMPTZ,
    duration_minutes NUMERIC, max_deviation_c NUMERIC, affected_value_usd NUMERIC);
"""


def _dir(run_id):
    d = WORK_DIR / f"tcp_{run_id.replace(':', '_').replace('+', '_')}"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _manifest(run_id):
    return json.loads((_dir(run_id) / "manifest.json").read_text())


def _tag(m):
    return m.get("refresh_tag")


# ================================================================================================== tasks
def init_telemetry_mart():
    with mart_lock():
        con = duck_conn()
        con.execute((PROJECT_ROOT / "sql/duckdb/03_telemetry_mart.sql").read_text())
        for t, v in {"dim_device": "(-1,'UNKNOWN','Unknown','Unknown',NULL,NULL,NULL,NULL,NULL,NULL)",
                     "dim_vehicle": "(-1,'UNKNOWN',NULL,NULL,'Unknown','Unknown','N',NULL)"}.items():
            k = con.execute(f"DESCRIBE {t}").fetchone()[0]
            if con.execute(f"SELECT count(*) FROM {t} WHERE {k} = -1").fetchone()[0] == 0:
                con.execute(f"INSERT INTO {t} VALUES {v}")
        con.close()
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(OPS_DDL)
    SENSOR_PARQUET.mkdir(parents=True, exist_ok=True)


def extract_telemetry_delta(run_id: str, refresh_tag: str = None) -> dict:
    """New sensor readings committed to staging (batch history or micro-batch stream) above the TCP watermark."""
    t0 = time.perf_counter()
    lo = pg_query("SELECT last_stg_id FROM ops.tcp_watermark WHERE staging_table=%s", (STG,))[0][0]
    hi, n = pg_query(f"SELECT coalesce(max(_stg_id), 0), count(*) FROM staging.{STG} WHERE _stg_id > %s", (lo,))[0]
    hi = max(hi, lo)
    cols = [snake(c) for c, _ in SOURCES["07_iot_streaming_data"].columns] + ["_stg_id", "_batch_id", "_refresh_tag",
                                                                               "_ingest_mode"]
    d = _dir(run_id)
    f = d / "readings.csv"
    with pg_conn() as c, c.cursor() as cur, open(f, "w") as fh:
        cur.copy_expert(f"COPY (SELECT {','.join(cols)} FROM staging.{STG} WHERE _stg_id > {lo} AND _stg_id <= {hi}) "
                        f"TO STDOUT WITH (FORMAT csv, HEADER, NULL '\\N')", fh)
    tags = [t for (t,) in pg_query(f"SELECT DISTINCT _refresh_tag FROM staging.{STG} WHERE _stg_id > %s AND _stg_id <= %s",
                                   (lo, hi)) if t]
    tags = sorted(tags, key=lambda t: (t != "BASE", int("".join(ch for ch in t if ch.isdigit()) or 0)))
    m = {"run_id": run_id, "refresh_tag": refresh_tag or (tags[-1] if tags else None), "from_id": lo, "to_id": hi,
         "rows": int(n), "file": str(f)}
    (d / "manifest.json").write_text(json.dumps(m))
    log_step(run_id, m["refresh_tag"], "tcp_extract_delta", "work/tcp_*/readings.csv", rows_in=n, t0=t0,
             details=json.dumps({"from_id": lo, "to_id": hi}))
    return {"run_id": run_id, "refresh_tag": m["refresh_tag"], "rows": int(n)}


def _view(con, m):
    types = {snake(c): {"text": "VARCHAR", "bigint": "BIGINT", "double": "DOUBLE", "date": "DATE",
                        "timestamp": "TIMESTAMPTZ"}[t] for c, t in SOURCES["07_iot_streaming_data"].columns}
    types.update({"_stg_id": "BIGINT", "_batch_id": "VARCHAR", "_refresh_tag": "VARCHAR", "_ingest_mode": "VARCHAR"})
    spec = ", ".join(f"'{k}': '{v}'" for k, v in types.items())
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"""CREATE OR REPLACE TEMP VIEW d_iot AS SELECT * FROM read_csv('{m["file"]}', header=true,
                    columns={{{spec}}}, nullstr='\\N', quote='"', escape='"')
                    QUALIFY row_number() OVER (PARTITION BY sensor_reading_id ORDER BY _stg_id DESC) = 1""")


@locked
def load_telemetry_dimensions(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn()
    _view(con, m)
    b = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ("dim_device", "dim_vehicle", "dim_storage_zone")}
    con.execute("""INSERT INTO dim_device
        SELECT nextval('seq_device_key'), device_id, any_value(device_type), any_value(asset_type), any_value(source_stream),
               any_value(warehouse_id), any_value(storage_zone_id), any_value(shipment_id),
               min(event_timestamp_utc)::TIMESTAMP, max(event_timestamp_utc)::TIMESTAMP
        FROM d_iot WHERE device_id IS NOT NULL AND device_id NOT IN (SELECT device_id FROM dim_device) GROUP BY device_id""")
    con.execute("""UPDATE dim_device SET last_seen_utc = s.mx FROM (SELECT device_id, max(event_timestamp_utc)::TIMESTAMP mx
                   FROM d_iot GROUP BY 1) s WHERE dim_device.device_id = s.device_id AND s.mx > dim_device.last_seen_utc""")
    # conformed dim_storage_zone: add zones that only the IoT loggers know (e.g. cold rooms with no WMS stock rows),
    # condition derived from the logger's configured range
    con.execute("""INSERT INTO dim_storage_zone
        SELECT nextval('seq_zone_key'), storage_zone_id, any_value(warehouse_id),
               CASE WHEN max(storage_max_temp_c) <= 8 THEN 'Cold (2-8 C)' ELSE 'Ambient' END,
               CASE WHEN max(storage_max_temp_c) <= 8 THEN '2-8 C' ELSE '15-25 C' END
        FROM d_iot WHERE asset_type = 'WarehouseZone' AND storage_zone_id IS NOT NULL
          AND storage_zone_id NOT IN (SELECT storage_zone_id FROM dim_storage_zone) GROUP BY storage_zone_id""")
    # transport units of every shipment known to staging (small table, read straight from Postgres)
    sh = pg_query("""SELECT DISTINCT ON (shipment_id) shipment_id, seal_number, carrier_id, carrier_name, transport_mode
                     FROM staging.stg_manufacturer_delivery_data WHERE shipment_id IS NOT NULL ORDER BY shipment_id, _stg_id DESC""")
    con.execute("CREATE TEMP TABLE sh (shipment_id VARCHAR, seal VARCHAR, carrier_id VARCHAR, carrier_name VARCHAR, mode VARCHAR)")
    con.executemany("INSERT INTO sh VALUES (?,?,?,?,?)", sh)
    con.execute("""INSERT INTO dim_vehicle
        SELECT nextval('seq_vehicle_key'), 'VEH-' || coalesce(seal, shipment_id), seal, carrier_id, carrier_name, mode,
               CASE WHEN mode IN ('Refrigerated road', 'Air') THEN 'Y' ELSE 'N' END, shipment_id
        FROM sh WHERE shipment_id NOT IN (SELECT shipment_id FROM dim_vehicle WHERE shipment_id IS NOT NULL)""")
    stats = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] - b[t] for t in b}
    con.close()
    log_step(run_id, _tag(m), "tcp_load_dimensions", "dim_device,dim_vehicle,dim_storage_zone", inserted=sum(stats.values()), t0=t0,
             details=json.dumps(stats))
    return stats


VALIDATED_SQL = """
WITH zl AS (   -- allowed limits per storage condition, taken from the medicine master (data-driven, not hard-coded)
    SELECT storage_condition, min(storage_min_temp_c) mn, max(storage_max_temp_c) mx, min(max_humidity_pct) hum
    FROM dim_medicine WHERE is_current GROUP BY 1),
shm AS (       -- medicine carried by each shipment (first line)
    SELECT s.shipment_id, arg_min(m.medicine_id, s.shipment_line_number) medicine_id, any_value(s.carrier_key) carrier_key
    FROM fact_shipment_line s JOIN dim_medicine m USING (medicine_key) GROUP BY 1),
r AS (
    SELECT i.*, CAST(i.event_timestamp_utc AS TIMESTAMP) ts FROM d_iot i)
SELECT r.sensor_reading_id, r.ts AS event_ts_utc, date_trunc('hour', r.ts) AS event_hour_utc,
       CAST(strftime(r.ts, '%Y%m%d') AS INT) AS event_date_key, strftime(r.ts, '%Y-%m') AS event_month,
       coalesce(dv.device_key, -1) AS device_key, r.asset_type,
       w.warehouse_key, z.zone_key, r.shipment_id, v.vehicle_key, shm.carrier_key,
       CASE WHEN r.asset_type = 'Shipment' THEN coalesce(mv.medicine_key, mc.medicine_key, -1) END AS medicine_key,
       r.temperature_c, r.relative_humidity_pct, r.shock_g, r.latitude, r.longitude,
       CASE WHEN r.door_open_flag = 'Y' THEN 1 ELSE 0 END AS door_open_flag, r.battery_level_pct, r.signal_strength_dbm,
       r.storage_min_temp_c AS logger_min_temp_c, r.storage_max_temp_c AS logger_max_temp_c,
       r.max_humidity_pct AS logger_max_humidity_pct,
       lim.mn AS allowed_min_temp_c, lim.mx AS allowed_max_temp_c, lim.hum AS allowed_max_humidity_pct, lim.src AS limit_source,
       CASE WHEN r.storage_min_temp_c IS DISTINCT FROM lim.mn OR r.storage_max_temp_c IS DISTINCT FROM lim.mx THEN 1 ELSE 0 END AS limit_mismatch_flag,
       greatest(lim.mn - r.temperature_c, r.temperature_c - lim.mx, 0) AS temp_deviation_c,
       CASE WHEN r.temperature_c < lim.mn OR r.temperature_c > lim.mx THEN 1 ELSE 0 END AS temp_breach_flag,
       CASE WHEN r.relative_humidity_pct > lim.hum THEN 1 ELSE 0 END AS humidity_breach_flag,
       CASE WHEN r.shock_g > {shock} THEN 1 ELSE 0 END AS shock_flag,
       CASE WHEN r.temperature_breach_flag = 'Y' THEN 1 ELSE 0 END AS src_temp_breach_flag,
       CASE WHEN r.humidity_breach_flag = 'Y' THEN 1 ELSE 0 END AS src_humidity_breach_flag,
       r.alert_severity AS src_alert_severity, r.reading_quality,
       CASE WHEN r.reading_quality = 'Valid' AND r.temperature_c BETWEEN -30 AND 50
                 AND coalesce(r.relative_humidity_pct, 50) BETWEEN 0 AND 100 THEN 1 ELSE 0 END AS valid_flag,
       r.data_latency_seconds, CASE WHEN r.late_arrival_flag = 'Y' THEN 1 ELSE 0 END AS late_arrival_flag,
       r._ingest_mode AS ingest_mode, r._refresh_tag AS refresh_tag, r._batch_id AS source_batch_id,
       CAST(now() AS TIMESTAMP) AS etl_loaded_at
FROM r
LEFT JOIN dim_device dv ON dv.device_id = r.device_id
LEFT JOIN dim_warehouse w ON w.warehouse_id = r.warehouse_id AND r.asset_type = 'WarehouseZone'
LEFT JOIN dim_storage_zone z ON z.storage_zone_id = r.storage_zone_id
LEFT JOIN dim_vehicle v ON v.shipment_id = r.shipment_id
LEFT JOIN shm ON shm.shipment_id = r.shipment_id
LEFT JOIN dim_medicine mv ON mv.medicine_id = shm.medicine_id AND CAST(r.ts AS DATE) BETWEEN mv.effective_from AND mv.effective_to
LEFT JOIN dim_medicine mc ON mc.medicine_id = shm.medicine_id AND mc.is_current
LEFT JOIN zl ON zl.storage_condition = z.storage_condition
CROSS JOIN LATERAL (SELECT
    CASE WHEN r.asset_type = 'Shipment' AND coalesce(mv.medicine_key, mc.medicine_key) IS NOT NULL
         THEN coalesce(mv.storage_min_temp_c, mc.storage_min_temp_c) ELSE coalesce(zl.mn, r.storage_min_temp_c) END AS mn,
    CASE WHEN r.asset_type = 'Shipment' AND coalesce(mv.medicine_key, mc.medicine_key) IS NOT NULL
         THEN coalesce(mv.storage_max_temp_c, mc.storage_max_temp_c) ELSE coalesce(zl.mx, r.storage_max_temp_c) END AS mx,
    CASE WHEN r.asset_type = 'Shipment' AND coalesce(mv.medicine_key, mc.medicine_key) IS NOT NULL
         THEN coalesce(mv.max_humidity_pct, mc.max_humidity_pct) ELSE coalesce(zl.hum, r.max_humidity_pct) END AS hum,
    CASE WHEN r.asset_type = 'Shipment' AND coalesce(mv.medicine_key, mc.medicine_key) IS NOT NULL THEN 'medicine'
         WHEN zl.mn IS NOT NULL THEN 'zone condition' ELSE 'logger' END AS src) lim
"""


@locked
def validate_sensor_ranges(run_id: str) -> dict:
    """Dynamic range validation -> work/validated.parquet (+ statistics in ops.tcp_validation_log)."""
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn()
    _view(con, m)
    out = _dir(run_id) / "validated.parquet"
    con.execute(f"COPY ({VALIDATED_SQL.format(shock=SHOCK_G)}) TO '{out}' (FORMAT parquet)")
    s = con.execute(f"""SELECT count(*), sum(valid_flag), sum(1 - valid_flag), sum(temp_breach_flag * valid_flag),
                        sum(src_temp_breach_flag), sum(CASE WHEN temp_breach_flag = src_temp_breach_flag THEN 1 ELSE 0 END),
                        sum(humidity_breach_flag * valid_flag), sum(shock_flag), sum(limit_mismatch_flag),
                        sum(late_arrival_flag), avg(data_latency_seconds) FROM '{out}'""").fetchone()
    con.close()
    s = [int(x or 0) if i < 10 else float(x or 0) for i, x in enumerate(s)]
    secs = round(time.perf_counter() - t0, 3)
    with pg_conn() as c, c.cursor() as cur:
        cur.execute("""INSERT INTO ops.tcp_validation_log (run_id, refresh_tag, readings, valid_readings, invalid_readings,
                       dyn_temp_breaches, src_temp_breaches, breach_agreement, dyn_humidity_breaches, shock_events,
                       limit_mismatches, late_arrivals, avg_latency_s, seconds) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id, _tag(m), *s, secs))
    keys = ["readings", "valid", "invalid", "dyn_temp_breaches", "src_temp_breaches", "breach_agreement",
            "dyn_humidity_breaches", "shock_events", "limit_mismatches", "late_arrivals", "avg_latency_s"]
    stats = dict(zip(keys, s))
    log_step(run_id, _tag(m), "tcp_validate_ranges", "work/tcp_*/validated.parquet", rows_in=s[0], inserted=s[1], t0=t0,
             details=json.dumps(stats))
    return stats


@locked
def load_sensor_readings(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    f = _dir(run_id) / "validated.parquet"
    con = duck_conn()
    before = con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0]
    con.execute(f"INSERT OR IGNORE INTO fact_sensor_reading SELECT * FROM '{f}'")
    inserted = con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0] - before
    months = [r[0] for r in con.execute(f"SELECT DISTINCT event_month FROM '{f}' ORDER BY 1").fetchall()]
    parts = []
    for mo in months:                       # re-export each touched partition (event month) to Parquet
        tp = time.perf_counter()
        pdir = SENSOR_PARQUET / f"event_month={mo}"
        pdir.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY (SELECT * EXCLUDE (event_month) FROM fact_sensor_reading WHERE event_month = '{mo}' "
                    f"ORDER BY event_ts_utc, device_key) TO '{pdir}/data.parquet' (FORMAT parquet, COMPRESSION zstd)")
        n_new = con.execute(f"SELECT count(*) FROM '{f}' WHERE event_month = '{mo}'").fetchone()[0]
        n_all = con.execute(f"SELECT count(*) FROM fact_sensor_reading WHERE event_month = '{mo}'").fetchone()[0]
        parts.append((run_id, _tag(m), mo, n_new, n_all, (pdir / "data.parquet").stat().st_size,
                      round(time.perf_counter() - tp, 3)))
    con.close()
    with pg_conn() as c, c.cursor() as cur:
        cur.executemany("""INSERT INTO ops.tcp_partition_log (run_id, refresh_tag, partition_month, rows_inserted,
                           partition_rows, parquet_bytes, seconds) VALUES (%s,%s,%s,%s,%s,%s,%s)""", parts)
    log_step(run_id, _tag(m), "tcp_load_sensor_readings", "fact_sensor_reading", rows_in=m["rows"], inserted=inserted,
             t0=t0, details=json.dumps({"partitions": months[:5] + (["..."] if len(months) > 5 else []),
                                        "partitions_touched": len(months)}))
    return {"inserted": inserted, "partitions": len(months)}


HOURLY_SQL = """
INSERT INTO fact_thermal_exposure_hourly
WITH iv AS (   -- sampling interval per device = median gap between consecutive readings (minutes)
    SELECT device_key, coalesce(median(gap), 60) iv FROM (
        SELECT device_key, date_diff('second', lag(event_ts_utc) OVER (PARTITION BY device_key ORDER BY event_ts_utc),
                                     event_ts_utc) / 60.0 gap
        FROM fact_sensor_reading WHERE device_key IN (SELECT device_key FROM touched)) g
    WHERE gap > 0 GROUP BY 1)
SELECT f.event_hour_utc, any_value(f.event_date_key), any_value(f.event_month), f.device_key, any_value(f.asset_type),
       any_value(f.warehouse_key), any_value(f.zone_key), any_value(f.shipment_id), any_value(f.vehicle_key),
       any_value(f.carrier_key), any_value(f.medicine_key),
       count(*), sum(f.valid_flag),
       avg(f.temperature_c) FILTER (WHERE f.valid_flag = 1), min(f.temperature_c) FILTER (WHERE f.valid_flag = 1),
       max(f.temperature_c) FILTER (WHERE f.valid_flag = 1),
       avg(f.relative_humidity_pct) FILTER (WHERE f.valid_flag = 1), max(f.relative_humidity_pct) FILTER (WHERE f.valid_flag = 1),
       any_value(f.allowed_min_temp_c), any_value(f.allowed_max_temp_c),
       sum(f.temp_breach_flag * f.valid_flag), sum(f.humidity_breach_flag * f.valid_flag), sum(f.shock_flag),
       sum(f.door_open_flag),
       sum(f.temp_breach_flag * f.valid_flag) * least(any_value(iv.iv), 60),
       sum(f.temp_deviation_c * f.valid_flag) * least(any_value(iv.iv), 60),
       max(f.temp_deviation_c * f.valid_flag), max(f.shock_g),
       sum(CASE WHEN f.valid_flag = 1 THEN exp(-{dhr} / (f.temperature_c + 273.15)) ELSE 0 END),
       any_value(iv.iv), max(f.refresh_tag)
FROM fact_sensor_reading f JOIN touched t ON t.device_key = f.device_key AND t.event_hour_utc = f.event_hour_utc
LEFT JOIN iv ON iv.device_key = f.device_key
GROUP BY f.event_hour_utc, f.device_key
"""


@locked
def build_thermal_exposure(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    f = _dir(run_id) / "validated.parquet"
    con = duck_conn()
    con.execute(f"CREATE TEMP TABLE touched AS SELECT DISTINCT device_key, event_hour_utc FROM '{f}'")
    n_touched = con.execute("SELECT count(*) FROM touched").fetchone()[0]
    con.execute("BEGIN")
    con.execute("""DELETE FROM fact_thermal_exposure_hourly h USING touched t
                   WHERE h.device_key = t.device_key AND h.event_hour_utc = t.event_hour_utc""")
    con.execute(HOURLY_SQL.format(dhr=MKT_DH_R))
    con.execute("COMMIT")
    total = con.execute("SELECT count(*) FROM fact_thermal_exposure_hourly").fetchone()[0]
    con.close()
    log_step(run_id, _tag(m), "tcp_build_thermal_exposure", "fact_thermal_exposure_hourly", rows_in=n_touched,
             inserted=n_touched, t0=t0, details=json.dumps({"device_hours_rebuilt": n_touched, "table_rows": total}))
    return {"device_hours": n_touched, "rows": total}


EXCURSION_SQL = """
CREATE OR REPLACE TEMP TABLE exc AS
WITH iv AS (SELECT device_key, any_value(sampling_interval_min) iv FROM fact_thermal_exposure_hourly
            WHERE device_key IN (SELECT device_key FROM devs) GROUP BY 1),
r AS (
    SELECT f.*, CASE WHEN f.valid_flag = 1 AND f.temperature_c > f.allowed_max_temp_c THEN 'High temperature'
                     WHEN f.valid_flag = 1 AND f.temperature_c < f.allowed_min_temp_c THEN 'Low temperature'
                     WHEN f.valid_flag = 1 AND f.humidity_breach_flag = 1 THEN 'Humidity'
                     WHEN f.shock_flag = 1 THEN 'Shock' END AS etype,
           coalesce(iv.iv, 60) AS iv
    FROM fact_sensor_reading f LEFT JOIN iv USING (device_key) WHERE f.device_key IN (SELECT device_key FROM devs)),
s AS (
    SELECT *, CASE WHEN etype IS DISTINCT FROM lag(etype) OVER w
                     OR date_diff('second', lag(event_ts_utc) OVER w, event_ts_utc) > {gap} * iv * 60 THEN 1 ELSE 0 END AS brk
    FROM r WINDOW w AS (PARTITION BY device_key ORDER BY event_ts_utc)),
g AS (SELECT *, sum(brk) OVER (PARTITION BY device_key ORDER BY event_ts_utc ROWS UNBOUNDED PRECEDING) AS grp FROM s)
SELECT device_key || '-' || strftime(min(event_ts_utc), '%Y%m%d%H%M') || '-' || left(any_value(etype), 1) AS excursion_id,
       device_key, any_value(asset_type) asset_type, any_value(etype) excursion_type,
       any_value(warehouse_key) warehouse_key, any_value(zone_key) zone_key, any_value(shipment_id) shipment_id,
       any_value(vehicle_key) vehicle_key, any_value(carrier_key) carrier_key, any_value(medicine_key) medicine_key,
       min(event_ts_utc) start_ts, max(event_ts_utc) end_ts, count(*) readings,
       date_diff('second', min(event_ts_utc), max(event_ts_utc)) / 60.0 + least(any_value(iv), 60) AS duration_minutes,
       max(temperature_c) peak, min(temperature_c) low, max(temp_deviation_c) max_dev,
       sum(temp_deviation_c) * least(any_value(iv), 60) AS deg_min, max(relative_humidity_pct) peak_hum, max(shock_g) peak_shock,
       max(refresh_tag) refresh_tag
FROM g WHERE etype IS NOT NULL GROUP BY device_key, grp
"""


@locked
def detect_excursions(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    f = _dir(run_id) / "validated.parquet"
    con = duck_conn()
    con.execute(f"CREATE TEMP TABLE devs AS SELECT DISTINCT device_key FROM '{f}'")
    con.execute(EXCURSION_SQL.format(gap=GAP_FACTOR))
    data_end = con.execute("SELECT max(event_ts_utc) FROM fact_sensor_reading").fetchone()[0]
    con.execute("BEGIN")
    con.execute("DELETE FROM bridge_excursion_lot WHERE excursion_id IN (SELECT excursion_id FROM fact_excursion "
                "WHERE device_key IN (SELECT device_key FROM devs))")
    con.execute("DELETE FROM fact_excursion WHERE device_key IN (SELECT device_key FROM devs)")
    # lots exposed: storage = lots held in the zone during the excursion; transit = lots received from the shipment
    con.execute("""INSERT INTO bridge_excursion_lot
        SELECT e.excursion_id, f.lot_key, any_value(f.medicine_key), any_value(l.production_batch_id),
               max(f.closing_packs), max(f.closing_value_usd)
        FROM exc e JOIN fact_inventory_snapshot f ON f.zone_key = e.zone_key
             AND f.snapshot_date BETWEEN CAST(e.start_ts AS DATE) AND CAST(e.end_ts AS DATE) AND f.closing_packs > 0
        JOIN dim_lot l USING (lot_key)
        WHERE e.asset_type = 'WarehouseZone' AND e.excursion_type <> 'Shock' GROUP BY e.excursion_id, f.lot_key
        UNION ALL
        SELECT e.excursion_id, l.lot_key, any_value(f.medicine_key), any_value(l.production_batch_id),
               arg_min(f.closing_packs, f.snapshot_date), arg_min(f.closing_value_usd, f.snapshot_date)
        FROM exc e JOIN dim_lot l ON l.inbound_shipment_id = e.shipment_id
        JOIN fact_inventory_snapshot f ON f.lot_key = l.lot_key
        WHERE e.asset_type = 'Shipment' GROUP BY e.excursion_id, l.lot_key""")
    con.execute(f"""INSERT INTO fact_excursion
        SELECT e.excursion_id, e.device_key, e.asset_type, e.excursion_type, e.warehouse_key, e.zone_key, e.shipment_id,
               e.vehicle_key, e.carrier_key, e.medicine_key,
               (SELECT any_value(production_batch_id) FROM fact_shipment_line s WHERE s.shipment_id = e.shipment_id),
               e.start_ts, e.end_ts, CAST(strftime(e.start_ts, '%Y%m%d') AS INT), e.readings, e.duration_minutes,
               e.peak, e.low, e.max_dev, e.deg_min, e.peak_hum, e.peak_shock,
               CASE WHEN e.excursion_type = 'Shock' THEN CASE WHEN e.peak_shock >= 4 THEN 'Critical' ELSE 'Minor' END
                    WHEN e.max_dev >= 2 OR e.duration_minutes >= 120 THEN 'Critical'
                    WHEN e.max_dev >= 1 OR e.duration_minutes >= 60 THEN 'Major' ELSE 'Minor' END,
               coalesce(b.lots, 0), coalesce(b.packs, 0), coalesce(b.val, 0),
               CASE WHEN e.end_ts >= TIMESTAMP '{data_end}' - INTERVAL 7 DAY THEN 'Open' ELSE 'Closed' END, e.refresh_tag
        FROM exc e LEFT JOIN (SELECT excursion_id, count(*) lots, sum(exposed_packs) packs, sum(exposed_value_usd) val
                              FROM bridge_excursion_lot GROUP BY 1) b USING (excursion_id)""")
    con.execute("COMMIT")
    stats = dict(con.execute("""SELECT severity, count(*) FROM fact_excursion WHERE device_key IN (SELECT device_key FROM devs)
                                GROUP BY 1""").fetchall())
    alerts = con.execute("""SELECT e.excursion_id, e.asset_type, e.excursion_type, e.severity,
                                   coalesce(z.storage_zone_id, e.shipment_id), e.start_ts_utc, e.duration_minutes,
                                   e.max_deviation_c, e.affected_value_usd
                            FROM fact_excursion e LEFT JOIN dim_storage_zone z USING (zone_key)
                            WHERE e.device_key IN (SELECT device_key FROM devs) AND e.severity IN ('Critical', 'Major')""").fetchall()
    con.close()
    with pg_conn() as c, c.cursor() as cur:     # alerting: every new Critical / Major excursion raises one alert
        cur.executemany("""INSERT INTO ops.tcp_alerts (excursion_id, run_id, refresh_tag, asset_type, excursion_type, severity,
                           location, start_ts_utc, duration_minutes, max_deviation_c, affected_value_usd)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (excursion_id) DO NOTHING""",
                        [(a[0], run_id, _tag(m), *a[1:]) for a in alerts])
    log_step(run_id, _tag(m), "tcp_detect_excursions", "fact_excursion,bridge_excursion_lot", inserted=sum(stats.values()),
             t0=t0, details=json.dumps({"by_severity": stats, "alerts_candidates": len(alerts)}))
    return stats


BATCH_SQL = """
INSERT INTO fact_batch_integrity
WITH pb AS (SELECT * FROM fact_production_batch WHERE production_batch_id IS NOT NULL),
sl AS (SELECT production_batch_id, count(DISTINCT shipment_id) shipments, count(*) lines, count(DISTINCT carrier_key) carriers,
              sum(temperature_excursion) wms_flags FROM fact_shipment_line GROUP BY 1),
sm AS (SELECT DISTINCT production_batch_id, shipment_id FROM fact_shipment_line),
tr AS (SELECT sm.production_batch_id, sum(h.readings) readings, count(*) n_hours, sum(h.arrhenius_sum) arr,
              sum(h.valid_readings) vr, max(h.max_temp_c) mx, sum(h.temp_breach_readings) breaches, sum(h.shock_events) shocks
       FROM fact_thermal_exposure_hourly h JOIN sm USING (shipment_id) WHERE h.asset_type = 'Shipment' GROUP BY 1),
lt AS (SELECT production_batch_id, count(*) lots, count(DISTINCT warehouse_id) whs FROM dim_lot WHERE lot_key > 0 GROUP BY 1),
oh AS (SELECT l.production_batch_id, sum(f.closing_packs) packs, sum(f.closing_value_usd) val
       FROM fact_inventory_snapshot f JOIN dim_lot l USING (lot_key)
       WHERE f.snapshot_date = (SELECT max(snapshot_date) FROM fact_inventory_snapshot) GROUP BY 1),
st AS (SELECT b.production_batch_id, count(DISTINCT e.excursion_id) exc, sum(e.duration_minutes) mins,
              count(DISTINCT e.excursion_id) FILTER (WHERE e.severity = 'Critical') crit,
              count(DISTINCT e.excursion_id) FILTER (WHERE e.severity = 'Major') maj
       FROM bridge_excursion_lot b JOIN fact_excursion e USING (excursion_id) WHERE e.asset_type = 'WarehouseZone' GROUP BY 1),
sv AS (   -- each exposed lot counted once, at its highest exposed value (a lot can sit through several excursions)
       SELECT production_batch_id, sum(v) val FROM (
           SELECT b.production_batch_id, b.lot_key, max(b.exposed_value_usd) v FROM bridge_excursion_lot b
           JOIN fact_excursion e USING (excursion_id) WHERE e.asset_type = 'WarehouseZone' GROUP BY 1, 2) x GROUP BY 1),
tx AS (SELECT production_batch_id, count(*) FILTER (WHERE excursion_type <> 'Shock') texc,
              count(*) FILTER (WHERE excursion_type = 'Shock' AND severity = 'Critical') crit_shock
       FROM fact_excursion WHERE asset_type = 'Shipment' GROUP BY 1),
sz AS (SELECT l.production_batch_id, sum(h.arrhenius_sum) arr, sum(h.valid_readings) vr
       FROM (SELECT DISTINCT l.production_batch_id, f.zone_key FROM fact_inventory_snapshot f JOIN dim_lot l USING (lot_key)) l
       JOIN fact_thermal_exposure_hourly h ON h.zone_key = l.zone_key GROUP BY 1)
SELECT pb.production_batch_id, pb.manufacturing_order_id, pb.medicine_key, pb.plant_key, pb.release_date_key, m.cold_chain_flag,
       coalesce(sl.shipments, 0), coalesce(sl.lines, 0), coalesce(sl.carriers, 0),
       coalesce(tr.readings, 0), coalesce(tr.n_hours, 0),
       CASE WHEN tr.vr > 0 THEN {dhr} / -ln(tr.arr / tr.vr) - 273.15 END, tr.mx,
       coalesce(tr.breaches, 0), coalesce(tr.shocks, 0), coalesce(sl.wms_flags, 0),
       coalesce(lt.lots, 0), coalesce(lt.whs, 0), coalesce(st.exc, 0), coalesce(st.mins, 0),
       CASE WHEN sz.vr > 0 THEN {dhr} / -ln(sz.arr / sz.vr) - 273.15 END,
       coalesce(oh.packs, 0), coalesce(oh.val, 0), coalesce(sv.val, 0),
       CASE WHEN coalesce(st.exc, 0) > 0 THEN 'Excursion in storage'
            WHEN coalesce(tx.texc, 0) > 0 OR coalesce(tr.breaches, 0) > 0 OR coalesce(sl.wms_flags, 0) > 0 THEN 'Excursion in transit'
            WHEN coalesce(tr.shocks, 0) > 0 THEN 'Shock in transit'
            ELSE 'Compliant' END,
       CASE WHEN coalesce(st.crit, 0) > 0 OR coalesce(tx.crit_shock, 0) > 0 THEN 'Quarantine'
            WHEN coalesce(st.exc, 0) > 0 OR coalesce(tx.texc, 0) > 0 OR coalesce(tr.shocks, 0) > 0
                 OR coalesce(sl.wms_flags, 0) > 0 THEN 'Investigate'
            ELSE 'Release' END,
       greatest(0, 100 - 25 * coalesce(st.crit, 0) - 10 * coalesce(st.maj, 0)
                       - 5 * greatest(coalesce(st.exc, 0) - coalesce(st.crit, 0) - coalesce(st.maj, 0), 0)
                       - 10 * coalesce(tx.texc, 0) - 15 * coalesce(tx.crit_shock, 0) - 2 * coalesce(tr.shocks, 0)
                       - 10 * coalesce(sl.wms_flags, 0)),
       pb.refresh_tag, now()
FROM pb JOIN dim_medicine m USING (medicine_key)
LEFT JOIN sl USING (production_batch_id) LEFT JOIN tr USING (production_batch_id) LEFT JOIN lt USING (production_batch_id)
LEFT JOIN oh USING (production_batch_id) LEFT JOIN st USING (production_batch_id) LEFT JOIN tx USING (production_batch_id)
LEFT JOIN sz USING (production_batch_id) LEFT JOIN sv USING (production_batch_id)
"""


@locked
def build_batch_integrity(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn()
    con.execute("BEGIN")
    con.execute("DELETE FROM fact_batch_integrity")
    con.execute(BATCH_SQL.format(dhr=MKT_DH_R))
    con.execute("COMMIT")
    stats = dict(con.execute("SELECT integrity_status, count(*) FROM fact_batch_integrity GROUP BY 1").fetchall())
    n = sum(stats.values())
    con.close()
    log_step(run_id, _tag(m), "tcp_build_batch_integrity", "fact_batch_integrity", inserted=n, t0=t0,
             details=json.dumps(stats))
    return stats


@locked
def reconcile_telemetry(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn(read_only=True)
    stg_n = pg_query(f"SELECT count(DISTINCT sensor_reading_id) FROM staging.{STG} WHERE _stg_id <= %s", (m["to_id"],))[0][0]
    checks = {
        "sensor_readings": (int(stg_n), con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0]),
        "hourly_readings_vs_fact": (con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0],
                                    int(con.execute("SELECT coalesce(sum(readings),0) FROM fact_thermal_exposure_hourly").fetchone()[0])),
        "hourly_breaches_vs_fact": (int(con.execute("SELECT coalesce(sum(temp_breach_flag*valid_flag),0) FROM fact_sensor_reading").fetchone()[0]),
                                    int(con.execute("SELECT coalesce(sum(temp_breach_readings),0) FROM fact_thermal_exposure_hourly").fetchone()[0])),
        "parquet_partitions": (con.execute("SELECT count(DISTINCT event_month) FROM fact_sensor_reading").fetchone()[0],
                               len(list(SENSOR_PARQUET.glob("event_month=*/data.parquet")))),
        "unknown_devices": (0, con.execute("SELECT count(*) FROM fact_sensor_reading WHERE device_key = -1").fetchone()[0]),
    }
    exc_readings = con.execute("SELECT coalesce(sum(readings),0) FROM fact_excursion WHERE excursion_type <> 'Shock'").fetchone()[0]
    breach_readings = con.execute("""SELECT count(*) FROM fact_sensor_reading WHERE valid_flag = 1
                                     AND (temp_breach_flag = 1 OR humidity_breach_flag = 1)""").fetchone()[0]
    checks["excursion_readings_vs_breach_readings"] = (int(breach_readings), int(exc_readings))
    con.close()
    failed = [k for k, (a, b) in checks.items() if a != b]
    log_step(run_id, _tag(m), "tcp_reconcile", "fact_sensor_reading,fact_thermal_exposure_hourly,fact_excursion", t0=t0,
             status="SUCCESS" if not failed else "FAILED", details=json.dumps({"checks": checks, "failed": failed}))
    if failed:
        raise RuntimeError(f"TCP reconciliation failed: {failed} -> {checks}")
    with pg_conn() as c, c.cursor() as cur:
        cur.execute("UPDATE ops.tcp_watermark SET last_stg_id=%s, updated_at=now() WHERE staging_table=%s", (m["to_id"], STG))
    return {"checks": checks}


def run_all(run_id: str = None, refresh_tag: str = None):
    run_id = run_id or f"TCP-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    init_telemetry_mart()
    if extract_telemetry_delta(run_id, refresh_tag)["rows"] == 0:
        return {"rows": 0}
    load_telemetry_dimensions(run_id)
    validate_sensor_ranges(run_id)
    load_sensor_readings(run_id)
    build_thermal_exposure(run_id)
    detect_excursions(run_id)
    build_batch_integrity(run_id)
    return reconcile_telemetry(run_id)
