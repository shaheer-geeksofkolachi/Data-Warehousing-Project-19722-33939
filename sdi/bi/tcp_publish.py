"""Phase 3 BI serving layer: DuckDB TCP mart -> Postgres schema tcp_bi (built aside, swapped atomically).
fact_sensor_reading is published as a Postgres table PARTITIONED BY RANGE (event_ts_utc), one partition per month."""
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
TCP_SCHEMA = "tcp_bi"
MKT = "10000 / -ln(nullif({s}, 0) / nullif({n}, 0)) - 273.15"
ZONE = """z.storage_zone_id, z.zone_type, z.storage_condition, w.warehouse_id, w.warehouse_name,
          coalesce(w.census_region, 'Unknown') AS region"""

TCP_BI_TABLES = {
    # zone x day thermal profile (storage heatmaps, MKT trend)
    "tcp_zone_daily": f"""
        SELECT CAST(h.event_hour_utc AS DATE) AS day_date, date_trunc('month', h.event_hour_utc)::DATE AS month_date,
               {ZONE}, d.device_id,
               sum(h.readings) AS readings, sum(h.valid_readings) AS valid_readings,
               sum(h.avg_temp_c * h.valid_readings) / nullif(sum(h.valid_readings), 0) AS avg_temp_c,
               min(h.min_temp_c) AS min_temp_c, max(h.max_temp_c) AS max_temp_c, max(h.max_humidity_pct) AS max_humidity_pct,
               any_value(h.allowed_min_temp_c) AS allowed_min_temp_c, any_value(h.allowed_max_temp_c) AS allowed_max_temp_c,
               sum(h.temp_breach_readings) AS temp_breach_readings, sum(h.humidity_breach_readings) AS humidity_breach_readings,
               sum(h.minutes_out_of_range) AS minutes_out_of_range, sum(h.degree_minutes_excess) AS degree_minutes_excess,
               max(h.max_deviation_c) AS max_deviation_c, sum(h.door_open_events) AS door_open_events,
               sum(h.arrhenius_sum) AS arrhenius_sum, max(h.refresh_tag) AS refresh_tag
        FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key) JOIN dim_warehouse w USING (warehouse_key)
        JOIN dim_device d USING (device_key)
        WHERE h.asset_type = 'WarehouseZone' GROUP BY ALL""",
    # zone x hour for the last 14 days of data ('live' heatmap)
    "tcp_zone_hourly_recent": f"""
        SELECT h.event_hour_utc, date_trunc('month', h.event_hour_utc)::DATE AS month_date,
               strftime(h.event_hour_utc, '%m-%d %H:00') AS hour_label, {ZONE},
               h.avg_temp_c, h.max_temp_c, h.max_humidity_pct, h.temp_breach_readings, h.minutes_out_of_range,
               h.max_deviation_c, h.allowed_min_temp_c, h.allowed_max_temp_c, h.refresh_tag
        FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key) JOIN dim_warehouse w USING (warehouse_key)
        WHERE h.asset_type = 'WarehouseZone'
          AND h.event_hour_utc > (SELECT max(event_hour_utc) FROM fact_thermal_exposure_hourly) - INTERVAL 14 DAY""",
    # in-transit telemetry per shipment x day
    "tcp_transit_daily": """
        SELECT CAST(h.event_hour_utc AS DATE) AS day_date, date_trunc('month', h.event_hour_utc)::DATE AS month_date,
               h.shipment_id, coalesce(v.vehicle_id, 'Unknown') AS vehicle_id, coalesce(v.transport_mode, 'Unknown') AS transport_mode,
               coalesce(v.temperature_controlled, 'N') AS temperature_controlled, coalesce(c.carrier_id, 'UNKNOWN') AS carrier_id,
               coalesce(c.carrier_name, 'Unknown') AS carrier_name,
               m.generic_name, m.therapeutic_class, m.cold_chain_flag,
               sum(h.readings) AS readings, sum(h.valid_readings) AS valid_readings,
               sum(h.avg_temp_c * h.valid_readings) / nullif(sum(h.valid_readings), 0) AS avg_temp_c, max(h.max_temp_c) AS max_temp_c,
               sum(h.temp_breach_readings) AS temp_breach_readings, sum(h.shock_events) AS shock_events,
               max(h.max_shock_g) AS max_shock_g, sum(h.door_open_events) AS door_open_events,
               sum(h.arrhenius_sum) AS arrhenius_sum, max(h.refresh_tag) AS refresh_tag
        FROM fact_thermal_exposure_hourly h LEFT JOIN dim_vehicle v USING (vehicle_key) LEFT JOIN dim_carrier c USING (carrier_key)
        LEFT JOIN dim_medicine m USING (medicine_key)
        WHERE h.asset_type = 'Shipment' GROUP BY ALL""",
    # excursion register (alerting)
    "tcp_excursions": """
        SELECT e.excursion_id, date_trunc('month', e.start_ts_utc)::DATE AS month_date, e.start_ts_utc, e.end_ts_utc,
               e.asset_type, e.excursion_type, e.severity, e.alert_status,
               CASE WHEN e.asset_type = 'WarehouseZone' THEN z.storage_zone_id ELSE e.shipment_id END AS location,
               z.storage_zone_id, z.zone_type, w.warehouse_name, coalesce(w.census_region, 'Unknown') AS region,
               e.shipment_id, c.carrier_name, v.transport_mode, m.generic_name, e.production_batch_id,
               e.readings, round(e.duration_minutes, 0) AS duration_minutes, e.peak_temp_c, e.low_temp_c,
               round(e.max_deviation_c, 2) AS max_deviation_c, round(e.degree_minutes_excess, 1) AS degree_minutes,
               e.peak_shock_g, e.affected_lots, e.affected_packs, round(e.affected_value_usd, 2) AS affected_value_usd,
               e.refresh_tag
        FROM fact_excursion e LEFT JOIN dim_storage_zone z USING (zone_key) LEFT JOIN dim_warehouse w USING (warehouse_key)
        LEFT JOIN dim_carrier c USING (carrier_key) LEFT JOIN dim_vehicle v USING (vehicle_key)
        LEFT JOIN dim_medicine m USING (medicine_key)""",
    # carrier performance per shipment line (OTIF, freight efficiency) + telemetry of the shipment
    "tcp_carrier_shipments": """
        WITH tel AS (SELECT shipment_id, sum(shock_events) shocks, sum(temp_breach_readings) breaches, sum(readings) readings,
                            sum(arrhenius_sum) arr, sum(valid_readings) vr
                     FROM fact_thermal_exposure_hourly WHERE asset_type = 'Shipment' GROUP BY 1)
        SELECT date_trunc('month', d.full_date)::DATE AS month_date, s.shipment_id, s.shipment_line_number,
               c.carrier_id, c.carrier_name, s.transport_mode, s.cold_chain_required, w.warehouse_name,
               coalesce(w.census_region, 'Unknown') AS region, m.generic_name, m.therapeutic_class,
               s.shipped_packs, s.received_packs, s.damaged_packs, s.short_packs, s.distance_miles, s.transit_hours,
               s.on_time_flag, s.in_full_flag, s.otif_flag, s.delay_days, s.freight_cost_usd, s.temperature_excursion,
               s.delivery_exception_reason, coalesce(tel.shocks, 0) AS shock_events, coalesce(tel.breaches, 0) AS temp_breaches,
               coalesce(tel.readings, 0) AS telemetry_readings, CASE WHEN tel.shocks > 0 THEN 1 ELSE 0 END AS shock_shipment,
               s.refresh_tag
        FROM fact_shipment_line s JOIN dim_carrier c USING (carrier_key) JOIN dim_warehouse w USING (warehouse_key)
        JOIN dim_medicine m USING (medicine_key) JOIN dim_date d ON d.date_key = coalesce(s.delivery_date_key, s.dispatch_date_key)
        LEFT JOIN tel USING (shipment_id)""",
    # batch cold-chain integrity
    "tcp_batch_integrity": """
        SELECT date_trunc('month', d.full_date)::DATE AS month_date, b.production_batch_id, b.manufacturing_order_id,
               m.medicine_id, m.generic_name, m.therapeutic_class, m.disease_category, b.cold_chain_flag,
               coalesce(p.plant_name, p.plant_id) AS plant_name, b.shipments, b.carriers, b.transit_readings,
               round(b.transit_mkt_c, 2) AS transit_mkt_c, b.transit_max_temp_c, b.transit_temp_breaches, b.transit_shock_events,
               b.wms_temperature_excursion_flags, b.lots, b.warehouses, b.storage_excursions,
               round(b.storage_excursion_minutes, 0) AS storage_excursion_minutes, round(b.storage_mkt_c, 2) AS storage_mkt_c,
               b.packs_on_hand, round(b.value_on_hand_usd, 2) AS value_on_hand_usd, round(b.exposed_value_usd, 2) AS exposed_value_usd,
               b.integrity_status, b.release_decision, b.integrity_score, b.refresh_tag
        FROM fact_batch_integrity b JOIN dim_medicine m USING (medicine_key) JOIN dim_plant p USING (plant_key)
        LEFT JOIN dim_date d ON d.date_key = b.release_date_key""",
    # end-to-end genealogy: batch -> shipment -> lot (one row per lot)
    "tcp_trace": """
        SELECT l.production_batch_id, b.integrity_status, b.release_decision, m.generic_name, l.inbound_shipment_id AS shipment_id,
               c.carrier_name, v.transport_mode, l.warehouse_lot_id, l.warehouse_id, l.batch_expiry_date,
               (SELECT count(DISTINCT be.excursion_id) FROM bridge_excursion_lot be WHERE be.lot_key = l.lot_key) AS lot_excursions,
               b.transit_shock_events, round(b.transit_mkt_c, 2) AS transit_mkt_c, b.refresh_tag
        FROM dim_lot l JOIN fact_batch_integrity b USING (production_batch_id) JOIN dim_medicine m USING (medicine_key)
        LEFT JOIN dim_vehicle v ON v.shipment_id = l.inbound_shipment_id
        LEFT JOIN dim_carrier c ON c.carrier_id = v.carrier_id
        WHERE l.lot_key > 0""",
    # latest reading of every device (live board)
    "tcp_latest_readings": f"""
        SELECT d.device_id, d.asset_type, coalesce(z.storage_zone_id, f.shipment_id) AS location, z.zone_type,
               w.warehouse_name, f.event_ts_utc, f.temperature_c, f.relative_humidity_pct, f.allowed_min_temp_c,
               f.allowed_max_temp_c, f.temp_breach_flag, f.battery_level_pct, f.data_latency_seconds, f.refresh_tag
        FROM fact_sensor_reading f JOIN dim_device d USING (device_key) LEFT JOIN dim_storage_zone z USING (zone_key)
        LEFT JOIN dim_warehouse w USING (warehouse_key)
        WHERE d.asset_type = 'WarehouseZone'
        QUALIFY row_number() OVER (PARTITION BY f.device_key ORDER BY f.event_ts_utc DESC) = 1""",
}
TCP_STAR_TABLES = ["dim_device", "dim_vehicle", "dim_storage_zone", "dim_carrier", "fact_thermal_exposure_hourly",
                   "fact_excursion", "bridge_excursion_lot", "fact_batch_integrity"]
PARTITIONED = "fact_sensor_reading"
INDEXES = {"tcp_zone_daily": ["day_date", "storage_zone_id"], "tcp_carrier_shipments": ["month_date", "carrier_name"],
           "tcp_excursions": ["month_date"], PARTITIONED: ["event_ts_utc", "device_key"]}

OPS_DDL = """
CREATE TABLE IF NOT EXISTS ops.tcp_bi_refresh_log (
    refresh_id BIGSERIAL PRIMARY KEY, published_at TIMESTAMPTZ NOT NULL DEFAULT now(), run_id TEXT, refresh_tag TEXT,
    data_as_of TIMESTAMP, sensor_readings BIGINT, reading_partitions INT, devices INT, excursions INT, batches INT,
    tables_published INT, rows_published BIGINT, publish_seconds NUMERIC(10,2));
CREATE TABLE IF NOT EXISTS ops.tcp_kpi_snapshot (
    snapshot_id BIGSERIAL PRIMARY KEY, snapshot_ts TIMESTAMPTZ NOT NULL DEFAULT now(), run_id TEXT, refresh_tag TEXT,
    dashboard TEXT, kpi_order INT, kpi_name TEXT, kpi_value DOUBLE PRECISION, unit TEXT);
"""
LASTM = "month_date = (SELECT max(month_date) FROM {s}.tcp_zone_daily)"
TCP_KPIS = [
    ("TCP-1 Excursions", 1, "Sensor readings in mart", "rows", "SELECT count(*) FROM {s}.fact_sensor_reading"),
    ("TCP-1 Excursions", 2, "Temperature excursions (all history)", "count",
     "SELECT count(*) FROM {s}.tcp_excursions WHERE excursion_type IN ('High temperature','Low temperature','Humidity')"),
    ("TCP-1 Excursions", 3, "Critical storage excursions (all history)", "count",
     "SELECT count(*) FROM {s}.tcp_excursions WHERE asset_type='WarehouseZone' AND severity='Critical'"),
    ("TCP-1 Excursions", 4, "Minutes out of range, latest month", "minutes",
     f"SELECT coalesce(sum(minutes_out_of_range),0) FROM {{s}}.tcp_zone_daily WHERE {LASTM}"),
    ("TCP-1 Excursions", 5, "Cold-room MKT, latest month (C)", "C",
     f"SELECT {MKT.format(s='sum(arrhenius_sum)', n='sum(valid_readings)')} FROM {{s}}.tcp_zone_daily "
     f"WHERE storage_condition='2-8 C' AND {LASTM}"),
    ("TCP-1 Excursions", 6, "Breach rate of valid zone readings %", "%",
     "SELECT 100.0*sum(temp_breach_readings)/nullif(sum(valid_readings),0) FROM {s}.tcp_zone_daily"),
    ("TCP-1 Excursions", 7, "Open alerts (last 7 days of data)", "count",
     "SELECT count(*) FROM {s}.tcp_excursions WHERE alert_status='Open' AND severity IN ('Critical','Major')"),
    ("TCP-2 Carriers", 10, "OTIF % (all shipment lines)", "%", "SELECT 100.0*avg(otif_flag) FROM {s}.tcp_carrier_shipments"),
    ("TCP-2 Carriers", 11, "Freight cost per pack USD", "USD",
     "SELECT sum(freight_cost_usd)/nullif(sum(shipped_packs),0) FROM {s}.tcp_carrier_shipments"),
    ("TCP-2 Carriers", 12, "Freight cost per mile USD", "USD",
     "SELECT sum(freight_cost_usd)/nullif(sum(distance_miles),0) FROM {s}.tcp_carrier_shipments"),
    ("TCP-2 Carriers", 13, "Shipments with shock events %", "%",
     "SELECT 100.0*count(DISTINCT shipment_id) FILTER (WHERE shock_events>0)/nullif(count(DISTINCT shipment_id),0) FROM {s}.tcp_carrier_shipments"),
    ("TCP-2 Carriers", 14, "Lowest carrier OTIF %", "%",
     "SELECT min(v) FROM (SELECT 100.0*avg(otif_flag) v FROM {s}.tcp_carrier_shipments GROUP BY carrier_name) x"),
    ("TCP-3 Traceability", 20, "Batches traced", "count", "SELECT count(*) FROM {s}.tcp_batch_integrity"),
    ("TCP-3 Traceability", 21, "Batches to quarantine", "count",
     "SELECT count(*) FROM {s}.tcp_batch_integrity WHERE release_decision='Quarantine'"),
    ("TCP-3 Traceability", 22, "Batches to investigate", "count",
     "SELECT count(*) FROM {s}.tcp_batch_integrity WHERE release_decision='Investigate'"),
    ("TCP-3 Traceability", 23, "Compliant batches %", "%",
     "SELECT 100.0*avg(CASE WHEN integrity_status='Compliant' THEN 1 ELSE 0 END) FROM {s}.tcp_batch_integrity"),
    ("TCP-3 Traceability", 24, "Value on hand in quarantine batches USD", "USD",
     "SELECT coalesce(sum(value_on_hand_usd),0) FROM {s}.tcp_batch_integrity WHERE release_decision='Quarantine'"),
    ("Refresh", 30, "Reading partitions (months)", "count",
     "SELECT count(*) FROM pg_inherits i JOIN pg_class p ON p.oid=i.inhparent JOIN pg_namespace n ON n.oid=p.relnamespace "
     "WHERE p.relname='fact_sensor_reading' AND n.nspname='{s}'"),
    ("Refresh", 31, "Readings streamed by micro-batch", "rows",
     "SELECT count(*) FROM {s}.fact_sensor_reading WHERE ingest_mode='stream'"),
]


def _pg_columns(con, sql):
    return [(n, PG_TYPE.get(str(t).split("(")[0].upper(), "NUMERIC" if str(t).upper().startswith("DECIMAL") else "TEXT"))
            for n, t, *_ in con.execute(f"DESCRIBE ({sql})").fetchall()]


def ensure_ops():
    ensure_sdi_ops()
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(OPS_DDL)


def publish(run_id: str = None, refresh_tag: str = None) -> dict:
    run_id = run_id or f"TCPBI-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    ensure_ops()
    t_all = time.perf_counter()
    stage = Path(WORK_DIR) / f"tcpbi_{run_id.replace(':', '_').replace('+', '_')}"
    stage.mkdir(parents=True, exist_ok=True)
    plan = [(t, f"SELECT * FROM {t}") for t in TCP_STAR_TABLES] + list(TCP_BI_TABLES.items()) + \
           [(PARTITIONED, f"SELECT * EXCLUDE (event_month) FROM {PARTITIONED}")]
    specs = {}
    with mart_lock():
        con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
        con.execute("SET TimeZone = 'UTC'")
        for name, sql in plan:
            t0 = time.perf_counter()
            cols = _pg_columns(con, sql)
            f = stage / f"{name}.csv"
            con.execute(f"COPY ({sql}) TO '{f}' (HEADER, DELIMITER ',', NULLSTR '\\N')")
            specs[name] = (cols, f, time.perf_counter() - t0)
        tag = con.execute("""SELECT refresh_tag FROM (SELECT DISTINCT refresh_tag FROM fact_sensor_reading) t
                             WHERE refresh_tag IS NOT NULL ORDER BY CASE WHEN refresh_tag='BASE' THEN 0 ELSE
                             coalesce(TRY_CAST(regexp_extract(refresh_tag, '[0-9]+') AS INTEGER), 0) END DESC LIMIT 1""").fetchone()[0]
        if refresh_tag and refresh_tag != tag:
            log.warning("trigger said refresh_tag=%s but the newest telemetry is %s - using %s", refresh_tag, tag, tag)
        # data as of = latest warehouse-zone reading (continuous monitoring); in-transit loggers of shipments dispatched
        # late in a month keep reporting into the following weeks, so they would overstate how current the data is
        as_of, n_read, n_dev = con.execute("SELECT max(event_ts_utc) FILTER (WHERE asset_type = 'WarehouseZone'), count(*), "
                                           "count(DISTINCT device_key) FROM fact_sensor_reading").fetchone()
        months = [r[0] for r in con.execute("SELECT DISTINCT event_month FROM fact_sensor_reading ORDER BY 1").fetchall()]
        n_exc = con.execute("SELECT count(*) FROM fact_excursion").fetchone()[0]
        n_b = con.execute("SELECT count(*) FROM fact_batch_integrity").fetchone()[0]
        con.close()
    new = f"{TCP_SCHEMA}_new"
    total = 0
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {new} CASCADE; CREATE SCHEMA {new}")
        for name, (cols, f, extract_s) in specs.items():
            t0 = time.perf_counter()
            coldef = ", ".join(f"{n} {t}" for n, t in cols)
            if name == PARTITIONED:
                cur.execute(f"CREATE TABLE {new}.{name} ({coldef}) PARTITION BY RANGE (event_ts_utc)")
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
                        (run_id, f"{TCP_SCHEMA}.{name}", n, round(extract_s + time.perf_counter() - t0, 3)))
            os.remove(f)
        cur.execute(f"""CREATE VIEW {new}.tcp_refresh_history AS
            SELECT refresh_id, published_at, refresh_tag, data_as_of, sensor_readings, reading_partitions, devices,
                   excursions, batches, rows_published, publish_seconds, publishes
            FROM (SELECT *, count(*) OVER (PARTITION BY refresh_tag) publishes,
                         row_number() OVER (PARTITION BY refresh_tag ORDER BY published_at DESC) rn
                  FROM ops.tcp_bi_refresh_log) t WHERE rn = 1""")
        cur.execute(f"""CREATE VIEW {new}.tcp_kpi_history AS
            SELECT DISTINCT ON (refresh_tag, kpi_name) refresh_tag, dashboard, kpi_order, kpi_name, kpi_value, unit, snapshot_ts
            FROM ops.tcp_kpi_snapshot ORDER BY refresh_tag, kpi_name, snapshot_ts DESC""")
        cur.execute(f"""CREATE VIEW {new}.tcp_microbatch_runs AS
            SELECT finished_at, refresh_tag, file_name, offset_from, offset_to, events_sent, events_ingested,
                   events_malformed, microbatches, remaining_events, seconds, events_per_sec FROM ops.iot_microbatch_log""")
        cur.execute(f"""CREATE VIEW {new}.tcp_alert_feed AS
            SELECT first_alerted_at, refresh_tag, severity, asset_type, excursion_type, location, start_ts_utc,
                   duration_minutes, max_deviation_c, affected_value_usd FROM ops.tcp_alerts""")
        cur.execute("ANALYZE")
        cur.execute(f"DROP SCHEMA IF EXISTS {TCP_SCHEMA}_old CASCADE")
        cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (TCP_SCHEMA,))
        if cur.fetchone():
            cur.execute(f"ALTER SCHEMA {TCP_SCHEMA} RENAME TO {TCP_SCHEMA}_old")
        cur.execute(f"ALTER SCHEMA {new} RENAME TO {TCP_SCHEMA}")
        cur.execute(f"DROP SCHEMA IF EXISTS {TCP_SCHEMA}_old CASCADE")
        cur.execute(f"GRANT USAGE ON SCHEMA {TCP_SCHEMA} TO {BI_READER}")
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {TCP_SCHEMA} TO {BI_READER}")
        cur.execute(f"GRANT USAGE ON SCHEMA ops TO {BI_READER}")
        cur.execute("CREATE TABLE IF NOT EXISTS ops.iot_microbatch_log (id BIGSERIAL PRIMARY KEY)")
        cur.execute(f"GRANT SELECT ON ops.tcp_bi_refresh_log, ops.tcp_kpi_snapshot, ops.iot_microbatch_log, ops.tcp_alerts "
                    f"TO {BI_READER}")
        secs = round(time.perf_counter() - t_all, 2)
        cur.execute("""INSERT INTO ops.tcp_bi_refresh_log (run_id, refresh_tag, data_as_of, sensor_readings, reading_partitions,
                       devices, excursions, batches, tables_published, rows_published, publish_seconds)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id, tag, as_of, n_read, len(months), n_dev, n_exc, n_b, len(specs), total, secs))
    try:
        stage.rmdir()
    except OSError:
        pass
    return {"run_id": run_id, "refresh_tag": tag, "data_as_of": str(as_of), "tables": len(specs), "rows": total,
            "partitions": len(months), "seconds": secs}


def snapshot_kpis(run_id: str = None, refresh_tag: str = None) -> dict:
    ensure_ops()
    if refresh_tag is None:
        refresh_tag = pg_query("SELECT refresh_tag FROM ops.tcp_bi_refresh_log ORDER BY refresh_id DESC LIMIT 1")[0][0]
    out = {}
    with pg_conn() as c, c.cursor() as cur:
        for dash, order, name, unit, sql in TCP_KPIS:
            cur.execute(sql.format(s=TCP_SCHEMA))
            v = cur.fetchone()[0]
            v = float(v) if v is not None else None
            out[name] = v
            cur.execute("""INSERT INTO ops.tcp_kpi_snapshot (run_id, refresh_tag, dashboard, kpi_order, kpi_name, kpi_value, unit)
                           VALUES (%s,%s,%s,%s,%s,%s,%s)""", (run_id, refresh_tag, dash, order, name, v, unit))
    return out


if __name__ == "__main__":
    print(publish())
    print(snapshot_kpis())
