"""Phase 2 - Inventory, Expiry & Replenishment (IER) data mart: staging -> DuckDB star schema.

Tasks (called by dags/inv_03_inventory_transform.py, each under the cross-process mart lock):
  init_inventory_mart        DDL (idempotent) + ops tables
  extract_inventory_delta    staging rows above the IER watermark -> CSV hand-off; returns the snapshot months touched
  load_inventory_dimensions  plant, carrier, storage zone, lot, inventory profile (junk); enrich conformed dim_warehouse
  load_production_batches    accumulating snapshot (upsert on ManufacturingOrderID)
  load_shipment_lines        accumulating snapshot (upsert on ShipmentID + line)
  load_snapshot_partition    DAILY SNAPSHOT EXTRACTION: one snapshot month = one partition, rebuilt from committed
                             staging (delete + insert, idempotent) and exported to Hive-partitioned Parquet
  build_inventory_metrics    agg_inventory_daily: days of cover, stockout risk band, FEFO %, expiry buckets
  reconcile_inventory        staging vs mart checks; advances the IER watermark only if all pass
"""
import json
import time
import datetime as dt

from ..config import PROJECT_ROOT, WORK_DIR, PARQUET_DIR
from ..db import pg_conn, pg_query, duck_conn, mart_lock
from ..sources import SOURCES
from .transform import log_step, locked, snake, init_mart

IER_SOURCES = {"02_manufacturing_data": "stg_manufacturing_data",
               "03_manufacturer_delivery_data": "stg_manufacturer_delivery_data",
               "04_warehouse_data": "stg_warehouse_data"}
DUCK_TYPES = {"text": "VARCHAR", "bigint": "BIGINT", "double": "DOUBLE", "date": "DATE", "timestamp": "TIMESTAMPTZ"}
OVERSTOCK_COVER_DAYS = 180
OUTFLOW_WINDOW_DAYS = 28
SNAP_PARQUET = PARQUET_DIR / "fact_inventory_snapshot"

OPS_DDL = """
CREATE TABLE IF NOT EXISTS ops.inv_watermark (staging_table TEXT PRIMARY KEY, last_stg_id BIGINT NOT NULL DEFAULT 0,
                                              updated_at TIMESTAMPTZ DEFAULT now());
INSERT INTO ops.inv_watermark (staging_table) VALUES ('stg_manufacturing_data'), ('stg_manufacturer_delivery_data'),
       ('stg_warehouse_data') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS ops.inv_partition_log (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, refresh_tag TEXT, partition_month TEXT, snapshot_days INT, rows_loaded BIGINT,
    closing_packs BIGINT, deleted_rows BIGINT, parquet_bytes BIGINT, seconds NUMERIC, loaded_at TIMESTAMPTZ DEFAULT now());
"""


def _manifest_path(run_id):
    d = WORK_DIR / f"inv_{run_id}"
    d.mkdir(parents=True, exist_ok=True)
    return d / "manifest.json"


def _manifest(run_id):
    return json.loads(_manifest_path(run_id).read_text())


def _cols(name):
    return {snake(c): DUCK_TYPES[t] for c, t in SOURCES[name].columns}


def _csv_view(con, view, file, name, extra=None):
    cols = _cols(name)
    cols.update(extra or {"_stg_id": "BIGINT", "_batch_id": "VARCHAR", "_refresh_tag": "VARCHAR"})
    spec = ", ".join(f"'{k}': '{v}'" for k, v in cols.items())
    con.execute(f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT * FROM read_csv('{file}', header=true, "
                f"columns={{{spec}}}, nullstr='\\N', quote='\"', escape='\"')")
    return view


# ================================================================================================== tasks
def init_inventory_mart():
    init_mart()                                   # conformed dims (dim_date, dim_medicine, dim_warehouse ...) exist
    with mart_lock():
        con = duck_conn()
        con.execute((PROJECT_ROOT / "sql/duckdb/02_inventory_mart.sql").read_text())
        for t, v in {"dim_plant": "(-1,'UNKNOWN',NULL,'Unknown')", "dim_carrier": "(-1,'UNKNOWN','Unknown')",
                     "dim_storage_zone": "(-1,'UNKNOWN',NULL,'Unknown','Unknown')",
                     "dim_lot": "(-1,'UNKNOWN',NULL,NULL,NULL,NULL,NULL,NULL,NULL)",
                     "dim_inventory_profile": "(-1,'Unknown','Unknown','Unknown','Unknown')"}.items():
            k = con.execute(f"DESCRIBE {t}").fetchone()[0]
            if con.execute(f"SELECT count(*) FROM {t} WHERE {k} = -1").fetchone()[0] == 0:
                con.execute(f"INSERT INTO {t} VALUES {v}")
        con.close()
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(OPS_DDL)
    SNAP_PARQUET.mkdir(parents=True, exist_ok=True)


def extract_inventory_delta(run_id: str, refresh_tag: str = None) -> dict:
    """New committed staging rows above the IER watermark -> CSV; returns the snapshot months that changed."""
    t0 = time.perf_counter()
    marks = dict(pg_query("SELECT staging_table, last_stg_id FROM ops.inv_watermark"))
    manifest = {"run_id": run_id, "refresh_tag": refresh_tag, "tables": {}, "months": []}
    with pg_conn() as c, c.cursor() as cur:
        for name, table in IER_SOURCES.items():
            lo = marks.get(table, 0)
            cur.execute(f"SELECT coalesce(max(_stg_id),0) FROM staging.{table}")   # rows committed by ingestion
            hi = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM staging.{table} WHERE _stg_id > {lo} AND _stg_id <= {hi}")
            n = cur.fetchone()[0]
            info = {"from_id": lo, "to_id": hi, "rows": n, "staging_table": table}
            if name != "04_warehouse_data":         # snapshots are pulled per partition, not through a CSV
                cols = list(_cols(name)) + ["_stg_id", "_batch_id", "_refresh_tag"]
                f = _manifest_path(run_id).parent / f"{name}.csv"
                with open(f, "w") as fh:
                    cur.copy_expert(f"COPY (SELECT {','.join(cols)} FROM staging.{table} WHERE _stg_id > {lo} "
                                    f"AND _stg_id <= {hi} ORDER BY _stg_id) TO STDOUT WITH (FORMAT csv, HEADER, "
                                    f"NULL '\\N')", fh)
                info["file"] = str(f)
            else:
                cur.execute(f"""SELECT to_char(snapshot_date, 'YYYY-MM') m, count(*) FROM staging.{table}
                                WHERE _stg_id > {lo} AND _stg_id <= {hi} AND snapshot_date IS NOT NULL
                                GROUP BY 1 ORDER BY 1""")
                info["months"] = {m: k for m, k in cur.fetchall()}
                manifest["months"] = list(info["months"])
            manifest["tables"][name] = info
    if refresh_tag is None:      # tag of the newest data in this delta (watcher / schedule runs carry no tag)
        tags = pg_query("SELECT DISTINCT _refresh_tag FROM staging.stg_warehouse_data WHERE _stg_id > %s",
                        (manifest["tables"]["04_warehouse_data"]["from_id"],))
        tags = sorted([t for (t,) in tags if t], key=lambda t: (t != "BASE", t))
        manifest["refresh_tag"] = tags[-1] if tags else None
    _manifest_path(run_id).write_text(json.dumps(manifest, indent=2))
    log_step(run_id, manifest["refresh_tag"], "ier_extract_delta", "work/inv_*/*.csv",
             rows_in=sum(v["rows"] for v in manifest["tables"].values()), t0=t0,
             details=json.dumps({k: v["rows"] for k, v in manifest["tables"].items()} | {"months": manifest["months"]}))
    return {"run_id": run_id, "refresh_tag": manifest["refresh_tag"], "months": manifest["months"],
            "rows": {k: v["rows"] for k, v in manifest["tables"].items()}}


@locked
def load_inventory_dimensions(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn()
    mf = _csv_view(con, "d_mfg", m["tables"]["02_manufacturing_data"]["file"], "02_manufacturing_data")
    dl = _csv_view(con, "d_dlv", m["tables"]["03_manufacturer_delivery_data"]["file"], "03_manufacturer_delivery_data")
    wtab = m["tables"]["04_warehouse_data"]
    stats = {}

    def ins(table, sql):
        b = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        con.execute(sql)
        stats[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] - b

    ins("dim_plant", f"""INSERT INTO dim_plant
        SELECT nextval('seq_plant_key'), p.plant_id, p.gln, p.name FROM (
            SELECT origin_plant_id plant_id, any_value(origin_plant_gln) gln, any_value(origin_plant_name) name
            FROM {dl} GROUP BY 1
            UNION ALL SELECT DISTINCT plant_id, NULL, NULL FROM {mf}
                      WHERE plant_id NOT IN (SELECT origin_plant_id FROM {dl})) p
        WHERE p.plant_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM dim_plant d WHERE d.plant_id = p.plant_id)""")
    con.execute(f"""UPDATE dim_plant SET plant_gln = s.gln, plant_name = s.name
                    FROM (SELECT origin_plant_id id, any_value(origin_plant_gln) gln, any_value(origin_plant_name) name
                          FROM {dl} GROUP BY 1) s WHERE dim_plant.plant_id = s.id AND dim_plant.plant_name IS NULL""")
    ins("dim_carrier", f"""INSERT INTO dim_carrier
        SELECT nextval('seq_carrier_key'), carrier_id, any_value(carrier_name) FROM {dl}
        WHERE carrier_id IS NOT NULL AND carrier_id NOT IN (SELECT carrier_id FROM dim_carrier) GROUP BY carrier_id""")
    # conformed warehouse dim: new ids (if any) + Phase 2 capacity attributes (Type 1 overwrite)
    ins("dim_warehouse", f"""INSERT INTO dim_warehouse (warehouse_key, warehouse_id, warehouse_gln, warehouse_name,
                                                        city, state_code, geography_key)
        SELECT nextval('seq_warehouse_key'), w.destination_warehouse_id, w.destination_warehouse_gln,
               w.destination_warehouse_name, w.destination_city, w.destination_state, coalesce(g.geography_key, -1)
        FROM (SELECT DISTINCT ON (destination_warehouse_id) * FROM {dl}) w
        LEFT JOIN dim_geography g ON g.city = w.destination_city AND g.state_code = w.destination_state
        WHERE NOT EXISTS (SELECT 1 FROM dim_warehouse d WHERE d.warehouse_id = w.destination_warehouse_id)""")
    # snapshot-derived attributes come straight from committed staging (small GROUP BY in Postgres)
    zones = pg_query(f"""SELECT storage_zone_id, max(warehouse_id), max(storage_condition)
                         FROM staging.stg_warehouse_data WHERE _stg_id <= {wtab['to_id']} AND storage_zone_id IS NOT NULL
                         GROUP BY 1""")
    wh = pg_query(f"""SELECT warehouse_id, max(warehouse_total_capacity_packs), count(DISTINCT storage_zone_id),
                             count(DISTINCT storage_zone_id) FILTER (WHERE storage_condition = '2-8 C')
                      FROM staging.stg_warehouse_data WHERE _stg_id <= {wtab['to_id']} GROUP BY 1""")
    lots = pg_query(f"""SELECT warehouse_lot_id, max(production_batch_id), max(inbound_shipment_id),
                               max(inbound_shipment_line_number), max(medicine_id), max(warehouse_id),
                               max(batch_expiry_date), min(snapshot_date)
                        FROM staging.stg_warehouse_data WHERE _stg_id > {wtab['from_id']} AND _stg_id <= {wtab['to_id']}
                          AND warehouse_lot_id IS NOT NULL GROUP BY 1""")
    con.execute("CREATE TEMP TABLE z (id VARCHAR, wh VARCHAR, cond VARCHAR)")
    con.executemany("INSERT INTO z VALUES (?,?,?)", zones)
    ins("dim_storage_zone", """INSERT INTO dim_storage_zone SELECT nextval('seq_zone_key'), id, wh,
             CASE WHEN cond = '2-8 C' THEN 'Cold (2-8 C)' ELSE 'Ambient' END, cond FROM z
             WHERE NOT EXISTS (SELECT 1 FROM dim_storage_zone d WHERE d.storage_zone_id = z.id)""")
    con.execute("CREATE TEMP TABLE wcap (id VARCHAR, cap BIGINT, zones INT, cold INT)")
    con.executemany("INSERT INTO wcap VALUES (?,?,?,?)", wh)
    con.execute("""UPDATE dim_warehouse SET total_capacity_packs = wcap.cap, storage_zones = wcap.zones,
                          cold_chain_zones = wcap.cold,
                          warehouse_type = CASE WHEN wcap.cold * 2 >= wcap.zones THEN 'Cold chain hub' ELSE 'Regional DC' END
                   FROM wcap WHERE dim_warehouse.warehouse_id = wcap.id""")
    con.execute("""UPDATE dim_warehouse SET census_region = g.census_region FROM dim_geography g
                   WHERE g.geography_key = dim_warehouse.geography_key AND dim_warehouse.census_region IS NULL""")
    con.execute("CREATE TEMP TABLE l (id VARCHAR, b VARCHAR, s VARCHAR, ln INT, med VARCHAR, wh VARCHAR, ex DATE, f DATE)")
    con.executemany("INSERT INTO l VALUES (?,?,?,?,?,?,?,?)", lots)
    ins("dim_lot", """INSERT INTO dim_lot SELECT nextval('seq_lot_key'), id, b, s, ln, med, wh, ex, f FROM l
                      WHERE NOT EXISTS (SELECT 1 FROM dim_lot d WHERE d.warehouse_lot_id = l.id)""")
    prof = pg_query(f"""SELECT DISTINCT inventory_status, warehouse_activity_status, cycle_count_performed_flag,
                               CASE WHEN batch_expiry_date - snapshot_date <= 0 THEN 'Expired'
                                    WHEN batch_expiry_date - snapshot_date <= 30 THEN '0-30 days'
                                    WHEN batch_expiry_date - snapshot_date <= 60 THEN '31-60 days'
                                    WHEN batch_expiry_date - snapshot_date <= 90 THEN '61-90 days'
                                    WHEN batch_expiry_date - snapshot_date <= 180 THEN '91-180 days'
                                    ELSE '>180 days' END
                        FROM staging.stg_warehouse_data WHERE _stg_id > {wtab['from_id']} AND _stg_id <= {wtab['to_id']}""")
    con.execute("CREATE TEMP TABLE p (a VARCHAR, b VARCHAR, c VARCHAR, d VARCHAR)")
    con.executemany("INSERT INTO p VALUES (?,?,?,?)", prof)
    ins("dim_inventory_profile", """INSERT INTO dim_inventory_profile SELECT nextval('seq_inventory_profile_key'), a, b, c, d
        FROM p WHERE NOT EXISTS (SELECT 1 FROM dim_inventory_profile d0 WHERE d0.inventory_status IS NOT DISTINCT FROM p.a
             AND d0.warehouse_activity_status IS NOT DISTINCT FROM p.b AND d0.cycle_count_performed IS NOT DISTINCT FROM p.c
             AND d0.expiry_bucket = p.d)""")
    con.close()
    log_step(run_id, m["refresh_tag"], "ier_load_dimensions", ",".join(stats), inserted=sum(stats.values()), t0=t0,
             details=json.dumps(stats))
    return stats


MED_KEY = """LEFT JOIN dim_medicine m ON m.medicine_id = {s}.medicine_id AND {d} BETWEEN m.effective_from AND m.effective_to
             LEFT JOIN (SELECT medicine_id, arg_min(medicine_key, effective_from) k FROM dim_medicine GROUP BY 1) fv
                    ON fv.medicine_id = {s}.medicine_id"""
DK = "CAST(strftime({c}, '%Y%m%d') AS INT)"


@locked
def load_production_batches(run_id: str) -> int:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn()
    v = _csv_view(con, "d_mfg", m["tables"]["02_manufacturing_data"]["file"], "02_manufacturing_data")
    con.execute(f"""INSERT OR REPLACE INTO fact_production_batch
        SELECT s.manufacturing_order_id, s.production_batch_id, coalesce(m.medicine_key, fv.k, -1), coalesce(p.plant_key, -1),
               {DK.format(c='s.order_date')}, {DK.format(c='s.planned_start_date')}, {DK.format(c='s.planned_completion_date')},
               {DK.format(c='s.actual_start_date')}, {DK.format(c='s.actual_completion_date')},
               {DK.format(c='s.batch_release_date')}, {DK.format(c='s.expiry_date')},
               s.demand_signal_source, s.planning_run_type, s.manufacturing_priority, s.batch_status,
               s.quality_test_status, s.delay_reason, CASE WHEN s.deviation_flag = 'Y' THEN 1 ELSE 0 END,
               s.deviation_category, s.planned_quantity_packs, s.actual_quantity_packs, s.rejected_quantity_packs,
               s.released_quantity_packs, s.yield_pct, s.setup_hours, s.run_hours, s.downtime_hours, s.delay_days,
               date_diff('day', s.order_date, s.batch_release_date), s.manufacturing_lead_time_days,
               s.total_manufacturing_cost_usd, s.cost_per_released_pack_usd,
               date_diff('day', s.batch_release_date, s.expiry_date), s._refresh_tag, s._batch_id, now()
        FROM (SELECT * FROM {v} QUALIFY row_number() OVER (PARTITION BY manufacturing_order_id ORDER BY _stg_id DESC) = 1) s
        {MED_KEY.format(s='s', d='s.order_date')}
        LEFT JOIN dim_plant p ON p.plant_id = s.plant_id""")
    n = m["tables"]["02_manufacturing_data"]["rows"]
    con.close()
    log_step(run_id, m["refresh_tag"], "ier_load_fact_production_batch", "fact_production_batch", rows_in=n,
             inserted=n, t0=t0)
    return n


@locked
def load_shipment_lines(run_id: str) -> int:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    con = duck_conn()
    v = _csv_view(con, "d_dlv", m["tables"]["03_manufacturer_delivery_data"]["file"], "03_manufacturer_delivery_data")
    flag = "CASE WHEN s.{c} = 'Y' THEN 1 ELSE 0 END"
    con.execute(f"""INSERT OR REPLACE INTO fact_shipment_line
        SELECT s.shipment_id, s.shipment_line_number, s.sscc18, s.manufacturing_order_id, s.production_batch_id,
               coalesce(m.medicine_key, fv.k, -1), coalesce(p.plant_key, -1), coalesce(w.warehouse_key, -1),
               coalesce(c.carrier_key, -1),
               {DK.format(c='s.dispatch_date')}, {DK.format(c='s.promised_delivery_date')},
               {DK.format(c='s.actual_delivery_date')},
               s.transport_mode, s.shipment_status, s.delivery_exception_reason,
               {flag.format(c='cold_chain_required_flag')}, {flag.format(c='temperature_excursion_flag')},
               s.shipped_quantity_packs, s.received_quantity_packs, s.damaged_quantity_packs, s.short_quantity_packs,
               s.distance_miles, s.transit_hours, {flag.format(c='on_time_delivery_flag')},
               {flag.format(c='in_full_delivery_flag')}, {flag.format(c='otif_flag')},
               date_diff('day', s.promised_delivery_date, s.actual_delivery_date), s.freight_cost_usd,
               s._refresh_tag, s._batch_id, now()
        FROM (SELECT * FROM {v} QUALIFY row_number() OVER (PARTITION BY shipment_id, shipment_line_number
                                                         ORDER BY _stg_id DESC) = 1) s
        {MED_KEY.format(s='s', d='s.dispatch_date')}
        LEFT JOIN dim_plant p ON p.plant_id = s.origin_plant_id
        LEFT JOIN dim_warehouse w ON w.warehouse_id = s.destination_warehouse_id
        LEFT JOIN dim_carrier c ON c.carrier_id = s.carrier_id""")
    n = m["tables"]["03_manufacturer_delivery_data"]["rows"]
    con.close()
    log_step(run_id, m["refresh_tag"], "ier_load_fact_shipment_line", "fact_shipment_line", rows_in=n, inserted=n, t0=t0)
    return n


def load_snapshot_partition(run_id: str, month: str) -> dict:
    """Daily snapshot extraction for one partition (snapshot month): the WHOLE month is re-read from committed
    staging and swapped into the fact (delete + insert in one DuckDB transaction), then written to Parquet."""
    m = _manifest(run_id)
    hi = m["tables"]["04_warehouse_data"]["to_id"]
    t0 = time.perf_counter()
    cols = list(_cols("04_warehouse_data")) + ["_batch_id", "_refresh_tag"]
    f = _manifest_path(run_id).parent / f"snap_{month}.csv"
    with pg_conn() as c, c.cursor() as cur, open(f, "w") as fh:
        cur.copy_expert(f"""COPY (SELECT {','.join(cols)} FROM staging.stg_warehouse_data
                            WHERE _stg_id <= {hi} AND to_char(snapshot_date, 'YYYY-MM') = '{month}')
                            TO STDOUT WITH (FORMAT csv, HEADER, NULL '\\N')""", fh)
    with mart_lock():
        con = duck_conn()
        v = _csv_view(con, "d_snap", f, "04_warehouse_data", {"_batch_id": "VARCHAR", "_refresh_tag": "VARCHAR"})
        flag = "CASE WHEN s.{c} = 'Y' THEN 1 ELSE 0 END"
        con.execute("BEGIN")
        deleted = con.execute("SELECT count(*) FROM fact_inventory_snapshot WHERE snapshot_month = ?", [month]).fetchone()[0]
        con.execute("DELETE FROM fact_inventory_snapshot WHERE snapshot_month = ?", [month])
        con.execute(f"""INSERT INTO fact_inventory_snapshot
            WITH s AS (SELECT *, batch_expiry_date - snapshot_date AS dte FROM {v}
                       QUALIFY row_number() OVER (PARTITION BY inventory_snapshot_id ORDER BY _batch_id DESC) = 1)
            SELECT s.inventory_snapshot_id, {DK.format(c='s.snapshot_date')}, {DK.format(c='s.batch_expiry_date')},
                   coalesce(l.lot_key, -1), coalesce(m.medicine_key, fv.k, -1), coalesce(w.warehouse_key, -1),
                   coalesce(z.zone_key, -1), coalesce(ip.inventory_profile_key, -1),
                   s.snapshot_date, strftime(s.snapshot_date, '%Y-%m'), s.dte,
                   s.opening_quantity_packs, s.received_quantity_packs, s.putaway_quantity_packs,
                   s.quarantine_quantity_packs, s.available_quantity_packs, s.reserved_quantity_packs,
                   s.picked_quantity_packs, s.shipped_quantity_packs, s.transfer_in_quantity_packs,
                   s.transfer_out_quantity_packs, s.damaged_quantity_packs, s.expired_quantity_packs,
                   s.adjustment_quantity_packs, s.closing_quantity_packs,
                   {flag.format(c='stockout_flag')}, {flag.format(c='near_expiry_flag')},
                   {flag.format(c='fefo_compliance_flag')}, s.cycle_count_variance_packs, s.dock_to_stock_hours,
                   s.order_picking_accuracy_pct, s.allocated_bin_capacity_packs,
                   coalesce(m.wholesale_price_usd, cur.wholesale_price_usd),
                   s.closing_quantity_packs * coalesce(m.wholesale_price_usd, cur.wholesale_price_usd),
                   s._refresh_tag, s._batch_id, now()
            FROM s
            {MED_KEY.format(s='s', d='s.snapshot_date')}
            LEFT JOIN dim_medicine cur ON cur.medicine_id = s.medicine_id AND cur.is_current
            LEFT JOIN dim_lot l ON l.warehouse_lot_id = s.warehouse_lot_id
            LEFT JOIN dim_warehouse w ON w.warehouse_id = s.warehouse_id
            LEFT JOIN dim_storage_zone z ON z.storage_zone_id = s.storage_zone_id
            LEFT JOIN dim_inventory_profile ip ON ip.inventory_status IS NOT DISTINCT FROM s.inventory_status
                 AND ip.warehouse_activity_status IS NOT DISTINCT FROM s.warehouse_activity_status
                 AND ip.cycle_count_performed IS NOT DISTINCT FROM s.cycle_count_performed_flag
                 AND ip.expiry_bucket = CASE WHEN s.dte <= 0 THEN 'Expired' WHEN s.dte <= 30 THEN '0-30 days'
                                             WHEN s.dte <= 60 THEN '31-60 days' WHEN s.dte <= 90 THEN '61-90 days'
                                             WHEN s.dte <= 180 THEN '91-180 days' ELSE '>180 days' END""")
        rows, closing, days = con.execute("""SELECT count(*), sum(closing_packs), count(DISTINCT snapshot_date)
                                             FROM fact_inventory_snapshot WHERE snapshot_month = ?""", [month]).fetchone()
        con.execute("COMMIT")
        pdir = SNAP_PARQUET / f"snapshot_month={month}"
        pdir.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY (SELECT * EXCLUDE (snapshot_month) FROM fact_inventory_snapshot WHERE snapshot_month = '{month}' "
                    f"ORDER BY snapshot_date, warehouse_key, medicine_key) TO '{pdir}/data.parquet' (FORMAT parquet, "
                    f"COMPRESSION zstd)")
        con.close()
    f.unlink(missing_ok=True)
    pbytes = (pdir / "data.parquet").stat().st_size
    secs = round(time.perf_counter() - t0, 3)
    with pg_conn() as c, c.cursor() as cur:
        cur.execute("""INSERT INTO ops.inv_partition_log (run_id, refresh_tag, partition_month, snapshot_days, rows_loaded,
                       closing_packs, deleted_rows, parquet_bytes, seconds) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id, m["refresh_tag"], month, days, rows, closing, deleted, pbytes, secs))
    log_step(run_id, m["refresh_tag"], "ier_load_snapshot_partition", f"fact_inventory_snapshot[{month}]",
             rows_in=rows, inserted=rows, updated=deleted, t0=t0, details=json.dumps({"partition": month, "days": days}))
    return {"month": month, "rows": rows, "replaced": deleted}


METRICS_SQL = """
INSERT INTO agg_inventory_daily
WITH base AS (
    SELECT f.*, l.batch_expiry_date, w.warehouse_id, md.medicine_id
    FROM fact_inventory_snapshot f
    JOIN dim_lot l USING (lot_key) JOIN dim_warehouse w USING (warehouse_key) JOIN dim_medicine md USING (medicine_key)
    WHERE f.snapshot_date >= DATE '{lo}' - INTERVAL {win} DAY),
pick AS (   -- earliest expiry among lots that could have been picked that day (Available / Near expiry with stock)
    SELECT b.*, min(CASE WHEN ip.inventory_status IN ('Available', 'Near expiry') AND b.opening_packs + b.received_packs > 0
                         THEN b.batch_expiry_date END) OVER (PARTITION BY b.warehouse_id, b.medicine_id, b.snapshot_date) AS fefo_expiry
    FROM base b JOIN dim_inventory_profile ip USING (inventory_profile_key)),
day AS (
    SELECT snapshot_date, warehouse_id, medicine_id, any_value(warehouse_key) warehouse_key, count(*) lots,
           sum(closing_packs) closing_packs, sum(available_packs) available_packs, sum(reserved_packs) reserved_packs,
           sum(quarantine_packs) quarantine_packs, sum(picked_packs) picked_packs,
           sum(shipped_packs + transfer_out_packs) outflow_packs, sum(received_packs) received_packs,
           sum(expired_packs) expired_packs, sum(damaged_packs) damaged_packs, sum(bin_capacity_packs) bin_capacity_packs,
           sum(closing_value_usd) closing_value_usd,
           sum(closing_packs) FILTER (WHERE days_to_expiry <= 0) exp_expired_packs,
           sum(closing_packs) FILTER (WHERE days_to_expiry BETWEEN 1 AND 30) exp_0_30_packs,
           sum(closing_packs) FILTER (WHERE days_to_expiry BETWEEN 31 AND 60) exp_31_60_packs,
           sum(closing_packs) FILTER (WHERE days_to_expiry BETWEEN 61 AND 90) exp_61_90_packs,
           sum(closing_packs) FILTER (WHERE days_to_expiry BETWEEN 91 AND 180) exp_91_180_packs,
           sum(closing_packs) FILTER (WHERE days_to_expiry > 180) exp_over_180_packs,
           sum(closing_value_usd) FILTER (WHERE days_to_expiry <= 0) exp_expired_value_usd,
           sum(closing_value_usd) FILTER (WHERE days_to_expiry BETWEEN 1 AND 30) exp_0_30_value_usd,
           sum(closing_value_usd) FILTER (WHERE days_to_expiry BETWEEN 31 AND 60) exp_31_60_value_usd,
           sum(closing_value_usd) FILTER (WHERE days_to_expiry BETWEEN 61 AND 90) exp_61_90_value_usd,
           min(days_to_expiry) FILTER (WHERE closing_packs > 0) min_days_to_expiry,
           sum(days_to_expiry * closing_packs) / nullif(sum(closing_packs) FILTER (WHERE days_to_expiry IS NOT NULL), 0) weighted_dte,
           sum(stockout_flag) stockout_lots,
           sum(picked_packs * fefo_compliant_flag) wms_fefo_picked_packs,
           sum(picked_packs) FILTER (WHERE fefo_expiry IS NULL OR batch_expiry_date <= fefo_expiry) fefo_picked_packs,
           max(refresh_tag) refresh_tag
    FROM pick GROUP BY 1, 2, 3),
lead AS (SELECT w.warehouse_id, avg(s.transit_hours) / 24.0 transit_days
         FROM fact_shipment_line s JOIN dim_warehouse w USING (warehouse_key) GROUP BY 1),
win AS (
    SELECT d.*, avg(outflow_packs) OVER (PARTITION BY warehouse_id, medicine_id ORDER BY snapshot_date
                                         RANGE BETWEEN INTERVAL {win1} DAY PRECEDING AND CURRENT ROW) avg_daily_outflow
    FROM day d)
SELECT w.snapshot_date, strftime(w.snapshot_date, '%Y-%m'), w.warehouse_key, mc.medicine_key, w.warehouse_id, w.medicine_id,
       w.lots, w.closing_packs, w.available_packs, w.reserved_packs, w.quarantine_packs, w.picked_packs, w.outflow_packs,
       w.received_packs, w.expired_packs, w.damaged_packs, w.bin_capacity_packs, w.closing_value_usd,
       coalesce(w.exp_expired_packs,0), coalesce(w.exp_0_30_packs,0), coalesce(w.exp_31_60_packs,0),
       coalesce(w.exp_61_90_packs,0), coalesce(w.exp_91_180_packs,0), coalesce(w.exp_over_180_packs,0),
       coalesce(w.exp_expired_value_usd,0), coalesce(w.exp_0_30_value_usd,0), coalesce(w.exp_31_60_value_usd,0),
       coalesce(w.exp_61_90_value_usd,0), w.min_days_to_expiry, w.weighted_dte, w.stockout_lots,
       w.wms_fefo_picked_packs, w.fefo_picked_packs,
       w.avg_daily_outflow, cov.days_of_cover, rp.reorder_point_days, mc.safety_stock_days,
       CASE WHEN w.available_packs <= 0 THEN 'Stockout'
            WHEN cov.days_of_cover > {over} OR w.closing_packs > w.bin_capacity_packs THEN 'Overstock'
            WHEN cov.days_of_cover < rp.reorder_point_days THEN 'High risk'
            WHEN cov.days_of_cover < rp.reorder_point_days + mc.safety_stock_days THEN 'Medium risk'
            ELSE 'Healthy' END,
       CASE WHEN w.available_packs > 0 AND (cov.days_of_cover > {over} OR w.closing_packs > w.bin_capacity_packs)
            THEN 1 ELSE 0 END,
       CASE WHEN w.available_packs <= 0 THEN 1 ELSE 0 END,
       w.refresh_tag
FROM win w
JOIN dim_medicine mc ON mc.medicine_id = w.medicine_id AND mc.is_current
LEFT JOIN lead ld ON ld.warehouse_id = w.warehouse_id
CROSS JOIN LATERAL (SELECT mc.manufacturing_lead_time_days + coalesce(ld.transit_days, 2) AS reorder_point_days) rp
CROSS JOIN LATERAL (SELECT CASE WHEN w.avg_daily_outflow > 0 THEN w.available_packs / w.avg_daily_outflow
                                WHEN w.available_packs > 0 THEN 9999 END AS days_of_cover) cov
WHERE w.snapshot_date >= DATE '{lo}'
"""


@locked
def build_inventory_metrics(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    if not m["months"]:
        log_step(run_id, m["refresh_tag"], "ier_build_metrics", "agg_inventory_daily", t0=t0, details="no new snapshots")
        return {"rows": 0}
    lo = f"{min(m['months'])}-01"
    con = duck_conn()
    con.execute("BEGIN")
    con.execute(f"DELETE FROM agg_inventory_daily WHERE snapshot_date >= DATE '{lo}'")
    con.execute(METRICS_SQL.format(lo=lo, win=OUTFLOW_WINDOW_DAYS, win1=OUTFLOW_WINDOW_DAYS - 1, over=OVERSTOCK_COVER_DAYS))
    n = con.execute(f"SELECT count(*) FROM agg_inventory_daily WHERE snapshot_date >= DATE '{lo}'").fetchone()[0]
    bands = dict(con.execute(f"SELECT stock_risk_band, count(*) FROM agg_inventory_daily WHERE snapshot_date >= DATE '{lo}' "
                             "GROUP BY 1").fetchall())
    con.execute("COMMIT")
    con.close()
    log_step(run_id, m["refresh_tag"], "ier_build_metrics", "agg_inventory_daily", inserted=n, t0=t0,
             details=json.dumps({"from": lo, "risk_bands": bands}))
    return {"rows": n, "from": lo, "risk_bands": bands}


@locked
def reconcile_inventory(run_id: str) -> dict:
    m = _manifest(run_id)
    t0 = time.perf_counter()
    T = m["tables"]
    con = duck_conn(read_only=True)
    checks = {}
    stg = pg_query(f"SELECT count(DISTINCT inventory_snapshot_id), sum(closing_quantity_packs) FROM staging.stg_warehouse_data "
                   f"WHERE _stg_id <= {T['04_warehouse_data']['to_id']} AND snapshot_date IS NOT NULL")[0]
    mart = con.execute("SELECT count(*), sum(closing_packs) FROM fact_inventory_snapshot").fetchone()
    checks["snapshot_rows"] = (int(stg[0]), int(mart[0]))
    checks["snapshot_closing_packs"] = (int(stg[1] or 0), int(mart[1] or 0))
    checks["agg_vs_fact_closing_packs"] = (int(mart[1] or 0),
                                           int(con.execute("SELECT sum(closing_packs) FROM agg_inventory_daily").fetchone()[0] or 0))
    stg_p = pg_query(f"SELECT count(DISTINCT manufacturing_order_id), sum(released_quantity_packs) FROM staging.stg_manufacturing_data "
                     f"WHERE _stg_id <= {T['02_manufacturing_data']['to_id']}")[0]
    checks["production_orders"] = (int(stg_p[0]), con.execute("SELECT count(*) FROM fact_production_batch").fetchone()[0])
    stg_s = pg_query(f"SELECT count(DISTINCT (shipment_id, shipment_line_number)), sum(received_quantity_packs) "
                     f"FROM staging.stg_manufacturer_delivery_data WHERE _stg_id <= {T['03_manufacturer_delivery_data']['to_id']}")[0]
    mart_s = con.execute("SELECT count(*), sum(received_packs) FROM fact_shipment_line").fetchone()
    checks["shipment_lines"] = (int(stg_s[0]), int(mart_s[0]))
    checks["shipment_received_packs"] = (int(stg_s[1] or 0), int(mart_s[1] or 0))
    months = [r[0] for r in con.execute("SELECT DISTINCT snapshot_month FROM fact_inventory_snapshot ORDER BY 1").fetchall()]
    parquet = sorted(p.name.split("=")[1] for p in SNAP_PARQUET.glob("snapshot_month=*") if (p / "data.parquet").exists())
    checks["parquet_partitions"] = (len(months), len([p for p in parquet if p in months]))
    unknown = {c: con.execute(f"SELECT count(*) FROM fact_inventory_snapshot WHERE {c} = -1").fetchone()[0]
               for c in ("lot_key", "medicine_key", "warehouse_key", "zone_key", "inventory_profile_key")}
    con.close()
    failed = [k for k, (a, b) in checks.items() if a != b]
    status = "SUCCESS" if not failed else "FAILED"
    log_step(run_id, m["refresh_tag"], "ier_reconcile", "fact_inventory_snapshot,fact_production_batch,fact_shipment_line",
             t0=t0, status=status, details=json.dumps({"checks": checks, "unknown_member_rows": unknown, "failed": failed}))
    if failed:
        raise RuntimeError(f"IER reconciliation failed: {failed} -> {checks}")
    with pg_conn() as c, c.cursor() as cur:
        for info in T.values():
            cur.execute("UPDATE ops.inv_watermark SET last_stg_id=%s, updated_at=now() WHERE staging_table=%s",
                        (info["to_id"], info["staging_table"]))
    return {"checks": checks, "unknown_member_rows": unknown, "partitions": len(months)}


def run_all(run_id: str = None, refresh_tag: str = None):
    run_id = run_id or f"IER-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    init_inventory_mart()
    out = extract_inventory_delta(run_id, refresh_tag)
    load_inventory_dimensions(run_id)
    load_production_batches(run_id)
    load_shipment_lines(run_id)
    for mo in out["months"]:
        load_snapshot_partition(run_id, mo)
    build_inventory_metrics(run_id)
    return reconcile_inventory(run_id)
