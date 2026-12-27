"""Builds Project.Phase.3/Phase.3.DWH.Excel.xlsx - the complete data-warehouse workbook of the Phase 3 Traceability &
Cold Chain Performance (TCP) mart - from the live state. Run after BASE + R1 + R2:  python scripts/build_phase3_dwh_excel.py"""
import sys
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2
from openpyxl.chart import BarChart, Reference

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from sdi.config import PG_DSN, DUCKDB_PATH
from sdi.warehouse.telemetry import SENSOR_PARQUET, SHOCK_G, MKT_DH_R, GAP_FACTOR
from sdi.ingestion.iot_microbatch import MICROBATCH, MAX_EVENTS_PER_RUN
from sdi.query.tcp_queries import QUERIES
from xlsx_kit import Book, section, note, label, fcell, inp, image, chart_style

OUT = ROOT / "Project.Phase.3" / "Phase.3.DWH.Excel.xlsx"
FIG = ROOT / "Project.Phase.3" / "figures"
pg = psycopg2.connect(PG_DSN)
q = lambda s: pd.read_sql(s, pg)
duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
duck.execute("SET TimeZone = 'UTC'")
d = lambda s: duck.execute(s).fetchdf()
B = Book()
TCP_TABLES = ["fact_sensor_reading", "fact_thermal_exposure_hourly", "fact_excursion", "bridge_excursion_lot",
              "fact_batch_integrity", "dim_device", "dim_vehicle", "dim_storage_zone"]
CUM = {"BASE": "('BASE')", "R1": "('BASE','R1')", "R2": "('BASE','R1','R2')"}

# ============================================================================================= 00 Cover
ws = B.sheet("00_Cover", "Phase.3.DWH.Excel — End-to-End Traceability & Cold Chain Performance (TCP) data warehouse",
             "Phase 3 · Data Analytics & Warehousing, Fall 2026 · built from the live pipeline after BASE → R1 → R2")
r = section(ws, 4, "Group members")
gm = pd.read_csv(ROOT / "group_members.csv", dtype=str)
r = B.write_df(ws, gm.rename(columns={"name": "Name", "student_id": "ERP / Student ID"}), r, name="group")
r = section(ws, r, "What Phase 3 delivers")
for t in ["A third data mart (TCP) in the same DuckDB warehouse, sharing dim_date, dim_medicine (SCD2), dim_warehouse, "
          "dim_storage_zone, dim_lot and dim_carrier with Phases 1-2, plus the Phase 2 shipment fact (carrier OTIF / freight).",
          f"High-frequency micro-batch DAG (tcp_03, every 2 minutes): streams queued IoT sensor logs through the ingestion API "
          f"({MICROBATCH} events per micro-batch, up to {MAX_EVENTS_PER_RUN:,} per run), then validates, loads and aggregates.",
          "Dynamic range validation: every reading is checked against the allowed limits of the medicine on the shipment or the "
          "storage condition of the zone (not the logger's own setting); deviation, breach, limit-mismatch and validity flags.",
          "Hourly thermal exposure table (device × hour): minutes out of range, degree-minutes outside range and mean kinetic "
          "temperature (MKT) stored as additive Arrhenius sums.",
          "Excursion detection + alerting, and end-to-end traceability: batch → shipment → in-transit logger → warehouse lots → "
          "zone loggers, with a release decision per batch.",
          "Refreshed twice: BASE (history to 2025-12-31, batch) → R1 → R2 (January and February 2026, streamed by micro-batch)."]:
    r = note(ws, r, "• " + t, cols=8)
r += 1
r = section(ws, r, "Contents")
toc_row = r
ws.column_dimensions["A"].width = 30

# ============================================================================================= 01 Problem
ws = B.sheet("01_Problem_Design", "Business problem → questions → warehouse design", "Why the TCP mart exists")
r = note(ws, 4, "PROBLEM: regulators require proof that every batch of medicine stayed inside its allowed temperature range "
                "from release to dispensing. Sensor logs, shipment records and warehouse lots live in different systems, so "
                "excursions are noticed late, the affected batches cannot be traced quickly, and carriers are not judged on "
                "cold-chain quality.", cols=8, bold=True, color="1F3864", size=10)
r += 1
qm = pd.DataFrame([
    ("Which zones / vehicles left the allowed range, when and for how long?", "fact_sensor_reading (dynamic flags), fact_thermal_exposure_hourly, fact_excursion"),
    ("How much thermal stress did stock accumulate?", "minutes out of range, degree-minutes, MKT (hourly table)"),
    ("Which batches and lots were exposed? Release, investigate or quarantine?", "bridge_excursion_lot, fact_batch_integrity"),
    ("Which carriers deliver on time, in full, cheaply and gently?", "fact_shipment_line (Phase 2) + in-transit telemetry (shock events)"),
    ("Is the sensor stream arriving and is the data trustworthy?", "ops.iot_microbatch_log, ops.tcp_validation_log, ops.tcp_partition_log"),
], columns=["Business question", "Where it lives in the warehouse"])
r = B.write_df(ws, qm, r, name="qmap", widths={"Business question": 60, "Where it lives in the warehouse": 80}, wrap=tuple(qm.columns))
r = section(ws, r, "Design decisions")
for t in ["Readings are immutable events → transaction-grain fact, insert-or-ignore on SensorReadingID (re-runs are safe).",
          "Hourly snapshot table maintained incrementally: only the device-hours touched by a micro-batch are rebuilt.",
          "MKT is not additive, so the table stores Σ exp(-ΔH/RT) and the count of valid readings; any roll-up computes "
          "MKT = 10000 / -ln(Σ/n) - 273.15 exactly.",
          "Excursions = gaps-and-islands over consecutive out-of-range readings of one device (a gap of more than 4 sampling "
          "intervals or a change of type closes the episode).",
          "Allowed limits come from the conformed medicine dimension (SCD2 version valid at the reading time) or from the zone's "
          "storage condition derived from the medicine master, so a mis-configured logger is caught (limit_mismatch_flag).",
          "Cold rooms that exist only in the sensor network are added to the conformed dim_storage_zone (Type 1)."]:
    r = note(ws, r, "• " + t, cols=8)

# ============================================================================================= 02 Architecture
ws = B.sheet("02_Architecture_DAGs", "Architecture and Airflow DAGs (Phase 3)", "Layers, DAGs, tasks and triggers")
arch = pd.DataFrame([
    ("Oversampling", "sdi_00_data_generator", "Generates one month of 07 sensor logs per refresh (zone loggers every 3 h, one logger per new shipment); publishes them to stream_queue/iot/"),
    ("Ingestion (history)", "sdi_01_batch_ingestion", "BASE IoT history (293,425 readings) loaded by batch into staging"),
    ("Ingestion (live)", "tcp_03 · stream_sensor_microbatch", f"Every 2 minutes: next ≤ {MAX_EVENTS_PER_RUN:,} queued events → ingestion API in micro-batches of {MICROBATCH} → validated → staging"),
    ("Conformed dims", "sdi_03_transform / inv_03_inventory_transform", "dim_medicine, dim_date, dim_warehouse, dim_storage_zone, dim_lot, dim_carrier, fact_shipment_line"),
    ("Transform (TCP)", "tcp_03_telemetry_microbatch", "validate → readings → hourly exposure → excursions + alerts → batch integrity → reconcile"),
    ("Query layer", "tcp_04_query_layer", "6 cold-chain questions × 4 tiers, equivalence check → ops.query_log"),
    ("BI serving", "tcp_06_bi_refresh", "tcp_bi schema (atomic swap, range-partitioned readings), KPI snapshot, Superset sync + warm-up"),
    ("Orchestration", "sdi_99_refresh_cycle", "generate → batch → stream → SDI → IER → TCP (drain) → query layers → BI of all three marts"),
], columns=["Layer", "DAG / task", "What it does"])
r = B.write_df(ws, arch, 4, name="arch", widths={"What it does": 110, "DAG / task": 42}, wrap=("What it does",))
r = section(ws, r, "tcp_03_telemetry_microbatch tasks (schedule */2 * * * *)")
tasks = pd.DataFrame([
    (1, "stream_sensor_microbatch", "Streams the next slice of stream_queue/iot/ (cursor in ops.iot_queue_cursor); conf drain=true sends all"),
    (2, "init_telemetry_mart", "DDL 03_telemetry_mart.sql (idempotent), unknown members, ops tables"),
    (3, "extract_telemetry_delta", "@task.short_circuit: staging readings above the TCP watermark → CSV; skips the run if nothing is new"),
    (4, "load_telemetry_dimensions", "dim_device, dim_vehicle, IoT-only zones into dim_storage_zone"),
    (5, "validate_sensor_ranges", "Dynamic range validation → work/validated.parquet + ops.tcp_validation_log"),
    (6, "load_sensor_readings", "INSERT OR IGNORE into fact_sensor_reading; re-export each touched event-month partition to Parquet"),
    (7, "build_thermal_exposure", "Rebuild the device-hours touched in fact_thermal_exposure_hourly"),
    (8, "detect_excursions", "Recompute excursions of the devices touched; exposed lots; Critical / Major → ops.tcp_alerts"),
    (9, "build_batch_integrity", "One row per production batch: transit + storage exposure → status, decision, score"),
    (10, "reconcile_telemetry", "Staging = fact = hourly sums; excursion readings = breach readings; partitions = Parquet; watermark advances only on PASS"),
    (11, "queue_drained → trigger tcp_04 / tcp_06", "Query layer and BI refresh run once the queued refresh is fully streamed"),
], columns=["step", "task", "what it does"])
r = B.write_df(ws, tasks, r, name="tasks", widths={"what it does": 110, "task": 40}, wrap=("what it does",))
image(ws, FIG / "p3_architecture.png", f"A{r + 1}", width=1100)

# ============================================================================================= 03 Source profile
ws = B.sheet("03_Source_Profile", "Source profile: IoT sensor logs in staging", "Rows per refresh and ingest mode, devices, quality")
r = B.write_df(ws, q("""SELECT _refresh_tag AS refresh, _ingest_mode AS ingest_mode, count(*) AS readings, count(DISTINCT device_id) AS devices,
                        min(event_timestamp_utc) AS first_event, max(event_timestamp_utc) AS last_event
                        FROM staging.stg_iot_streaming_data GROUP BY 1, 2 ORDER BY min(_stg_id)"""), 4, name="profile")
for col in ["asset_type", "device_type", "reading_quality", "source_stream", "alert_severity", "temperature_breach_flag",
            "humidity_breach_flag", "late_arrival_flag"]:
    r = B.write_df(ws, q(f"SELECT '{col}' AS attribute, coalesce({col}, '(null)') AS value, count(*) AS readings "
                         f"FROM staging.stg_iot_streaming_data GROUP BY 2 ORDER BY 3 DESC"), r)
r = section(ws, r, "Configured logger limits (as sent by the devices)")
B.write_df(ws, q("""SELECT asset_type, storage_min_temp_c, storage_max_temp_c, max_humidity_pct, count(*) AS readings
                    FROM staging.stg_iot_streaming_data GROUP BY 1,2,3,4 ORDER BY 5 DESC"""), r)

# ============================================================================================= 04 Micro-batch stream
ws = B.sheet("04_MicroBatch_Stream", "Micro-batch streaming of sensor logs (R1, R2)",
             "Every DAG run that streamed events: offsets, events, throughput (ops.iot_microbatch_log)")
mb = q("""SELECT refresh_tag, file_name, started_at, finished_at, offset_from, offset_to, events_sent, events_ingested,
          events_malformed, events_duplicate, microbatches, remaining_events, event_ts_from, event_ts_to, seconds, events_per_sec
          FROM ops.iot_microbatch_log ORDER BY started_at""")
r0 = 4
r = B.write_df(ws, mb, r0, name="mb", blue=("events_sent", "events_ingested", "events_malformed"))
n = len(mb)
if n:
    label(ws, f"R{r0}", "Events streamed"); fcell(ws, f"S{r0}", f"=SUM(G{r0 + 1}:G{r0 + n})", bold=True)
    label(ws, f"R{r0 + 1}", "Events ingested"); fcell(ws, f"S{r0 + 1}", f"=SUM(H{r0 + 1}:H{r0 + n})", bold=True)
    label(ws, f"R{r0 + 2}", "Malformed (rejected)"); fcell(ws, f"S{r0 + 2}", f"=SUM(I{r0 + 1}:I{r0 + n})", bold=True)
    label(ws, f"R{r0 + 3}", "Ingestion rate"); fcell(ws, f"S{r0 + 3}", f"=IF(S{r0}=0,0,S{r0 + 1}/S{r0})", "0.00%", bold=True)
    label(ws, f"R{r0 + 4}", "Avg events / second"); fcell(ws, f"S{r0 + 4}", f"=AVERAGE(P{r0 + 1}:P{r0 + n})", "#,##0", bold=True)
    ws.column_dimensions["R"].width = 22
r = section(ws, r, "Streaming metrics of the IoT sessions (ops.stream_metrics, per session)")
B.write_df(ws, q("""SELECT session_id, min(bucket_ts) AS first_second, max(bucket_ts) AS last_second, sum(events_ingested) AS ingested,
                    sum(events_malformed) AS malformed, sum(events_duplicate) AS duplicates,
                    round((sum(latency_sum_ms)/nullif(sum(events_ingested),0))::numeric, 2) AS avg_latency_ms,
                    round(max(latency_max_ms)::numeric, 1) AS max_latency_ms
                    FROM ops.stream_metrics WHERE session_id LIKE 'S-IOT-%' GROUP BY 1 ORDER BY 2"""), r, name="streamm")

# ============================================================================================= 05 Range validation
ws = B.sheet("05_Range_Validation", "Dynamic range validation", "Limits used, results per run, comparison with the source flags")
r = section(ws, 4, "Allowed limits (data-driven)")
r = B.write_df(ws, d("""SELECT 'zone condition ' || storage_condition AS rule, min(storage_min_temp_c) AS min_temp_c,
                        max(storage_max_temp_c) AS max_temp_c, min(max_humidity_pct) AS max_humidity_pct, count(*) AS medicines_with_condition
                        FROM dim_medicine WHERE is_current AND storage_condition <> 'Unknown' GROUP BY 1
                        UNION ALL SELECT 'shipments: limits of the medicine version valid at the reading time', NULL, NULL, NULL,
                        count(DISTINCT medicine_id) FROM dim_medicine"""), r, widths={"rule": 60})
r = section(ws, r, "Parameters")
label(ws, f"A{r}", "Shock threshold (G)"); inp(ws, f"B{r}", SHOCK_G, "0.0")
label(ws, f"A{r + 1}", "MKT activation energy / R (K)"); inp(ws, f"B{r + 1}", MKT_DH_R)
label(ws, f"A{r + 2}", "Excursion gap (× sampling interval)"); inp(ws, f"B{r + 2}", GAP_FACTOR)
label(ws, f"A{r + 3}", "Physically valid temperature (C)"); inp(ws, f"B{r + 3}", "-30 … 50", "@")
ws.column_dimensions["A"].width = 38
r += 5
r = section(ws, r, "Validation results per run (ops.tcp_validation_log)")
vl = q("""SELECT logged_at, refresh_tag, readings, valid_readings, invalid_readings, dyn_temp_breaches, src_temp_breaches,
          breach_agreement, dyn_humidity_breaches, shock_events, limit_mismatches, late_arrivals, avg_latency_s
          FROM ops.tcp_validation_log ORDER BY logged_at""")
r0 = r
r = B.write_df(ws, vl, r, name="val", blue=tuple(vl.columns[2:]))
label(ws, f"N{r0}", "valid %"); label(ws, f"O{r0}", "agreement with source %"); label(ws, f"P{r0}", "breach rate (valid)")
for i in range(1, len(vl) + 1):
    rr = r0 + i
    fcell(ws, f"N{rr}", f"=IF(C{rr}=0,0,D{rr}/C{rr})", "0.00%")
    fcell(ws, f"O{rr}", f"=IF(C{rr}=0,0,H{rr}/C{rr})", "0.00%")
    fcell(ws, f"P{rr}", f"=IF(D{rr}=0,0,F{rr}/D{rr})", "0.000%")
r = section(ws, r, "Dynamic vs source breach flags (confusion matrix, all readings)")
B.write_df(ws, d("""SELECT CASE WHEN temp_breach_flag=1 THEN 'pipeline: breach' ELSE 'pipeline: ok' END AS pipeline,
                    sum(CASE WHEN src_temp_breach_flag=1 THEN 1 ELSE 0 END) AS source_breach,
                    sum(CASE WHEN src_temp_breach_flag=0 THEN 1 ELSE 0 END) AS source_ok
                    FROM fact_sensor_reading GROUP BY 1 ORDER BY 1"""), r)

# ============================================================================================= 06 Source to target
ws = B.sheet("06_Source_to_Target", "Source-to-target mapping (07 IoT → TCP mart)", "Every source column, its target and the rule")
M = [("SensorReadingID", "fact_sensor_reading.sensor_reading_id", "PK; insert-or-ignore (immutable events)"),
     ("EventTimestampUTC", "event_ts_utc / event_hour_utc / event_date_key / event_month", "UTC; hour bucket; date role key; partition key"),
     ("DeviceID, DeviceType, AssetType, SourceStream", "dim_device", "Type 1; first / last seen"),
     ("WarehouseID, StorageZoneID", "warehouse_key, zone_key", "conformed dims; IoT-only zones added to dim_storage_zone"),
     ("ShipmentID, SSCC18", "shipment_id, vehicle_key, carrier_key, medicine_key", "via fact_shipment_line / dim_vehicle (transport unit)"),
     ("TemperatureC, RelativeHumidityPct, ShockG, Lat/Long, Battery, Signal", "measures", "as is"),
     ("DoorOpenFlag", "door_open_flag", "'Y' → 1"),
     ("StorageMinTempC / StorageMaxTempC / MaxHumidityPct", "logger_* columns", "kept for audit (logger configuration)"),
     ("(medicine / zone condition)", "allowed_min_temp_c, allowed_max_temp_c, allowed_max_humidity_pct, limit_source", "dynamic limits (see 05)"),
     ("TemperatureC vs allowed limits", "temp_deviation_c, temp_breach_flag", "distance outside range; 1 if outside"),
     ("RelativeHumidityPct vs allowed max", "humidity_breach_flag", "1 if above"),
     ("ShockG", "shock_flag", f"1 if > {SHOCK_G} G"),
     ("TemperatureBreachFlag / HumidityBreachFlag / AlertSeverity", "src_* columns", "source flags kept for comparison"),
     ("ReadingQuality + physical range", "valid_flag", "Valid and -30..50 C and 0..100 % RH"),
     ("DataLatencySeconds, LateArrivalFlag", "data_latency_seconds, late_arrival_flag", "as is / 'Y' → 1"),
     ("_ingest_mode (staging)", "ingest_mode", "batch (history) / stream (micro-batch)"),
     ("readings of one device × hour", "fact_thermal_exposure_hourly", "counts, min/avg/max, breach minutes, degree-minutes, Σ exp(-ΔH/RT)"),
     ("consecutive breach readings", "fact_excursion", "gaps-and-islands; severity; exposed lots via bridge"),
     ("03 ProductionBatchID, 04 WarehouseLotID / InboundShipmentID", "fact_batch_integrity, bridge_excursion_lot", "genealogy batch → shipment → lot")]
B.write_df(ws, pd.DataFrame(M, columns=["source column(s)", "target", "rule"]), 4, name="s2t",
           widths={"source column(s)": 60, "target": 60, "rule": 70}, wrap=("source column(s)", "target", "rule"))

# ============================================================================================= 07 Dictionary
ws = B.sheet("07_Data_Dictionary", "Data dictionary (DuckDB TCP mart)", "Every column of every TCP table")
B.write_df(ws, d(f"""SELECT table_name, column_index AS pos, column_name, data_type FROM duckdb_columns()
                     WHERE table_name IN ({','.join(repr(t) for t in TCP_TABLES)}) ORDER BY table_name, column_index"""),
           4, name="dict", widths={"column_name": 30, "table_name": 30})

# ============================================================================================= 08 Dims & facts
ws = B.sheet("08_Dims_Facts", "Dimensions, facts and bus matrix", "Types, grain, load strategy, rows")
cnt = {t: int(d(f"SELECT count(*) n FROM {t}").n[0]) for t in TCP_TABLES}
facts = pd.DataFrame([
    ("fact_sensor_reading", "Transaction", "one sensor reading", "insert-or-ignore; monthly partitions (Parquet + Postgres range)", cnt["fact_sensor_reading"]),
    ("fact_thermal_exposure_hourly", "Periodic snapshot", "device × hour", "rebuild touched device-hours", cnt["fact_thermal_exposure_hourly"]),
    ("fact_excursion", "Event / accumulating", "one excursion episode", "recompute for touched devices", cnt["fact_excursion"]),
    ("bridge_excursion_lot", "Bridge", "excursion × exposed lot", "recompute with excursions", cnt["bridge_excursion_lot"]),
    ("fact_batch_integrity", "Accumulating snapshot", "production batch", "full rebuild (small)", cnt["fact_batch_integrity"]),
    ("dim_device", "Dimension (Type 1)", "IoT logger", "insert new, update last_seen", cnt["dim_device"]),
    ("dim_vehicle", "Dimension (Type 1)", "transport unit (carrier × mode × seal)", "insert new shipments", cnt["dim_vehicle"]),
    ("dim_storage_zone", "Conformed (P2) + enriched", "storage zone", "IoT-only cold rooms added", cnt["dim_storage_zone"]),
], columns=["table", "type", "grain", "load strategy", "rows"])
r0 = 4
r = B.write_df(ws, facts, r0, name="facts", widths={"load strategy": 60, "grain": 36})
label(ws, f"A{r}", "Total TCP rows"); fcell(ws, f"B{r}", f"=SUM(E{r0 + 1}:E{r0 + len(facts)})", bold=True)
r += 2
r = section(ws, r, "Enterprise bus matrix (all three marts)")
bus = pd.DataFrame([
    ("fact_sales (P1)", "X", "X", "X", "", "", "", "", ""), ("fact_hospital_demand (P1)", "X", "X", "", "", "", "", "", ""),
    ("fact_inventory_snapshot (P2)", "X", "X", "X", "X", "X", "", "", ""), ("fact_production_batch (P2)", "X", "X", "", "", "", "", "", ""),
    ("fact_shipment_line (P2)", "X", "X", "X", "", "", "X", "", "X"),
    ("fact_sensor_reading (P3)", "X", "X", "X", "", "X", "X", "X", "X"),
    ("fact_thermal_exposure_hourly (P3)", "X", "X", "X", "", "X", "X", "X", "X"),
    ("fact_excursion (P3)", "X", "X", "X", "X (bridge)", "X", "X", "X", "X"),
    ("fact_batch_integrity (P3)", "X", "X", "", "X", "", "", "", ""),
], columns=["fact", "dim_date", "dim_medicine", "dim_warehouse", "dim_lot", "dim_storage_zone", "dim_carrier", "dim_device", "dim_vehicle"])
B.write_df(ws, bus, r, name="bus")

# ============================================================================================= 09 Exposure & MKT
ws = B.sheet("09_Thermal_Exposure", "Hourly thermal exposure and MKT", "Zone-level exposure from fact_thermal_exposure_hourly")
ze = d(f"""SELECT z.storage_zone_id, z.storage_condition, w.warehouse_id, sum(h.valid_readings) AS valid_readings,
           sum(h.temp_breach_readings) AS breach_readings, round(sum(h.minutes_out_of_range)) AS minutes_out_of_range,
           round(sum(h.degree_minutes_excess), 1) AS degree_minutes, round(sum(h.arrhenius_sum), 12) AS arrhenius_sum
           FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key) JOIN dim_warehouse w USING (warehouse_key)
           GROUP BY 1, 2, 3 ORDER BY 1""")
r0 = 4
B.write_df(ws, ze, r0, name="zexp", blue=("valid_readings", "breach_readings", "minutes_out_of_range", "degree_minutes", "arrhenius_sum"),
           fmts={"arrhenius_sum": "0.000E+00"})
label(ws, f"I{r0}", "MKT (C) by formula"); label(ws, f"J{r0}", "breach rate"); label(ws, f"K{r0}", "hours out of range")
for i in range(1, len(ze) + 1):
    rr = r0 + i
    fcell(ws, f"I{rr}", f"=IF(D{rr}=0,0,{MKT_DH_R:.0f}/-LN(H{rr}/D{rr})-273.15)", "0.00")
    fcell(ws, f"J{rr}", f"=IF(D{rr}=0,0,E{rr}/D{rr})", "0.00%")
    fcell(ws, f"K{rr}", f"=F{rr}/60", "#,##0.0")
r = r0 + len(ze) + 3
note(ws, r, f"MKT = (ΔH/R) / -ln( Σ exp(-ΔH/(R·T)) / n ) - 273.15 with ΔH/R = {MKT_DH_R:.0f} K (ΔH ≈ 83.1 kJ/mol, ICH / USP <1079>). "
            "The formula in column I recomputes it from the stored Arrhenius sum.", cols=10)
r += 2
r = section(ws, r, "Monthly exposure (all zones)")
B.write_df(ws, d("""SELECT event_month, sum(valid_readings) AS valid_readings, sum(temp_breach_readings) AS breach_readings,
                    round(sum(minutes_out_of_range)) AS minutes_out_of_range, round(sum(degree_minutes_excess),1) AS degree_minutes,
                    sum(shock_events) AS shock_events FROM fact_thermal_exposure_hourly GROUP BY 1 ORDER BY 1"""), r, name="mexp")

# ============================================================================================= 10 Excursions
ws = B.sheet("10_Excursions_Alerts", "Excursions and alerts", "Episodes by type and severity; alert register")
r = B.write_df(ws, d("""SELECT asset_type, excursion_type, severity, count(*) AS excursions, round(avg(duration_minutes)) AS avg_minutes,
                        round(max(max_deviation_c), 2) AS max_deviation_c, sum(affected_lots) AS exposed_lot_links
                        FROM fact_excursion GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"""), 4, name="excsum")
r = section(ws, r, "Severity rules")
for t in ["Temperature / humidity: Critical if max deviation ≥ 2 C or duration ≥ 120 min; Major if ≥ 1 C or ≥ 60 min; else Minor.",
          "Shock: Critical if peak ≥ 4 G, else Minor. Critical and Major excursions raise one alert each (ops.tcp_alerts)."]:
    r = note(ws, r, "• " + t, cols=8)
r = section(ws, r, "Alert register (ops.tcp_alerts, latest 60)")
B.write_df(ws, q("""SELECT first_alerted_at, refresh_tag, severity, asset_type, excursion_type, location, start_ts_utc, duration_minutes,
                    max_deviation_c, affected_value_usd FROM ops.tcp_alerts ORDER BY start_ts_utc DESC LIMIT 60"""), r, name="alerts")

# ============================================================================================= 11 Traceability
ws = B.sheet("11_Traceability", "End-to-end traceability and batch integrity", "Batch → shipment → lots → exposure → decision")
bi = d("SELECT integrity_status, release_decision, count(*) AS batches FROM fact_batch_integrity GROUP BY 1, 2 ORDER BY 3 DESC")
r0 = 4
r = B.write_df(ws, bi, r0, name="bistat", blue=("batches",))
label(ws, f"D{r0}", "share")
for i in range(1, len(bi) + 1):
    fcell(ws, f"D{r0 + i}", f"=C{r0 + i}/SUM($C${r0 + 1}:$C${r0 + len(bi)})", "0.0%")
r = section(ws, r, "Rules")
for t in ["Integrity status: Excursion in storage (a lot of the batch sat in a zone during an excursion) › Excursion in transit "
          "(breach readings or WMS temperature-excursion flag on the shipment) › Shock in transit › Compliant.",
          "Release decision: Quarantine (any Critical storage excursion or a ≥ 4 G shock), Investigate (any other exposure), Release.",
          "Integrity score: 100 − 25 × critical − 10 × major − 5 × minor storage excursions − 10 × transit excursions − 15 × critical "
          "shocks − 2 × shock events − 10 × WMS flags (floor 0)."]:
    r = note(ws, r, "• " + t, cols=8)
r = section(ws, r, "Batches to quarantine / investigate (lowest score first, top 60)")
r = B.write_df(ws, d("""SELECT b.production_batch_id, m.generic_name, b.cold_chain_flag, b.shipments, b.lots, b.storage_excursions,
                        b.transit_shock_events, round(b.transit_mkt_c, 2) AS transit_mkt_c, b.integrity_status, b.release_decision,
                        b.integrity_score, b.packs_on_hand, round(b.value_on_hand_usd, 2) AS value_on_hand_usd
                        FROM fact_batch_integrity b JOIN dim_medicine m USING (medicine_key)
                        WHERE b.release_decision <> 'Release' ORDER BY b.integrity_score, b.production_batch_id LIMIT 60"""), r, name="qlist")
r = section(ws, r, "Genealogy sample: batch → shipment → lot")
B.write_df(ws, d("""SELECT l.production_batch_id, l.inbound_shipment_id AS shipment_id, v.carrier_name, v.transport_mode,
                    l.warehouse_lot_id, l.warehouse_id, l.batch_expiry_date,
                    (SELECT count(*) FROM bridge_excursion_lot b WHERE b.lot_key = l.lot_key) AS excursions_exposed
                    FROM dim_lot l LEFT JOIN dim_vehicle v ON v.shipment_id = l.inbound_shipment_id
                    WHERE l.lot_key > 0 ORDER BY excursions_exposed DESC, 1 LIMIT 40"""), r, name="gen")

# ============================================================================================= 12 Partitions
ws = B.sheet("12_Partitions", "Partitioning of the readings fact (by event month)", "Parquet partitions and Postgres range partitions")
pl = q("""SELECT DISTINCT ON (partition_month) partition_month, refresh_tag, partition_rows, rows_inserted, parquet_bytes, seconds, loaded_at
          FROM ops.tcp_partition_log ORDER BY partition_month, loaded_at DESC""")
r0 = 4
r = B.write_df(ws, pl, r0, name="parts", blue=("partition_rows", "parquet_bytes"))
n = len(pl)
label(ws, f"I{r0}", "Partitions"); fcell(ws, f"J{r0}", f"=COUNTA(A{r0 + 1}:A{r0 + n})", bold=True)
label(ws, f"I{r0 + 1}", "Rows"); fcell(ws, f"J{r0 + 1}", f"=SUM(C{r0 + 1}:C{r0 + n})", bold=True)
label(ws, f"I{r0 + 2}", "Parquet MB"); fcell(ws, f"J{r0 + 2}", f"=SUM(E{r0 + 1}:E{r0 + n})/1048576", "#,##0.00", bold=True)
ch = BarChart(); ch.type = "col"; ch.title = "Readings per event-month partition"; ch.style = 10
ch.add_data(Reference(ws, min_col=3, min_row=r0, max_row=r0 + n), titles_from_data=True)
ch.set_categories(Reference(ws, min_col=1, min_row=r0 + 1, max_row=r0 + n)); ch.legend = None
ch.height, ch.width = 7, 20; chart_style(ch)
ws.add_chart(ch, f"I{r0 + 5}")
r = section(ws, r, "Postgres serving layer partitions (tcp_bi.fact_sensor_reading)")
B.write_df(ws, q("""SELECT c.relname AS partition_name, pg_get_expr(c.relpartbound, c.oid) AS bounds, c.reltuples::bigint AS est_rows,
                    pg_total_relation_size(c.oid) AS bytes FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                    JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace ns ON ns.oid = p.relnamespace
                    WHERE p.relname = 'fact_sensor_reading' AND ns.nspname = 'tcp_bi' ORDER BY 1"""), r, name="pgparts")

# ============================================================================================= 13 Transform log
ws = B.sheet("13_Transform_Log", "Transform log (tcp_03) per run", "Every step: rows, seconds, status, details")
tl = q("""SELECT logged_at, refresh_tag, step, target_table, rows_in, rows_inserted, duration_s, status, left(details, 300) AS details
          FROM ops.transform_log WHERE step LIKE 'tcp_%' ORDER BY transform_id""")
r = B.write_df(ws, tl, 4, name="tlog", widths={"details": 90, "target_table": 40})
r = section(ws, r, "Seconds per step and refresh")
B.write_df(ws, tl.pivot_table(index="step", columns="refresh_tag", values="duration_s", aggfunc="sum").reset_index().round(3), r, name="tpiv")

# ============================================================================================= 14 Reconciliation
ws = B.sheet("14_Reconciliation", "Reconciliation tests (staging = mart = serving)", "PASS computed by formula")
mart = lambda s: float(d(s).iloc[0, 0] or 0)
stg = lambda s: float(q(s).iloc[0, 0] or 0)
tests = [
    ("C01", "Sensor readings", stg("SELECT count(DISTINCT sensor_reading_id) FROM staging.stg_iot_streaming_data"),
     mart("SELECT count(*) FROM fact_sensor_reading"), stg("SELECT count(*) FROM tcp_bi.fact_sensor_reading")),
    ("C02", "Hourly table readings = fact readings", mart("SELECT count(*) FROM fact_sensor_reading"),
     mart("SELECT sum(readings) FROM fact_thermal_exposure_hourly"), stg("SELECT sum(readings) FROM tcp_bi.fact_thermal_exposure_hourly")),
    ("C03", "Breach readings: fact = hourly table", mart("SELECT sum(temp_breach_flag*valid_flag) FROM fact_sensor_reading"),
     mart("SELECT sum(temp_breach_readings) FROM fact_thermal_exposure_hourly"), stg("SELECT sum(temp_breach_readings) FROM tcp_bi.tcp_zone_daily")
     + stg("SELECT coalesce(sum(temp_breach_readings),0) FROM tcp_bi.tcp_transit_daily")),
    ("C04", "Excursion readings = temp/humidity breach readings", mart("SELECT count(*) FROM fact_sensor_reading WHERE valid_flag=1 AND (temp_breach_flag=1 OR humidity_breach_flag=1)"),
     mart("SELECT sum(readings) FROM fact_excursion WHERE excursion_type <> 'Shock'"),
     stg("SELECT sum(readings) FROM tcp_bi.tcp_excursions WHERE excursion_type <> 'Shock'")),
    ("C05", "Shock readings = shock excursion readings", mart("SELECT sum(shock_flag) FROM fact_sensor_reading WHERE NOT (valid_flag=1 AND (temp_breach_flag=1 OR humidity_breach_flag=1))"),
     mart("SELECT sum(readings) FROM fact_excursion WHERE excursion_type = 'Shock'"),
     stg("SELECT sum(readings) FROM tcp_bi.tcp_excursions WHERE excursion_type = 'Shock'")),
    ("C06", "Batches traced = production batches", mart("SELECT count(*) FROM fact_production_batch WHERE production_batch_id IS NOT NULL"),
     mart("SELECT count(*) FROM fact_batch_integrity"), stg("SELECT count(*) FROM tcp_bi.tcp_batch_integrity")),
    ("C07", "Partitions: DuckDB months = Parquet = Postgres", mart("SELECT count(DISTINCT event_month) FROM fact_sensor_reading"),
     float(len(list(SENSOR_PARQUET.glob("event_month=*/data.parquet")))),
     stg("SELECT count(*) FROM pg_inherits i JOIN pg_class p ON p.oid=i.inhparent JOIN pg_namespace n ON n.oid=p.relnamespace "
         "WHERE p.relname='fact_sensor_reading' AND n.nspname='tcp_bi'")),
    ("C08", "Parquet rows = fact rows", mart("SELECT count(*) FROM fact_sensor_reading"),
     mart(f"SELECT count(*) FROM read_parquet('{SENSOR_PARQUET}/*/data.parquet', hive_partitioning=true)"),
     stg("SELECT count(*) FROM tcp_bi.fact_sensor_reading")),
    ("C09", "Streamed readings (micro-batch) = ingested events", stg("SELECT coalesce(sum(events_ingested),0) FROM ops.iot_microbatch_log"),
     mart("SELECT count(*) FROM fact_sensor_reading WHERE ingest_mode='stream'"),
     stg("SELECT count(*) FROM tcp_bi.fact_sensor_reading WHERE ingest_mode='stream'")),
    ("C10", "Unknown devices in readings (must be 0)", 0.0, mart("SELECT count(*) FROM fact_sensor_reading WHERE device_key=-1"), 0.0),
]
tdf = pd.DataFrame([dict(test=a, check=b, staging_or_expected=c, duckdb_mart=e, serving_tcp_bi=f) for a, b, c, e, f in tests])
r0 = 4
B.write_df(ws, tdf, r0, widths={"check": 52}, blue=("staging_or_expected", "duckdb_mart", "serving_tcp_bi"))
label(ws, f"F{r0}", "diff staging-mart"); label(ws, f"G{r0}", "diff mart-serving"); label(ws, f"H{r0}", "result")
for i in range(1, len(tdf) + 1):
    rr = r0 + i
    fcell(ws, f"F{rr}", f"=C{rr}-D{rr}", "#,##0.00")
    fcell(ws, f"G{rr}", f"=D{rr}-E{rr}", "#,##0.00")
    fcell(ws, f"H{rr}", f'=IF(AND(ABS(F{rr})<0.5,ABS(G{rr})<0.5),"PASS","FAIL")', "@", bold=True)
label(ws, f"A{r0 + len(tdf) + 2}", "Tests passed")
fcell(ws, f"B{r0 + len(tdf) + 2}", f'=COUNTIF(H{r0 + 1}:H{r0 + len(tdf)},"PASS")&" / {len(tdf)}"', "@", bold=True)
r = r0 + len(tdf) + 4
r = section(ws, r, "Pipeline reconciliation steps (tcp_reconcile, every run)")
B.write_df(ws, q("SELECT logged_at, refresh_tag, status, left(details, 400) AS details FROM ops.transform_log WHERE step='tcp_reconcile' "
                 "ORDER BY transform_id"), r, widths={"details": 120}, wrap=("details",))

# ============================================================================================= 15 Query benchmark
ws = B.sheet("15_Query_Benchmark", "Query layer benchmark (tcp_04): 4 tiers", "Average ms per question and tier; speed-ups by formula")
qb = q("""SELECT query_id, max(business_question) AS question,
          round(avg(exec_ms) FILTER (WHERE tier='oltp_staging')::numeric,2) AS oltp_staging_ms,
          round(avg(exec_ms) FILTER (WHERE tier='star_schema')::numeric,2) AS star_schema_ms,
          round(avg(exec_ms) FILTER (WHERE tier='hourly_aggregate')::numeric,2) AS hourly_aggregate_ms,
          round(avg(exec_ms) FILTER (WHERE tier='lake_parquet_pruned')::numeric,2) AS parquet_pruned_ms,
          count(*) AS executions, count(*) FILTER (WHERE status <> 'SUCCESS') AS failures
          FROM ops.query_log WHERE caller='tcp_benchmark' GROUP BY 1 ORDER BY 1""")
r0 = 4
B.write_df(ws, qb, r0, name="bench", widths={"question": 70}, blue=("oltp_staging_ms", "star_schema_ms", "hourly_aggregate_ms", "parquet_pruned_ms"))
label(ws, f"I{r0}", "hourly vs staging (×)"); label(ws, f"J{r0}", "hourly vs star (×)")
for i in range(1, len(qb) + 1):
    rr = r0 + i
    fcell(ws, f"I{rr}", f'=IF(OR(C{rr}="",E{rr}=""),"n/a",C{rr}/E{rr})', "0.0")
    fcell(ws, f"J{rr}", f'=IF(OR(D{rr}="",E{rr}=""),"n/a",D{rr}/E{rr})', "0.0")
ws.column_dimensions["I"].width = 20; ws.column_dimensions["J"].width = 18
r = r0 + len(qb) + 3
r = section(ws, r, "SQL of each tier")
B.write_df(ws, pd.DataFrame([dict(query=x["id"], tier=t, sql=" ".join(x[t].split())) for x in QUERIES
                             for t in ("oltp_staging", "star_schema", "hourly_aggregate", "lake_parquet_pruned") if t in x]),
           r, widths={"sql": 140}, wrap=("sql",))

# ============================================================================================= 16 Refresh evidence
ws = B.sheet("16_Refresh_Evidence", "Refresh evidence: the TCP mart grew with every refresh",
             "Rows after BASE / R1 / R2 (inputs, blue) and increments (formulas)")
rows = []
for t in ["fact_sensor_reading", "fact_thermal_exposure_hourly", "fact_excursion"]:
    col = "refresh_tag"
    rows.append([t] + [int(d(f"SELECT count(*) FROM {t} WHERE {col} IN {CUM[x]}").iloc[0, 0]) for x in ("BASE", "R1", "R2")])
rows.append(["readings streamed by micro-batch"] + [int(d(f"SELECT count(*) FROM fact_sensor_reading WHERE ingest_mode='stream' "
                                                         f"AND refresh_tag IN {CUM[x]}").iloc[0, 0]) for x in ("BASE", "R1", "R2")])
rows.append(["reading partitions (months)"] + [int(d(f"SELECT count(DISTINCT event_month) FROM fact_sensor_reading WHERE refresh_tag IN {CUM[x]}").iloc[0, 0])
                                               for x in ("BASE", "R1", "R2")])
rows.append(["devices"] + [int(d(f"SELECT count(DISTINCT device_key) FROM fact_sensor_reading WHERE refresh_tag IN {CUM[x]}").iloc[0, 0])
                           for x in ("BASE", "R1", "R2")])
ev = pd.DataFrame(rows, columns=["object", "after BASE", "after R1", "after R2"])
r0 = 4
B.write_df(ws, ev, r0, blue=("after BASE", "after R1", "after R2"), widths={"object": 36})
label(ws, f"E{r0}", "added by R1"); label(ws, f"F{r0}", "added by R2"); label(ws, f"G{r0}", "growth BASE→R2")
for i in range(1, len(ev) + 1):
    rr = r0 + i
    fcell(ws, f"E{rr}", f"=C{rr}-B{rr}"); fcell(ws, f"F{rr}", f"=D{rr}-C{rr}")
    fcell(ws, f"G{rr}", f"=IF(B{rr}=0,0,D{rr}/B{rr}-1)", "0.0%")
ch = BarChart(); ch.type = "col"; ch.title = "Sensor readings after each refresh"; ch.style = 10
ch.add_data(Reference(ws, min_col=2, max_col=4, min_row=r0 + 1, max_row=r0 + 1), from_rows=True, titles_from_data=False)
ch.set_categories(Reference(ws, min_col=2, max_col=4, min_row=r0, max_row=r0)); ch.legend = None
ch.height, ch.width = 7, 14; chart_style(ch)
ws.add_chart(ch, f"I{r0}")
r = r0 + len(ev) + 3
r = section(ws, r, "Serving-layer publishes (ops.tcp_bi_refresh_log)")
B.write_df(ws, q("SELECT * FROM ops.tcp_bi_refresh_log ORDER BY refresh_id"), r, name="tcprl")

# ============================================================================================= 17 Storage
ws = B.sheet("17_Storage", "Storage footprint of the TCP tables", "Rows per table after each refresh (sdi_05_storage_metrics)")
st = q("""SELECT DISTINCT ON (refresh_tag, table_name) refresh_tag, layer, table_name, row_count, size_mb
          FROM ops.storage_snapshot WHERE refresh_tag IS NOT NULL AND table_name IN ({}, 'stg_iot_streaming_data')
          ORDER BY refresh_tag, table_name, snapshot_ts DESC""".format(",".join(repr(t) for t in TCP_TABLES)))
piv = st.pivot_table(index=["layer", "table_name"], columns="refresh_tag", values="row_count", aggfunc="max").reset_index()
B.write_df(ws, piv, 4, name="stor")

# ============================================================================================= 18 Samples & assumptions
ws = B.sheet("18_Sample_Rows", "Sample rows", "First rows of the latest data in each TCP fact")
r = 4
for t, sql in [("fact_sensor_reading (latest streamed)", "SELECT * FROM fact_sensor_reading ORDER BY event_ts_utc DESC LIMIT 15"),
               ("fact_thermal_exposure_hourly (latest)", "SELECT * FROM fact_thermal_exposure_hourly ORDER BY event_hour_utc DESC LIMIT 15"),
               ("fact_excursion (latest)", "SELECT * FROM fact_excursion ORDER BY start_ts_utc DESC LIMIT 15"),
               ("fact_batch_integrity (sample)", "SELECT * FROM fact_batch_integrity ORDER BY integrity_score LIMIT 15")]:
    r = section(ws, r, t)
    r = B.write_df(ws, d(sql), r, max_w=22)
ws = B.sheet("19_Assumptions", "Assumptions and design decisions (DWH)", "Explicit assumptions behind the TCP mart")
B.write_df(ws, pd.DataFrame([
    ("A01", "BASE sensor history is loaded by batch; every later refresh is streamed by the 2-minute micro-batch DAG."),
    ("A02", "Allowed range = limits of the medicine carried (version valid at the reading time) for shipments; for zones, the "
            "range of the zone's storage condition taken from the medicine master (2-8 C → 2..8 C / 75 % RH, 15-25 C → 15..25 C / 65 % RH)."),
    ("A03", "Readings with ReadingQuality = Suspect or physically impossible values are kept but excluded from exposure, "
            "excursions and MKT (valid_flag = 0)."),
    ("A04", "Minutes out of range = breach readings × the device's median sampling interval (capped at 60 min per reading)."),
    ("A05", f"Shock event = shock > {SHOCK_G} G; Critical shock ≥ 4 G."),
    ("A06", "A lot is exposed to a storage excursion if it had stock in that zone on any day of the excursion."),
    ("A07", "dim_vehicle represents the sealed transport unit of a shipment (no fleet ids exist in the source)."),
    ("A08", "Each refresh adds one month (R1 = January 2026, R2 = February 2026); history is never rewritten."),
], columns=["ID", "Assumption"]), 4, name="assume", widths={"Assumption": 140}, wrap=("Assumption",))

B.toc_sheet(B.wb["00_Cover"], toc_row)
B.save(OUT)
print("saved", OUT, len(B.wb.sheetnames), "sheets")
