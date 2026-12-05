"""Builds Project.Phase.2/Phase.2.DWH.Excel.xlsx - the complete data-warehouse workbook of the Phase 2 Inventory,
Expiry & Replenishment (IER) mart - from the live state (staging, DuckDB mart, ops logs, Parquet, inv_bi).
Run after a BASE + R1 + R2 cycle:  python scripts/build_phase2_dwh_excel.py  (then recalculate formulas)."""
import sys
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2
from openpyxl.chart import BarChart, LineChart, Reference
from openpyxl.styles import Font

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from sdi.config import PG_DSN, DUCKDB_PATH
from sdi.warehouse.inventory import SNAP_PARQUET, OVERSTOCK_COVER_DAYS, OUTFLOW_WINDOW_DAYS
from sdi.query.inv_queries import QUERIES
from xlsx_kit import Book, section, note, label, fcell, inp, image, chart_style, FONT

OUT = ROOT / "Project.Phase.2" / "Phase.2.DWH.Excel.xlsx"
FIG = ROOT / "Project.Phase.2" / "figures"
pg = psycopg2.connect(PG_DSN)
q = lambda s: pd.read_sql(s, pg)
duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
d = lambda s: duck.execute(s).fetchdf()
B = Book()
TAGS = ["BASE", "R1", "R2"]
SRC = ("02_manufacturing_data", "03_manufacturer_delivery_data", "04_warehouse_data")
STG = {"02_manufacturing_data": "stg_manufacturing_data", "03_manufacturer_delivery_data": "stg_manufacturer_delivery_data",
       "04_warehouse_data": "stg_warehouse_data"}
IER_TABLES = ["fact_inventory_snapshot", "fact_production_batch", "fact_shipment_line", "agg_inventory_daily", "dim_lot",
              "dim_storage_zone", "dim_plant", "dim_carrier", "dim_inventory_profile", "dim_warehouse", "dim_medicine",
              "dim_date"]

# =================================================================================================== 00 Cover
ws = B.sheet("00_Cover", "Phase.2.DWH.Excel — Inventory, Expiry & Replenishment (IER) data warehouse",
             "Phase 2 · Data Analytics & Warehousing, Fall 2026 · built from the live pipeline after BASE → R1 → R2")
r = section(ws, 4, "Group members")
gm = pd.read_csv(ROOT / "group_members.csv", dtype=str)
r = B.write_df(ws, gm.rename(columns={"name": "Name", "student_id": "ERP / Student ID"}), r, name="group")
r = section(ws, r, "What Phase 2 delivers")
for t in ["A second data mart (IER) in the same DuckDB warehouse, sharing the conformed dimensions dim_date, dim_medicine "
          "(SCD2) and dim_warehouse with the Phase 1 SDI mart → ready for the Phase 4 fact constellation.",
          "3 facts: daily inventory snapshot (periodic snapshot, lot × day, partitioned by snapshot month), production batch "
          "and shipment line (accumulating snapshots) + agg_inventory_daily carrying the dynamic metrics.",
          "Airflow: inv_03 (daily snapshot extraction with one dynamically-mapped task per partition), inv_04 (4-tier query "
          "benchmark incl. partition pruning), inv_06 (Postgres serving schema with a range-partitioned fact + Superset).",
          "Dynamic metrics: Days Remaining Shelf Life, Stockout Risk (days of cover vs reorder point), FEFO Compliance % "
          "(WMS-reported and strict re-computed), 30/60/90-day expiry exposure in USD.",
          "Refreshed twice: BASE (2023-01 → 2025-12) → R1 (+ Jan 2026) → R2 (+ Feb 2026); evidence in 14_Refresh_Evidence."]:
    r = note(ws, r, "• " + t, cols=8)
r += 1
r = section(ws, r, "Contents")
toc_row = r
ws.column_dimensions["A"].width = 30

# =================================================================================================== 01 Problem
ws = B.sheet("01_Problem_Design", "Business problem → questions → warehouse design",
             "Why the IER mart exists and how each design choice answers a business question")
r = note(ws, 4, "PROBLEM: regional warehouses run out of some medicines while overstocking others, and stock expires on the "
                "shelf. Nobody sees stock levels, days of cover, expiry exposure and picking discipline together, and the "
                "replenishment pipeline (plant → carrier → warehouse) is judged on planned, not actual, lead times.",
         cols=8, bold=True, color="1F3864", size=10)
r += 1
qm = pd.DataFrame([
    ("Which warehouse × medicine positions are about to stock out?", "agg_inventory_daily.days_of_cover vs reorder_point_days",
     "fact_inventory_snapshot (daily grain), fact_shipment_line (transit), dim_medicine (lead time, safety stock)"),
    ("Where is cash tied up in excess stock?", "stock_risk_band = Overstock (>180 days cover or > bin capacity)",
     "fact_inventory_snapshot.closing_value_usd, bin_capacity_packs"),
    ("How much stock expires before it is sold, where, and for how much?", "days_to_expiry buckets 0-30/31-60/61-90 × value",
     "fact_inventory_snapshot.days_to_expiry, dim_lot.batch_expiry_date, dim_inventory_profile.expiry_bucket"),
    ("Do warehouses pick first-expired-first-out?", "FEFO % (WMS flag) and strict FEFO % (re-computed)",
     "fact_inventory_snapshot.picked_packs, fefo_compliant_flag, dim_lot expiry; agg_inventory_daily.fefo_picked_packs"),
    ("Is replenishment fast and reliable?", "order-to-release days, yield, OTIF, transit hours",
     "fact_production_batch, fact_shipment_line, dim_plant, dim_carrier"),
    ("Did the warehouse change with new data?", "rows / partitions / KPIs per refresh",
     "ops.inv_partition_log, ops.transform_log, ops.inv_bi_refresh_log"),
], columns=["Business question", "Metric", "Where it lives in the warehouse"])
r = B.write_df(ws, qm, r, name="qmap", widths={"Business question": 50, "Metric": 50, "Where it lives in the warehouse": 70},
               wrap=tuple(qm.columns))
r = section(ws, r, "Design decisions")
for t in ["Periodic snapshot (not transactions) for inventory: the WMS gives one row per lot per day; stock is semi-additive "
          "(sum across lots/warehouses, average across days).",
          "Accumulating snapshots for production and shipments: one row per order/line updated as milestones happen "
          "(upsert on the natural key).",
          "Conformed dimensions are owned by the Phase 1 transform; Phase 2 only enriches dim_warehouse (capacity, zones, "
          "type, census region - Type 1).",
          "Monthly partitions of the snapshot fact: each refresh writes only its new month(s); a partition is rebuilt from "
          "staging in one transaction (idempotent re-runs), mirrored to Hive-partitioned Parquet and to a Postgres "
          "range-partitioned table in the serving layer.",
          "Metrics are materialised in agg_inventory_daily (warehouse × medicine × day) because days of cover needs a "
          "trailing 28-day window and FEFO needs the cross-lot earliest expiry of the same day."]:
    r = note(ws, r, "• " + t, cols=8)

# =================================================================================================== 02 Architecture
ws = B.sheet("02_Architecture_DAGs", "Architecture and Airflow DAGs (Phase 2)", "Layers, DAGs, tasks and triggers")
arch = pd.DataFrame([
    ("Oversampling", "sdi_00_data_generator", "Generates 1 month of new 02/03/04 rows per refresh with lineage batch → shipment → lot"),
    ("Ingestion (batch)", "sdi_01_batch_ingestion + file-watcher", "Landing files → validated Postgres staging (rejects to rejects.rejected_rows)"),
    ("Conformed dims", "sdi_03_transform", "dim_date, dim_medicine (SCD2), dim_warehouse, dim_geography; then triggers inv_03"),
    ("Transform (IER)", "inv_03_inventory_transform", "Daily snapshot extraction (mapped per partition), dims, facts, metrics, reconcile"),
    ("Query layer", "inv_04_query_layer", "7 inventory questions × 4 tiers, equivalence check → ops.query_log"),
    ("Storage metrics", "sdi_05_storage_metrics", "Rows / MB / date coverage of staging + every mart table, Parquet footprint"),
    ("BI serving", "inv_06_bi_refresh", "inv_bi schema (atomic swap, range-partitioned fact), KPI snapshot, Superset sync + warm-up"),
    ("Orchestration", "sdi_99_refresh_cycle", "One click: generate → batch → stream → SDI → IER → query → BI (both marts)"),
], columns=["Layer", "DAG", "What it does"])
r = B.write_df(ws, arch, 4, name="arch", widths={"What it does": 100})
r = section(ws, r, "inv_03_inventory_transform tasks")
tasks = pd.DataFrame([
    (1, "init_inventory_mart", "@task", "DDL 02_inventory_mart.sql (idempotent), unknown members, ops.inv_watermark / inv_partition_log"),
    (2, "extract_inventory_delta", "@task.short_circuit", "Staging rows above the IER watermark → CSV hand-off; lists changed snapshot months; skips the DAG if nothing new"),
    (3, "load_inventory_dimensions", "@task", "dim_plant, dim_carrier, dim_storage_zone, dim_lot, dim_inventory_profile (junk); enrich dim_warehouse"),
    (4, "load_production_batches", "@task", "fact_production_batch upsert (INSERT OR REPLACE on ManufacturingOrderID)"),
    (5, "load_shipment_lines", "@task", "fact_shipment_line upsert on (ShipmentID, line)"),
    (6, "snapshot_months", "@task", "Returns the partition list for dynamic task mapping"),
    (7, "load_snapshot_partition.expand(month)", "@task (mapped, 1 at a time)", "DAILY SNAPSHOT EXTRACTION: rebuild one snapshot-month partition from staging (DELETE+INSERT in one transaction) and export it to Parquet"),
    (8, "build_inventory_metrics", "@task", "agg_inventory_daily from the first changed month (28-day trailing window)"),
    (9, "reconcile_inventory", "@task", "Staging vs mart checks; IER watermark advances only if all pass"),
    (10, "trigger_inv_query_layer / trigger_inv_bi_refresh", "TriggerDagRunOperator", "Starts inv_04 and inv_06"),
], columns=["step", "task", "operator", "what it does"])
r = B.write_df(ws, tasks, r, name="tasks", widths={"what it does": 110}, wrap=("what it does",))
image(ws, FIG / "p2_architecture.png", f"A{r + 1}", width=1100)

# =================================================================================================== 03 Source profile
ws = B.sheet("03_Source_Profile", "Source data profile (staging) per refresh", "Rows, date range and key distributions of the three Phase 2 sources")
prof = []
dcol = {"stg_manufacturing_data": "order_date", "stg_manufacturer_delivery_data": "dispatch_date", "stg_warehouse_data": "snapshot_date"}
for src, t in STG.items():
    x = q(f"""SELECT '{src}' AS source, _refresh_tag AS refresh, count(*) AS rows, min({dcol[t]}) AS min_date,
              max({dcol[t]}) AS max_date, count(DISTINCT to_char({dcol[t]}, 'YYYY-MM')) AS months
              FROM staging.{t} GROUP BY _refresh_tag ORDER BY min(_stg_id)""")
    prof.append(x)
prof = pd.concat(prof)
r0 = 4
r = B.write_df(ws, prof, r0, name="profile")
n = len(prof)
label(ws, f"H{r0}", "Total staged rows")
fcell(ws, f"I{r0}", f"=SUM(C{r0 + 1}:C{r0 + n})", bold=True)
ws.column_dimensions["H"].width = 22
r = section(ws, r, "Batch loads of the Phase 2 files (ops.batch_load_log)")
bl = q(f"""SELECT refresh_tag, source_name, file_name, round(file_size_mb::numeric,2) AS file_mb, round(duration_s::numeric,3) AS duration_s,
           rows_read, rows_loaded, rows_rejected, rows_duplicate, round(rows_per_sec::numeric,0) AS rows_per_sec, status
           FROM ops.batch_load_log WHERE source_name IN {SRC} ORDER BY start_ts""")
r = B.write_df(ws, bl, r, name="batch")
r = section(ws, r, "Warehouse snapshot distributions (all refreshes)")
for col in ["inventory_status", "storage_condition", "warehouse_activity_status", "stockout_flag", "near_expiry_flag",
            "fefo_compliance_flag"]:
    x = q(f"SELECT '{col}' AS attribute, coalesce({col}, '(null)') AS value, count(*) AS rows FROM staging.stg_warehouse_data "
          f"GROUP BY 2 ORDER BY 3 DESC")
    r = B.write_df(ws, x, r)
r = section(ws, r, "Snapshot rows per warehouse and refresh")
x = q("""SELECT warehouse_id, warehouse_name, count(*) FILTER (WHERE _refresh_tag='BASE') AS "BASE",
         count(*) FILTER (WHERE _refresh_tag='R1') AS "R1", count(*) FILTER (WHERE _refresh_tag='R2') AS "R2"
         FROM staging.stg_warehouse_data GROUP BY 1,2 ORDER BY 1""")
B.write_df(ws, x, r, name="whrows")

# =================================================================================================== 04 Source-to-target
ws = B.sheet("04_Source_to_Target", "Source-to-target mapping", "Every source column → staging column → mart column with the rule applied")
M = []
def m(src, scol, tgt, tcol, rule):
    M.append((src, scol, tgt, tcol, rule))
w = "04_warehouse_data"
m(w, "InventorySnapshotID", "fact_inventory_snapshot", "inventory_snapshot_id", "degenerate dimension; de-duplicated (latest batch wins)")
m(w, "SnapshotDate", "fact_inventory_snapshot", "snapshot_date_key / snapshot_date / snapshot_month", "YYYYMMDD key to dim_date (role: snapshot date); month = partition key")
m(w, "BatchExpiryDate", "fact_inventory_snapshot", "expiry_date_key", "YYYYMMDD key to dim_date (role: expiry date)")
m(w, "BatchExpiryDate − SnapshotDate", "fact_inventory_snapshot", "days_to_expiry", "re-computed Days Remaining Shelf Life (source DaysToExpiry kept in staging)")
m(w, "WarehouseLotID, ProductionBatchID, InboundShipmentID/Line", "dim_lot", "lot_key (+ attributes)", "Type 1 lot dimension, first_snapshot_date")
m(w, "MedicineID", "fact_inventory_snapshot", "medicine_key", "SCD2 point-in-time lookup: version valid on SnapshotDate")
m(w, "WarehouseID / GLN / Name, WarehouseTotalCapacityPacks", "dim_warehouse", "warehouse_key, total_capacity_packs", "conformed; capacity enriched (Type 1)")
m(w, "StorageZoneID, StorageCondition", "dim_storage_zone", "zone_key, zone_type", "2-8 C → 'Cold (2-8 C)', else 'Ambient'")
m(w, "InventoryStatus, WarehouseActivityStatus, CycleCountPerformedFlag", "dim_inventory_profile", "inventory_profile_key", "junk dimension + derived expiry_bucket")
for c in ["Opening", "Received", "Putaway", "Quarantine", "Available", "Reserved", "Picked", "Shipped", "TransferIn",
          "TransferOut", "Damaged", "Expired", "Adjustment", "Closing"]:
    m(w, f"{c}QuantityPacks", "fact_inventory_snapshot", f"{c.lower().replace('transferin', 'transfer_in').replace('transferout', 'transfer_out')}_packs",
      "measure (semi-additive for opening/available/closing: sum over lots, average over days)")
m(w, "StockoutFlag / NearExpiryFlag / FEFOComplianceFlag", "fact_inventory_snapshot", "stockout_flag / near_expiry_flag / fefo_compliant_flag", "'Y' → 1, else 0")
m(w, "CycleCountVariancePacks, DockToStockHours, OrderPickingAccuracyPct, AllocatedBinCapacityPacks", "fact_inventory_snapshot",
  "cycle_count_variance_packs, dock_to_stock_hours, picking_accuracy_pct, bin_capacity_packs", "as is")
m("01_master_data", "WholesalePriceUSD (version on SnapshotDate)", "fact_inventory_snapshot", "unit_value_usd, closing_value_usd", "closing_packs × wholesale price")
p = "02_manufacturing_data"
m(p, "ManufacturingOrderID", "fact_production_batch", "manufacturing_order_id", "natural key; accumulating snapshot upsert")
m(p, "PlantID", "dim_plant", "plant_key", "plant name/GLN taken from deliveries (03)")
m(p, "OrderDate, Planned/Actual Start/Completion, BatchReleaseDate, ExpiryDate", "fact_production_batch", "*_date_key (7 roles)", "YYYYMMDD keys to dim_date")
m(p, "BatchReleaseDate − OrderDate", "fact_production_batch", "order_to_release_days", "actual plant replenishment lead time")
m(p, "ExpiryDate − BatchReleaseDate", "fact_production_batch", "released_shelf_life_days", "shelf life at release")
m(p, "Planned/Actual/Rejected/ReleasedQuantityPacks, YieldPct, Setup/Run/DowntimeHours, DelayDays, costs", "fact_production_batch", "measures", "as is")
m(p, "DeviationFlag", "fact_production_batch", "deviation_flag", "'Y' → 1")
s = "03_manufacturer_delivery_data"
m(s, "ShipmentID + ShipmentLineNumber", "fact_shipment_line", "PK", "natural key; upsert")
m(s, "OriginPlantID / DestinationWarehouseID / CarrierID", "fact_shipment_line", "plant_key / warehouse_key / carrier_key", "conformed / new dims")
m(s, "DispatchDate, PromisedDeliveryDate, ActualDeliveryDate", "fact_shipment_line", "*_date_key", "3 date roles")
m(s, "ActualDeliveryDate − PromisedDeliveryDate", "fact_shipment_line", "delay_days", "derived")
m(s, "OnTime/InFull/OTIF/ColdChainRequired/TemperatureExcursion flags", "fact_shipment_line", "*_flag (0/1)", "'Y' → 1")
m(s, "Shipped/Received/Damaged/ShortQuantityPacks, DistanceMiles, TransitHours, FreightCostUSD", "fact_shipment_line", "measures", "as is")
mp = pd.DataFrame(M, columns=["source file", "source column(s)", "target table", "target column(s)", "rule"])
B.write_df(ws, mp, 4, name="s2t", widths={"source column(s)": 55, "target column(s)": 50, "rule": 70}, wrap=("source column(s)", "rule"))

# =================================================================================================== 05 Data dictionary
ws = B.sheet("05_Data_Dictionary", "Data dictionary (DuckDB IER mart)", "Every column of every IER table, from the warehouse catalogue")
dd = d(f"""SELECT table_name, column_index AS pos, column_name, data_type FROM duckdb_columns()
           WHERE table_name IN ({','.join(repr(t) for t in IER_TABLES if not t.startswith('dim_date'))}) ORDER BY table_name, column_index""")
B.write_df(ws, dd, 4, name="dict", widths={"column_name": 34, "table_name": 26})

# =================================================================================================== 06 Dimensions & facts
ws = B.sheet("06_Dims_Facts", "Dimensions and facts", "Type, grain, keys, SCD handling and row counts")
cnt = {t: d(f"SELECT count(*) n FROM {t}").n[0] for t in IER_TABLES}
dims = pd.DataFrame([
    ("dim_date", "Conformed (Phase 1)", "1 row per day 2020-2030", "date_key (YYYYMMDD)", "static; role-playing: snapshot, expiry, order, release, dispatch, delivery", cnt["dim_date"]),
    ("dim_medicine", "Conformed (Phase 1)", "1 row per medicine version", "medicine_key", "SCD Type 2 (price, cold chain, shelf life…); Type 1 names", cnt["dim_medicine"]),
    ("dim_warehouse", "Conformed + enriched", "1 row per warehouse", "warehouse_key", "Type 1 (capacity, zones, type, census region)", cnt["dim_warehouse"]),
    ("dim_lot", "New", "1 row per warehouse lot", "lot_key", "Type 1 (expiry fixed at receipt)", cnt["dim_lot"]),
    ("dim_storage_zone", "New", "1 row per storage zone", "zone_key", "Type 1", cnt["dim_storage_zone"]),
    ("dim_plant", "New", "1 row per plant", "plant_key", "Type 1", cnt["dim_plant"]),
    ("dim_carrier", "New", "1 row per carrier", "carrier_key", "Type 1", cnt["dim_carrier"]),
    ("dim_inventory_profile", "New (junk)", "1 row per status combination", "inventory_profile_key", "insert-only combinations", cnt["dim_inventory_profile"]),
], columns=["dimension", "kind", "grain", "surrogate key", "change handling", "rows"])
r = B.write_df(ws, dims, 4, name="dims", widths={"change handling": 70})
facts = pd.DataFrame([
    ("fact_inventory_snapshot", "Periodic snapshot", "warehouse lot × snapshot day", "closing/available/opening packs (semi-additive); received/picked/shipped/expired/damaged (additive)", "monthly partitions (DuckDB delete+insert unit, Parquet, Postgres range)", cnt["fact_inventory_snapshot"]),
    ("fact_production_batch", "Accumulating snapshot", "manufacturing order", "planned/actual/rejected/released packs, yield, hours, costs, lead time", "upsert on order id", cnt["fact_production_batch"]),
    ("fact_shipment_line", "Accumulating snapshot", "shipment line", "shipped/received/damaged/short packs, transit, OTIF flags, freight", "upsert on (shipment, line)", cnt["fact_shipment_line"]),
    ("agg_inventory_daily", "Aggregate (metrics)", "warehouse × medicine × day", "days of cover, risk band, FEFO packs, expiry buckets, values", "rebuilt from first changed month", cnt["agg_inventory_daily"]),
], columns=["fact", "type", "grain", "measures", "load strategy", "rows"])
r = section(ws, r, "Facts")
r = B.write_df(ws, facts, r, name="facts", widths={"measures": 70, "load strategy": 50})
label(ws, f"A{r}", "Total IER rows")
fcell(ws, f"B{r}", f"=SUM(F5:F{4 + len(dims)})+SUM(F{r - len(facts) - 1}:F{r - 2})", bold=True)
r += 2
r = section(ws, r, "Warehouse dimension (conformed, enriched in Phase 2)")
B.write_df(ws, d("SELECT * FROM dim_warehouse ORDER BY warehouse_key"), r, name="dwh")

# =================================================================================================== 07 Bus matrix
ws = B.sheet("07_Bus_Matrix", "Enterprise bus matrix (Phase 1 + Phase 2)", "Which facts share which conformed dimensions → constellation in Phase 4")
bus = pd.DataFrame([
    ("fact_sales (P1)", "X", "X", "X", "", "", "", "", "X (pharmacy, channel, promo, profile)"),
    ("fact_hospital_demand (P1)", "X", "X", "", "", "", "", "", "X (hospital, demand profile)"),
    ("fact_inventory_snapshot (P2)", "X", "X", "X", "X", "X", "", "", "X (inventory profile)"),
    ("fact_production_batch (P2)", "X", "X", "", "", "", "X", "", ""),
    ("fact_shipment_line (P2)", "X", "X", "X", "", "", "X", "X", ""),
], columns=["fact", "dim_date", "dim_medicine", "dim_warehouse", "dim_lot", "dim_storage_zone", "dim_plant", "dim_carrier", "other"])
r = B.write_df(ws, bus, 4, name="bus")
note(ws, r, "Lineage joins across marts: fact_sales.warehouse_lot_id / production_batch_id ↔ dim_lot ↔ fact_shipment_line ↔ "
            "fact_production_batch, so a sale can be traced back to its warehouse lot, shipment and production batch.", cols=9)

# =================================================================================================== 08 Metrics
ws = B.sheet("08_Metrics", "Dynamic inventory metrics", "Definitions, formulas, parameters and their distribution in the warehouse")
r = section(ws, 4, "Parameters (inputs)")
label(ws, f"A{r}", "Outflow window (days)"); inp(ws, f"B{r}", OUTFLOW_WINDOW_DAYS)
label(ws, f"A{r + 1}", "Overstock threshold (days of cover)"); inp(ws, f"B{r + 1}", OVERSTOCK_COVER_DAYS)
ws.column_dimensions["A"].width = 36
r += 3
mt = pd.DataFrame([
    ("Days Remaining Shelf Life", "batch_expiry_date − snapshot_date", "fact_inventory_snapshot.days_to_expiry", "per lot-day"),
    ("Expiry bucket", "Expired (≤0) / 0-30 / 31-60 / 61-90 / 91-180 / >180 days", "dim_inventory_profile.expiry_bucket", "per lot-day"),
    ("At-risk value (30/60/90)", "Σ closing_packs × wholesale price of lots in the bucket", "agg_inventory_daily.exp_*_value_usd", "USD"),
    ("Average daily outflow", "trailing 28-day mean of (shipped + transfer-out) packs", "agg_inventory_daily.avg_daily_outflow", "packs/day"),
    ("Days of cover", "available packs / average daily outflow (9999 if no outflow)", "agg_inventory_daily.days_of_cover", "days"),
    ("Reorder point (days)", "manufacturing lead time + average plant→warehouse transit days", "agg_inventory_daily.reorder_point_days", "days"),
    ("Stockout Risk band", "Stockout: available = 0 · Overstock: cover > 180 or closing > bin capacity · High: cover < reorder point · Medium: < reorder point + safety stock · else Healthy",
     "agg_inventory_daily.stock_risk_band", "class"),
    ("FEFO Compliance % (WMS)", "Σ picked packs flagged FEFO by the WMS / Σ picked packs", "fact_inventory_snapshot.fefo_compliant_flag", "%"),
    ("FEFO Compliance % (strict)", "Σ packs picked from a lot whose expiry ≤ the earliest expiry among pickable lots (Available / Near expiry with stock) of the same warehouse × medicine × day / Σ picked packs",
     "agg_inventory_daily.fefo_picked_packs", "%"),
    ("Bin utilisation", "closing packs / allocated bin capacity", "inv_bi.inv_daily", "%"),
    ("Order-to-release days", "batch release date − order date", "fact_production_batch.order_to_release_days", "days"),
    ("OTIF", "share of shipment lines on time AND in full", "fact_shipment_line.otif_flag", "%"),
], columns=["metric", "definition", "stored in", "unit"])
r = B.write_df(ws, mt, r, name="metrics", widths={"definition": 90, "stored in": 45}, wrap=("definition",))
r = section(ws, r, "Risk band distribution (warehouse × medicine × day) — share computed by formula")
band = d("SELECT stock_risk_band AS band, count(*) AS position_days FROM agg_inventory_daily GROUP BY 1 ORDER BY 2 DESC")
r0 = r
r = B.write_df(ws, band, r, name="band", blue=("position_days",))
label(ws, f"C{r0}", "share")
for i in range(1, len(band) + 1):
    fcell(ws, f"C{r0 + i}", f"=B{r0 + i}/SUM($B${r0 + 1}:$B${r0 + len(band)})", "0.0%")
ch = BarChart(); ch.type = "bar"; ch.title = "Position-days by stock risk band"; ch.style = 10
ch.add_data(Reference(ws, min_col=2, min_row=r0, max_row=r0 + len(band)), titles_from_data=True)
ch.set_categories(Reference(ws, min_col=1, min_row=r0 + 1, max_row=r0 + len(band)))
ch.height, ch.width = 7, 14; ch.legend = None; chart_style(ch)
ws.add_chart(ch, f"F{r0}")
r += 4
r = section(ws, r, "Metrics per warehouse (all history)")
pw = d("""SELECT warehouse_id, sum(picked_packs) AS picked_packs, sum(wms_fefo_picked_packs) AS wms_fefo_packs,
          sum(fefo_picked_packs) AS strict_fefo_packs, sum(stockout_flag) AS stockout_days, sum(overstock_flag) AS overstock_days,
          count(*) AS position_days, round(median(days_of_cover), 1) AS median_cover, sum(expired_packs) AS expired_packs
          FROM agg_inventory_daily GROUP BY 1 ORDER BY 1""")
r0 = r
r = B.write_df(ws, pw, r, name="perwh", blue=tuple(pw.columns[1:]))
for j, h in enumerate(["FEFO % WMS", "FEFO % strict", "WMS over-statement", "stockout rate", "overstock rate"]):
    label(ws, f"{chr(ord('J') + j)}{r0}", h)
for i in range(1, len(pw) + 1):
    rr = r0 + i
    fcell(ws, f"J{rr}", f"=IF(B{rr}=0,0,C{rr}/B{rr})", "0.0%")
    fcell(ws, f"K{rr}", f"=IF(B{rr}=0,0,D{rr}/B{rr})", "0.0%")
    fcell(ws, f"L{rr}", f"=J{rr}-K{rr}", "0.0%")
    fcell(ws, f"M{rr}", f"=IF(G{rr}=0,0,E{rr}/G{rr})", "0.00%")
    fcell(ws, f"N{rr}", f"=IF(G{rr}=0,0,F{rr}/G{rr})", "0.0%")
for L in "JKLMN":
    ws.column_dimensions[L].width = 14

# =================================================================================================== 09 Partitions
ws = B.sheet("09_Partitions", "Partitioning of the snapshot fact (by snapshot month)",
             "DuckDB load unit, Hive-partitioned Parquet files and Postgres range partitions — one per month")
pl = q("""SELECT DISTINCT ON (partition_month) partition_month, refresh_tag, snapshot_days, rows_loaded, closing_packs,
          deleted_rows AS replaced_rows, parquet_bytes, seconds, loaded_at FROM ops.inv_partition_log
          ORDER BY partition_month, loaded_at DESC""")
r0 = 4
r = B.write_df(ws, pl, r0, name="parts")
n = len(pl)
label(ws, f"K{r0}", "Partitions"); fcell(ws, f"L{r0}", f"=COUNTA(A{r0 + 1}:A{r0 + n})", bold=True)
label(ws, f"K{r0 + 1}", "Rows in partitions"); fcell(ws, f"L{r0 + 1}", f"=SUM(D{r0 + 1}:D{r0 + n})", bold=True)
label(ws, f"K{r0 + 2}", "Parquet MB"); fcell(ws, f"L{r0 + 2}", f"=SUM(G{r0 + 1}:G{r0 + n})/1048576", "#,##0.00", bold=True)
label(ws, f"K{r0 + 3}", "Avg rows / partition"); fcell(ws, f"L{r0 + 3}", f"=AVERAGE(D{r0 + 1}:D{r0 + n})", bold=True)
ws.column_dimensions["K"].width = 22
lc = BarChart(); lc.type = "col"; lc.title = "Rows per snapshot-month partition"; lc.style = 10
lc.add_data(Reference(ws, min_col=4, min_row=r0, max_row=r0 + n), titles_from_data=True)
lc.set_categories(Reference(ws, min_col=1, min_row=r0 + 1, max_row=r0 + n)); lc.legend = None
lc.height, lc.width = 7, 20; chart_style(lc)
ws.add_chart(lc, f"K{r0 + 6}")
r = section(ws, r, "Load history (every partition load; R1/R2 write only their month)")
r = B.write_df(ws, q("SELECT loaded_at, run_id, refresh_tag, partition_month, rows_loaded, deleted_rows, seconds "
                     "FROM ops.inv_partition_log ORDER BY loaded_at"), r, name="partlog")
r = section(ws, r, "Postgres serving layer: inv_bi.fact_inventory_snapshot partitions (PARTITION BY RANGE (snapshot_date))")
B.write_df(ws, q("SELECT partition_name, bounds, est_rows, bytes FROM inv_bi.inv_partitions ORDER BY partition_name"), r, name="pgparts")

# =================================================================================================== 10 Transform log
ws = B.sheet("10_Transform_Log", "Transform log (inv_03) per refresh", "Every step of every run: rows in / inserted / replaced, seconds, status")
tl = q("""SELECT logged_at, refresh_tag, step, target_table, rows_in, rows_inserted, rows_updated AS rows_replaced,
          duration_s, status, left(details, 300) AS details FROM ops.transform_log WHERE step LIKE 'ier_%' ORDER BY transform_id""")
r = B.write_df(ws, tl, 4, name="tlog", widths={"details": 90, "target_table": 40})
r = section(ws, r, "Seconds per step and refresh (pivot)")
pv = tl.pivot_table(index="step", columns="refresh_tag", values="duration_s", aggfunc="sum").reset_index()
B.write_df(ws, pv.round(3), r, name="tpivot")

# =================================================================================================== 11 Reconciliation
ws = B.sheet("11_Reconciliation", "Reconciliation tests (staging = mart = serving layer)", "Independent counts; PASS computed by formula")
mart = lambda s: float(d(s).iloc[0, 0] or 0)
stg = lambda s: float(q(s).iloc[0, 0] or 0)
tests = [
    ("R01", "Snapshot rows", stg("SELECT count(DISTINCT inventory_snapshot_id) FROM staging.stg_warehouse_data WHERE snapshot_date IS NOT NULL"),
     mart("SELECT count(*) FROM fact_inventory_snapshot"), stg("SELECT count(*) FROM inv_bi.fact_inventory_snapshot")),
    ("R02", "Closing packs (all snapshots)", stg("""SELECT sum(closing_quantity_packs) FROM (SELECT DISTINCT ON (inventory_snapshot_id) * FROM
            staging.stg_warehouse_data WHERE snapshot_date IS NOT NULL ORDER BY inventory_snapshot_id, _stg_id DESC) x"""),
     mart("SELECT sum(closing_packs) FROM fact_inventory_snapshot"), stg("SELECT sum(closing_packs) FROM inv_bi.fact_inventory_snapshot")),
    ("R03", "Picked packs", stg("""SELECT sum(picked_quantity_packs) FROM (SELECT DISTINCT ON (inventory_snapshot_id) * FROM
            staging.stg_warehouse_data WHERE snapshot_date IS NOT NULL ORDER BY inventory_snapshot_id, _stg_id DESC) x"""),
     mart("SELECT sum(picked_packs) FROM fact_inventory_snapshot"), stg("SELECT sum(picked_packs) FROM inv_bi.inv_daily")),
    ("R04", "Production orders", stg("SELECT count(DISTINCT manufacturing_order_id) FROM staging.stg_manufacturing_data"),
     mart("SELECT count(*) FROM fact_production_batch"), stg("SELECT count(*) FROM inv_bi.fact_production_batch")),
    ("R05", "Released packs", stg("""SELECT sum(released_quantity_packs) FROM (SELECT DISTINCT ON (manufacturing_order_id) * FROM
            staging.stg_manufacturing_data ORDER BY manufacturing_order_id, _stg_id DESC) x"""),
     mart("SELECT sum(released_packs) FROM fact_production_batch"), stg("SELECT sum(released_packs) FROM inv_bi.inv_production")),
    ("R06", "Shipment lines", stg("SELECT count(DISTINCT (shipment_id, shipment_line_number)) FROM staging.stg_manufacturer_delivery_data"),
     mart("SELECT count(*) FROM fact_shipment_line"), stg("SELECT count(*) FROM inv_bi.inv_shipments")),
    ("R07", "Received packs (shipments)", stg("""SELECT sum(received_quantity_packs) FROM (SELECT DISTINCT ON (shipment_id, shipment_line_number) *
            FROM staging.stg_manufacturer_delivery_data ORDER BY shipment_id, shipment_line_number, _stg_id DESC) x"""),
     mart("SELECT sum(received_packs) FROM fact_shipment_line"), stg("SELECT sum(received_packs) FROM inv_bi.inv_shipments")),
    ("R08", "Aggregate closing packs = fact", mart("SELECT sum(closing_packs) FROM fact_inventory_snapshot"),
     mart("SELECT sum(closing_packs) FROM agg_inventory_daily"), stg("SELECT sum(closing_packs) FROM inv_bi.inv_daily")),
    ("R09", "Partitions: DuckDB months = Parquet = Postgres", mart("SELECT count(DISTINCT snapshot_month) FROM fact_inventory_snapshot"),
     float(len(list(SNAP_PARQUET.glob("snapshot_month=*/data.parquet")))), stg("SELECT count(*) FROM inv_bi.inv_partitions")),
    ("R10", "Parquet rows = fact rows", mart("SELECT count(*) FROM fact_inventory_snapshot"),
     mart(f"SELECT count(*) FROM read_parquet('{SNAP_PARQUET}/*/data.parquet', hive_partitioning=true)"),
     stg("SELECT count(*) FROM inv_bi.fact_inventory_snapshot")),
    ("R11", "Unknown-member rows in snapshot fact (must be 0)", 0.0,
     mart("SELECT count(*) FROM fact_inventory_snapshot WHERE -1 IN (lot_key, medicine_key, warehouse_key, zone_key, inventory_profile_key)"), 0.0),
]
tdf = pd.DataFrame([dict(test=a, check=b, staging_or_expected=c, duckdb_mart=e, serving_inv_bi=f) for a, b, c, e, f in tests])
r0 = 4
B.write_df(ws, tdf, r0, widths={"check": 48}, blue=("staging_or_expected", "duckdb_mart", "serving_inv_bi"))
label(ws, f"F{r0}", "diff staging-mart"); label(ws, f"G{r0}", "diff mart-serving"); label(ws, f"H{r0}", "result")
for i in range(1, len(tdf) + 1):
    rr = r0 + i
    fcell(ws, f"F{rr}", f"=C{rr}-D{rr}", "#,##0.00")
    fcell(ws, f"G{rr}", f"=D{rr}-E{rr}", "#,##0.00")
    fcell(ws, f"H{rr}", f'=IF(AND(ABS(F{rr})<0.5,ABS(G{rr})<0.5),"PASS","FAIL")', "@", bold=True)
label(ws, f"A{r0 + len(tdf) + 2}", "Tests passed")
fcell(ws, f"B{r0 + len(tdf) + 2}", f'=COUNTIF(H{r0 + 1}:H{r0 + len(tdf)},"PASS")&" / {len(tdf)}"', "@", bold=True)
r = r0 + len(tdf) + 4
r = section(ws, r, "Pipeline reconciliation steps (ier_reconcile, every run)")
B.write_df(ws, q("SELECT logged_at, refresh_tag, status, left(details, 400) AS details FROM ops.transform_log "
                 "WHERE step='ier_reconcile' ORDER BY transform_id"), r, widths={"details": 120}, wrap=("details",))

# =================================================================================================== 12 Query benchmark
ws = B.sheet("12_Query_Benchmark", "Query layer benchmark (inv_04): 4 tiers, partition pruning",
             "Average ms per query and tier (ops.query_log, caller inv_benchmark); speed-ups by formula")
qb = q("""SELECT query_id, max(business_question) AS question,
          round(avg(exec_ms) FILTER (WHERE tier='oltp_staging')::numeric,2) AS oltp_staging_ms,
          round(avg(exec_ms) FILTER (WHERE tier='star_schema')::numeric,2) AS star_schema_ms,
          round(avg(exec_ms) FILTER (WHERE tier='lake_parquet_full')::numeric,2) AS parquet_full_ms,
          round(avg(exec_ms) FILTER (WHERE tier='lake_parquet_pruned')::numeric,2) AS parquet_pruned_ms,
          count(*) AS executions, count(*) FILTER (WHERE status <> 'SUCCESS') AS failures
          FROM ops.query_log WHERE caller='inv_benchmark' GROUP BY 1 ORDER BY 1""")
r0 = 4
B.write_df(ws, qb, r0, name="bench", widths={"question": 70}, blue=("oltp_staging_ms", "star_schema_ms", "parquet_full_ms", "parquet_pruned_ms"))
label(ws, f"I{r0}", "star vs staging (×)"); label(ws, f"J{r0}", "pruned vs full Parquet (×)")
for i in range(1, len(qb) + 1):
    rr = r0 + i
    fcell(ws, f"I{rr}", f'=IF(OR(C{rr}="",D{rr}=""),"n/a",C{rr}/D{rr})', "0.0")
    fcell(ws, f"J{rr}", f'=IF(OR(E{rr}="",F{rr}=""),"n/a",E{rr}/F{rr})', "0.0")
ws.column_dimensions["I"].width = 18; ws.column_dimensions["J"].width = 24
rr = r0 + len(qb) + 2
label(ws, f"A{rr}", "Average speed-up of partition pruning (×)")
fcell(ws, f"C{rr}", f"=AVERAGE(J{r0 + 1}:J{r0 + len(qb)})", "0.0", bold=True)
label(ws, f"A{rr + 1}", "Average speed-up star schema vs staging (×)")
fcell(ws, f"C{rr + 1}", f"=AVERAGE(I{r0 + 1}:I{r0 + len(qb)})", "0.0", bold=True)
ch = BarChart(); ch.type = "col"; ch.title = "Average ms per tier"; ch.style = 10
ch.add_data(Reference(ws, min_col=3, max_col=6, min_row=r0, max_row=r0 + 4), titles_from_data=True)
ch.set_categories(Reference(ws, min_col=1, min_row=r0 + 1, max_row=r0 + 4)); ch.height, ch.width = 8, 18; chart_style(ch)
ws.add_chart(ch, f"A{rr + 3}")
r = rr + 21
r = section(ws, r, "SQL of each tier")
qs = pd.DataFrame([dict(query=x["id"], tier=t, sql=" ".join(x[t].split())) for x in QUERIES for t in
                   ("oltp_staging", "star_schema", "lake_parquet_full", "lake_parquet_pruned") if t in x])
B.write_df(ws, qs, r, widths={"sql": 140}, wrap=("sql",))

# =================================================================================================== 13 Storage
ws = B.sheet("13_Storage", "Storage footprint (sdi_05_storage_metrics)", "Rows and MB of every IER table after each refresh + total footprint")
st = q("""SELECT DISTINCT ON (refresh_tag, table_name) refresh_tag, layer, table_name, domain, row_count, size_mb
          FROM ops.storage_snapshot WHERE refresh_tag IS NOT NULL AND (table_name IN ('stg_manufacturing_data',
          'stg_manufacturer_delivery_data','stg_warehouse_data') OR table_name IN ({}))
          ORDER BY refresh_tag, table_name, snapshot_ts DESC""".format(",".join(repr(t) for t in IER_TABLES)))
piv = st.pivot_table(index=["layer", "table_name"], columns="refresh_tag", values="row_count", aggfunc="max").reset_index()
r0 = 4
B.write_df(ws, piv, r0, name="storrows", blue=tuple(TAGS))
label(ws, f"F{r0}", "rows added R1"); label(ws, f"G{r0}", "rows added R2")
for i in range(1, len(piv) + 1):
    rr = r0 + i
    fcell(ws, f"F{rr}", f"=D{rr}-C{rr}")
    fcell(ws, f"G{rr}", f"=E{rr}-D{rr}")
r = r0 + len(piv) + 3
r = section(ws, r, "Footprint after each refresh (MB)")
B.write_df(ws, q("""SELECT DISTINCT ON (refresh_tag) refresh_tag, pg_database_mb, duckdb_file_mb, parquet_dir_mb, snapshot_ts
                    FROM ops.storage_footprint WHERE refresh_tag IS NOT NULL ORDER BY refresh_tag, snapshot_ts DESC"""), r, name="foot")

# =================================================================================================== 14 Refresh evidence
ws = B.sheet("14_Refresh_Evidence", "Refresh evidence: the warehouse grew with every refresh (history kept)",
             "Rows per table after BASE, R1, R2 (inputs, blue) and the increments (formulas)")
ev = []
for t in ["fact_inventory_snapshot", "fact_production_batch", "fact_shipment_line", "agg_inventory_daily", "dim_lot"]:
    tag_col = "refresh_tag" if t != "dim_lot" else None
    if t == "dim_lot":
        row = [t] + [int(d(f"SELECT count(*) FROM dim_lot WHERE lot_key > 0 AND first_snapshot_date <= "
                           f"(SELECT max(snapshot_date) FROM fact_inventory_snapshot WHERE refresh_tag IN {x})").iloc[0, 0])
                     for x in ("('BASE')", "('BASE','R1')", "('BASE','R1','R2')")]
    else:
        row = [t] + [int(d(f"SELECT count(*) FROM {t} WHERE refresh_tag IN {x}").iloc[0, 0])
                     for x in ("('BASE')", "('BASE','R1')", "('BASE','R1','R2')")]
    ev.append(row)
ev.append(["snapshot partitions (months)"] + [int(d(f"SELECT count(DISTINCT snapshot_month) FROM fact_inventory_snapshot WHERE refresh_tag IN {x}").iloc[0, 0])
                                              for x in ("('BASE')", "('BASE','R1')", "('BASE','R1','R2')")])
ev.append(["latest snapshot date (as yyyymmdd)"] + [int(d(f"SELECT strftime(max(snapshot_date), '%Y%m%d') FROM fact_inventory_snapshot WHERE refresh_tag IN {x}").iloc[0, 0])
                                                    for x in ("('BASE')", "('BASE','R1')", "('BASE','R1','R2')")])
evd = pd.DataFrame(ev, columns=["object", "after BASE", "after R1", "after R2"])
r0 = 4
B.write_df(ws, evd, r0, blue=("after BASE", "after R1", "after R2"), widths={"object": 36})
label(ws, f"E{r0}", "added by R1"); label(ws, f"F{r0}", "added by R2"); label(ws, f"G{r0}", "growth BASE→R2")
for i in range(1, len(evd) - 0):
    rr = r0 + i
    fcell(ws, f"E{rr}", f"=C{rr}-B{rr}")
    fcell(ws, f"F{rr}", f"=D{rr}-C{rr}")
    fcell(ws, f"G{rr}", f"=IF(B{rr}=0,0,D{rr}/B{rr}-1)", "0.0%")
ch = BarChart(); ch.type = "col"; ch.title = "Snapshot fact rows after each refresh"; ch.style = 10
ch.add_data(Reference(ws, min_col=2, max_col=4, min_row=r0 + 1, max_row=r0 + 1), from_rows=True, titles_from_data=False)
ch.set_categories(Reference(ws, min_col=2, max_col=4, min_row=r0, max_row=r0)); ch.legend = None
ch.height, ch.width = 7, 14; chart_style(ch)
ws.add_chart(ch, f"I{r0}")
r = r0 + len(evd) + 3
r = section(ws, r, "Serving-layer publishes (ops.inv_bi_refresh_log)")
B.write_df(ws, q("SELECT * FROM ops.inv_bi_refresh_log ORDER BY refresh_id"), r, name="invrl")

# =================================================================================================== 15 Data quality
ws = B.sheet("15_Data_Quality", "Data quality and rejects (Phase 2 sources)", "Rejected rows by reason, unknown members, duplicates removed")
rj = q(f"""SELECT source_name, reason_code, count(*) AS rejected_rows, min(rejected_at) AS first_seen, max(rejected_at) AS last_seen
           FROM rejects.rejected_rows WHERE source_name IN {SRC} GROUP BY 1,2 ORDER BY 1,3 DESC""")
r = B.write_df(ws, rj, 4, name="rejects")
r = section(ws, r, "Sample rejected records")
r = B.write_df(ws, q(f"""SELECT source_name, reason_code, left(reason_detail, 120) AS detail, left(record::text, 200) AS record
                         FROM rejects.rejected_rows WHERE source_name IN {SRC} ORDER BY reject_id DESC LIMIT 15"""), r,
               widths={"record": 90, "detail": 60})
r = section(ws, r, "Duplicates in staging removed by the transform (latest batch wins)")
B.write_df(ws, q("""SELECT 'stg_warehouse_data' AS staging_table, count(*) AS staged_rows, count(DISTINCT inventory_snapshot_id) AS unique_keys,
                    count(*) - count(DISTINCT inventory_snapshot_id) AS duplicates FROM staging.stg_warehouse_data
                    UNION ALL SELECT 'stg_manufacturing_data', count(*), count(DISTINCT manufacturing_order_id),
                    count(*) - count(DISTINCT manufacturing_order_id) FROM staging.stg_manufacturing_data
                    UNION ALL SELECT 'stg_manufacturer_delivery_data', count(*), count(DISTINCT (shipment_id, shipment_line_number)),
                    count(*) - count(DISTINCT (shipment_id, shipment_line_number)) FROM staging.stg_manufacturer_delivery_data"""), r)

# =================================================================================================== 16 Samples
ws = B.sheet("16_Sample_Rows", "Sample rows from each IER fact", "First 15 rows of the latest partition / latest loads")
r = 4
for t, sql in [("fact_inventory_snapshot (latest partition)", "SELECT * FROM fact_inventory_snapshot WHERE snapshot_month = (SELECT max(snapshot_month) FROM fact_inventory_snapshot) LIMIT 15"),
               ("fact_production_batch (latest)", "SELECT * FROM fact_production_batch ORDER BY order_date_key DESC LIMIT 15"),
               ("fact_shipment_line (latest)", "SELECT * FROM fact_shipment_line ORDER BY dispatch_date_key DESC LIMIT 15"),
               ("agg_inventory_daily (latest day)", "SELECT * FROM agg_inventory_daily WHERE snapshot_date = (SELECT max(snapshot_date) FROM agg_inventory_daily) LIMIT 15")]:
    r = section(ws, r, t)
    r = B.write_df(ws, d(sql), r, max_w=22)

# =================================================================================================== 17 Assumptions
ws = B.sheet("17_Assumptions", "Assumptions and design decisions (DWH)", "Explicit assumptions behind the IER mart")
ass = pd.DataFrame([
    ("A01", "One WMS row = one lot on one day; stock measures are semi-additive (never summed across days)."),
    ("A02", "Days Remaining Shelf Life is re-computed as expiry − snapshot date (the source DaysToExpiry is kept in staging for audit)."),
    ("A03", "Outflow = shipped + transfer-out packs; average daily outflow uses a trailing 28-day window per warehouse × medicine."),
    ("A04", "Reorder point (days) = medicine manufacturing lead time + average transit days from plants to that warehouse."),
    ("A05", "Overstock = more than 180 days of cover or closing stock above the allocated bin capacity."),
    ("A06", "At-risk value uses the wholesale price of the medicine version valid on the snapshot day (SCD2)."),
    ("A07", "Strict FEFO: a pick is compliant if its lot's expiry ≤ the earliest expiry among lots that were pickable (Available / "
            "Near expiry with stock) in the same warehouse × medicine × day; the WMS flag is kept separately."),
    ("A08", "Conformed dimensions are maintained by the Phase 1 transform; the inventory transform runs after it."),
    ("A09", "Each refresh adds one month (R1 = Jan 2026, R2 = Feb 2026); history is never deleted; a partition is only "
            "rebuilt when new rows for that month arrive."),
    ("A10", "Duplicate source rows are resolved by keeping the latest staged version (highest batch / staging id)."),
], columns=["ID", "Assumption"])
B.write_df(ws, ass, 4, name="assume", widths={"Assumption": 140}, wrap=("Assumption",))

B.toc_sheet(B.wb["00_Cover"], toc_row)
B.save(OUT)
print("saved", OUT, len(B.wb.sheetnames), "sheets")
