# Project.Phase.3 — End-to-End Traceability & Cold Chain Performance (TCP) Data Mart

**Phase 3.** A third data mart in the same warehouse, sharing the conformed dimensions of Phases 1 and 2 (`dim_date`,
`dim_medicine`, `dim_warehouse`, `dim_storage_zone`, `dim_lot`, `dim_carrier`) and the Phase 2 shipment fact. It is built
from `07_iot_streaming_data` (sensor logs), `03_manufacturer_delivery_data` and `04_warehouse_data`. It streams new
sensor readings every 2 minutes, checks each reading against the medicine's or zone's allowed range, keeps hourly
thermal-exposure tables, raises excursion alerts and traces every batch end to end. It was refreshed twice
(BASE → R1 → R2).

## Deliverables

| # | Requirement | Where |
|---|---|---|
| 1 | Phase.3.Report (PDF, ≤ 5 pages): data-engineering dashboards and DWH details | [`Phase.3.Report.pdf`](Phase.3.Report.pdf) |
| 2 | Phase.3.DWH.Excel | [`Phase.3.DWH.Excel.xlsx`](Phase.3.DWH.Excel.xlsx) |
| 2 | Phase.3.BI.Excel | [`Phase.3.BI.Excel.xlsx`](Phase.3.BI.Excel.xlsx) |
| 3 | Demo video (≤ 5 min) | [Demo video (Google Drive)](https://drive.google.com/drive/folders/1Vt_sju2CYLQd7vaSz39URt_zDCn9VXki?usp=sharing) |
| 4 | All code (Airflow etc.) | repository root (Phase 3 files listed below) |
| 5 | Group member information | [root README](../README.md#group-members) and the cover sheet of both Excel files |

## What was built

| Layer | Phase 3 component |
|---|---|
| Streaming ingestion | `sdi/ingestion/iot_microbatch.py`: queued sensor logs → ingestion API in micro-batches of 250, ≤ 4,000 events per DAG run |
| Warehouse (DuckDB) | `sql/duckdb/03_telemetry_mart.sql`, `sdi/warehouse/telemetry.py`: readings fact (monthly partitions), hourly thermal exposure, excursions + lot bridge, batch integrity, `dim_device`, `dim_vehicle` |
| Airflow | `dags/tcp_03_telemetry_microbatch.py` (**every 2 minutes**), `dags/tcp_04_query_layer.py`, `dags/tcp_06_bi_refresh.py`; chained into `sdi_99_refresh_cycle` |
| Query layer | `sdi/query/tcp_queries.py`: 6 questions × 4 tiers (staging, star schema, hourly aggregate, partition-pruned Parquet) |
| Serving + BI | `sdi/bi/tcp_publish.py` (Postgres schema `tcp_bi`, readings partitioned by month), `sdi/bi/tcp_superset.py` (3 Superset dashboards) |
| DE monitoring | Grafana dashboard **TCP · 6 · Phase 3 Telemetry & Cold Chain** (`grafana/dashboards/06_telemetry_phase3.json`) |
| Deliverable builders | `scripts/build_phase3_dwh_excel.py`, `scripts/build_phase3_bi_excel.py`, `scripts/build_phase3_report.py`, `scripts/make_phase3_figures.py` |

## Dashboards (Superset, http://localhost:8088)

| Dashboard | Business question it answers |
|---|---|
| TCP · 1 · Live Temperature & Humidity Excursion Heatmaps | Where and when did storage zones or vehicles leave the allowed range, and for how long? |
| TCP · 2 · Carrier OTIF Delivery Performance & Freight Cost Efficiency | Which carriers deliver on time and in full, at what cost, and how gently? |
| TCP · 3 · Batch Traceability, Cold-Chain Integrity & Refresh Tracker | Which batches must be quarantined, and did the data refresh? |

## Folder contents

| Path | What it is |
|---|---|
| `screenshots/BASE/`, `screenshots/R1/`, `screenshots/R2/` | The three cold-chain dashboards captured right after each refresh |
| `figures/` | Architecture, star schema, data-engineering panels and refresh KPIs used in the report |
