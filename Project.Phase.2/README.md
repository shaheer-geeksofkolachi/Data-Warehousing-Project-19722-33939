# Project.Phase.2 — Inventory, Expiry & Replenishment (IER) Data Mart

**Phase 2.** A second data mart, built in the same warehouse as Phase 1 and sharing its conformed dimensions
(`dim_date`, `dim_medicine`, `dim_warehouse`). It is built from `02_manufacturing_data`,
`03_manufacturer_delivery_data` and `04_warehouse_data`, automated with Apache Airflow, and refreshed twice
(BASE → R1 → R2). Its goal is to eliminate warehouse stockouts, overstocking and expiry waste.

## Deliverables

| # | Requirement | Where |
|---|---|---|
| 1 | Phase.2.Report (PDF, ≤ 5 pages): data-engineering dashboards and DWH details | [`Phase.2.Report.pdf`](Phase.2.Report.pdf) |
| 2 | Phase.2.DWH.Excel | [`Phase.2.DWH.Excel.xlsx`](Phase.2.DWH.Excel.xlsx) |
| 2 | Phase.2.BI.Excel | [`Phase.2.BI.Excel.xlsx`](Phase.2.BI.Excel.xlsx) |
| 3 | Demo video (≤ 5 min) | [Demo video (Google Drive)](https://drive.google.com/drive/folders/1HkG0L2jCFO_RUBg7l59u_AwpzqK71w9G?usp=sharing) |
| 4 | All code (Airflow etc.) | repository root (Phase 2 files listed below) |
| 5 | Group member information | [root README](../README.md#group-members) and the cover sheet of both Excel files |

## What was built

| Layer | Phase 2 component |
|---|---|
| Ingestion | The existing generator, file-watcher and `sdi_01_batch_ingestion` load the 3 sources into Postgres staging |
| Warehouse (DuckDB) | `sql/duckdb/02_inventory_mart.sql`, `sdi/warehouse/inventory.py`: periodic snapshot fact partitioned by snapshot month, 2 accumulating facts, 5 new dimensions, metrics aggregate |
| Airflow | `dags/inv_03_inventory_transform.py` (daily snapshot extraction, one mapped task per partition), `dags/inv_04_query_layer.py`, `dags/inv_06_bi_refresh.py`; chained into `sdi_99_refresh_cycle` |
| Query layer | `sdi/query/inv_queries.py`: 7 questions × 4 tiers (staging, star schema, full Parquet, partition-pruned Parquet) |
| Serving + BI | `sdi/bi/inv_publish.py` (Postgres schema `inv_bi`, range-partitioned fact), `sdi/bi/inv_superset.py` (4 Superset dashboards) |
| DE monitoring | Grafana dashboard **IER · 5 · Phase 2 Inventory Mart** (`grafana/dashboards/05_inventory_phase2.json`) |
| Deliverable builders | `scripts/build_phase2_dwh_excel.py`, `scripts/build_phase2_bi_excel.py`, `scripts/build_phase2_report.py`, `scripts/make_phase2_figures.py` |

## Dashboards (Superset, http://localhost:8088)

| Dashboard | Business question it answers |
|---|---|
| IER · INV-1 · Regional Warehouse Stockout vs Overstock Monitor | Which positions will stock out next, and where is excess stock tied up? |
| IER · INV-2 · Near-Expiry Risk Matrix (30 / 60 / 90 days) | How much stock expires before it is sold, where, and for how much money? |
| IER · INV-3 · FEFO Compliance per Warehouse | Do warehouses pick the earliest-expiring lot first? |
| IER · INV-4 · Replenishment Pipeline & Refresh Tracker | Is replenishment fast and reliable, and did the data refresh? |

## Folder contents

| Path | What it is |
|---|---|
| `screenshots/BASE/`, `screenshots/R1/`, `screenshots/R2/` | The four inventory dashboards captured right after each refresh |
| `figures/` | Architecture, star schema, data-engineering panels and refresh KPIs used in the report |
