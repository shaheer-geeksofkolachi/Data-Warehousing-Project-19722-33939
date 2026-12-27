# Data Warehousing Project — Pharmaceutical Cold Supply Chain

Automated DWH + BI pipeline orchestrated by **Apache Airflow 3**, built in phases. Each phase delivers one data mart;
all marts share one pipeline and conformed dimensions so they can later be combined into an enterprise fact constellation.

## Assignments

| Assignment | Scope | Deliverables folder | Status |
|---|---|---|---|
| **Project.Phase.1** | Phase 1, Milestone 1 — Sales & Demand Intelligence (SDI) mart up to the **query layer** | [`Project.Phase.1/`](Project.Phase.1/) | Submitted |
| **Project.Phase.1.BI** | Phase 1, Milestone 2 — SDI **BI layer** with automated refresh ([demo video](https://drive.google.com/drive/folders/16kw8se-JvA-J229vbjVVez8JCQS-Qvax?usp=sharing)) | [`Project.Phase.1.BI/`](Project.Phase.1.BI/) | Submitted |
| **Project.Phase.2** | Phase 2 — Inventory, Expiry & Replenishment (IER) mart: DWH, data-engineering and BI dashboards ([demo video](https://drive.google.com/drive/folders/1HkG0L2jCFO_RUBg7l59u_AwpzqK71w9G?usp=sharing)) | [`Project.Phase.2/`](Project.Phase.2/) | Submitted |
| **Project.Phase.3** | Phase 3 — Traceability & Cold Chain Performance (TCP) mart: IoT micro-batch streaming, dynamic range validation, hourly thermal exposure, DE and BI dashboards ([demo video](https://drive.google.com/drive/folders/1Vt_sju2CYLQd7vaSz39URt_zDCn9VXki?usp=sharing)) | [`Project.Phase.3/`](Project.Phase.3/) | Submitted |
| Phase 3 | Traceability & Cold Chain Performance mart | — | Upcoming |

Each deliverables folder has its own README listing every required item (report, Excel file, demo video link,
screenshots). The code is shared and lives at the repository root (see *Repository layout*).

## Group members

| # | Name | ERP |
|---|------|-----|
| 1 | Muhammad Zohair Khan | 33939 |
| 2 | Shaheer Ahmed Farooqui | 19722 |

## The problem we solve

**Planners cannot see true medicine demand, so hospitals are under-supplied and production is planned on incomplete
signals.** Demand arrives through three disconnected systems at different grains: pharmacy POS (transactions),
e-commerce (orders) and hospital ERP exports (hospital × medicine × month). In the 2023–2025 history:

* hospitals requested **6.22 M** packs but received **5.77 M** → a **7.3 % supply gap** (456 k packs)
* forecasts under-shoot consumption in **all 7 disease categories** (bias −1.05 %)
* **117,758** packs were emergency requests (11 % of hospital-months)
* Pain & Inflammatory carries **40 %** of stock-out days; one hospital carries **43 %** of unfulfilled demand

The SDI mart unifies the three demand streams on conformed dimensions (medicine, date, geography, channel) and answers
13 business questions (forecast accuracy, supply-gap funnel, unfulfilled/emergency hotspots, channel revenue & margin,
growth, medicine velocity incl. cold-chain items, unified demand by region, promotions, e-commerce fulfilment, SCD2
price-change impact).

## Architecture

![architecture](Project.Phase.1/figures/architecture.png)

| Layer | Tech | Code | DAG |
|---|---|---|---|
| Oversampling | pandas / numpy | `sdi/generator/oversample.py` | `sdi_00_data_generator` |
| Batch ingestion | watchdog + FastAPI + Airflow | `sdi/ingestion/{watcher,api,batch_loader,validation}.py` | `sdi_01_batch_ingestion` |
| Stream ingestion | FastAPI + producer | `sdi/ingestion/{stream_producer,api}.py` | `sdi_02_stream_ingestion` |
| Storage / staging | PostgreSQL 16 | `sql/postgres/*.sql`, `sdi/ingestion/staging_ddl.py` | `sdi_05_storage_metrics` |
| Transform & model | DuckDB | `sql/duckdb/01_star_schema.sql`, `sdi/warehouse/transform.py` | `sdi_03_transform` |
| Query layer | DuckDB + Postgres | `sdi/query/{catalog,runner}.py` | `sdi_04_query_layer` |
| One-click refresh | Airflow | `dags/sdi_99_refresh_cycle.py` | `sdi_99_refresh_cycle` |
| BI serving + dashboards | Postgres `sdi_bi` + Superset 4.1 | `sdi/bi/{publish,superset}.py`, `bi/superset/` | `sdi_06_bi_refresh` |
| DE dashboards | Grafana 11 | `grafana/` (provisioned) | – |

![star schema](Project.Phase.1/figures/star_schema.png)

**BI layer (Project.Phase.1.BI):**

![BI architecture](Project.Phase.1.BI/figures/bi_architecture.png)

## Quick start (Docker)

```bash
# 1. put the provided data in data/source/ (not committed: files exceed GitHub's 100 MB limit)
#    BASE_Pharma_Supply_Chain_Source_Data.xlsx  +  01_master_data.csv ... 07_iot_streaming_data.csv
#    (see data/source/README.md for exact names)
# 2. start everything
cp .env.example .env
docker compose up -d --build
```

| Service | URL |
|---|---|
| Airflow UI | http://localhost:8080 (local demo: every user is admin) |
| Grafana | http://localhost:3000 (anonymous viewer, admin/admin) → folder *SDI Phase 1 - Data Engineering* (Phase 3: *TCP · 6 · Phase 3 Telemetry & Cold Chain*) |
| Ingestion API (Swagger) | http://localhost:8000/docs |
| Superset (BI) | http://localhost:8088 (admin/admin) → Dashboards → *SDI · BI-1 … BI-4* (Phase 1) *IER · INV-1 … INV-4* (Phase 2) and *TCP-1 … TCP-3* (Phase 3), created on the first refresh |
| Postgres | localhost:5432 `pharma_sdi` (postgres/postgres) |

Then in Airflow trigger **`sdi_99_refresh_cycle`** three times with `refresh_tag` = `BASE`, then `R1`, then `R2`
(or drop the generated files in `data/landing/` yourself — the file-watcher picks them up).

> **Clean slate:** `docker compose down -v` only removes the Postgres volume. `./data` is a bind mount, so the DuckDB
> mart, Parquet lake and archived files survive it. After `docker compose down -v` and `docker compose up -d --build`,
> also run `docker compose exec airflow python /opt/sdi/scripts/reset_environment.py --yes` before triggering BASE.

### Without Docker (what we used to test)

```bash
pip install -r requirements.txt
export SDI_PG_DSN="host=localhost dbname=pharma_sdi user=postgres password=postgres"
python -m sdi.ingestion.staging_ddl                    # schemas
uvicorn sdi.ingestion.api:app --port 8000 &            # ingestion API
python -m sdi.ingestion.watcher &                      # file-watcher
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags SDI_PROJECT_ROOT=$PWD
scripts/run_cycle_with_airflow.sh BASE                 # runs every DAG with `airflow dags test`
scripts/run_cycle_with_airflow.sh R1
scripts/run_cycle_with_airflow.sh R2
python scripts/build_grafana_dashboards.py             # regenerate dashboard JSON
python scripts/make_figures.py && python scripts/build_sdi_excel.py && python scripts/build_reports.py
```

### Rebuilding the deliverables

1. Put the group in `group_members.csv` (`name,student_id`).
2. Save Grafana screenshots over `Project.Phase.1/figures/dash_batch.png`, `dash_stream.png`, `dash_storage.png`, `dash_query.png`
   (the report detects real screenshots, captions them as such and scales them to keep 5 pages).
3. Rebuild inside the running stack:
   `docker compose exec airflow bash -c "cd /opt/sdi && python scripts/build_sdi_excel.py && python scripts/build_reports.py"`
   (do NOT run `make_figures.py` afterwards - it would overwrite the screenshots with preview renders).

4. BI deliverables (after a BASE → R1 → R2 run, screenshots taken after each refresh with
   `python scripts/screenshot_bi.py Project.Phase.1.BI/screenshots/<TAG>`):
   `python scripts/make_bi_figures.py && python scripts/build_sdi_excel_bi.py && python scripts/build_bi_report.py`
   (then recalculate the workbook formulas, e.g. open and save it in Excel / LibreOffice).

`python scripts/reset_environment.py --yes` wipes staging/ops/mart for a clean demo.

## Phase 2 — Inventory, Expiry & Replenishment mart (Project.Phase.2)

**Problem:** regional warehouses run out of some medicines while overstocking others, and stock expires on the shelf.
The IER mart combines the daily warehouse snapshots, production batches and plant-to-warehouse shipments. It computes
**days of shelf life left, days of cover with a stockout-risk band, FEFO compliance (as reported by the warehouse
system and as re-checked by the pipeline) and 30/60/90-day expiry exposure**, and refreshes them with every load.

* **DWH:** periodic snapshot fact (lot × day) **partitioned by snapshot month** (DuckDB load unit, Hive-partitioned
  Parquet, Postgres range partitions), 2 accumulating facts (production, shipments), 5 new dimensions, and the conformed
  `dim_date` / `dim_medicine` / `dim_warehouse` shared with Phase 1.
* **Airflow:** `inv_03_inventory_transform` (daily snapshot extraction with one dynamically-mapped task per partition),
  `inv_04_query_layer` (4-tier benchmark incl. partition pruning), `inv_06_bi_refresh` (serving schema `inv_bi` +
  Superset). `sdi_03_transform` triggers the inventory transform; `sdi_99_refresh_cycle` refreshes both marts.
* **Dashboards:** Grafana **IER · 5 · Phase 2 Inventory Mart** (data engineering) and 4 Superset dashboards
  (`IER · INV-1 … INV-4`).

## Phase 3 — Traceability & Cold Chain Performance mart (Project.Phase.3)

**Problem:** every batch of medicine must stay inside its allowed temperature range from release to dispensing, and
regulators expect proof. The TCP mart joins the IoT sensor logs (warehouse cold rooms and in-transit loggers), shipments
and warehouse lots, judges every reading against **the medicine's own limits** (not the logger's setting), and
traces each batch to a release decision.

* **Streaming:** the generator queues new sensor events; `tcp_03_telemetry_microbatch` runs **every 2 minutes**, streams
  them through the ingestion API in micro-batches of 250 and transforms only the new readings (watermark in `ops`).
* **DWH:** `fact_sensor_reading` (partitioned by event month: DuckDB, Hive Parquet, Postgres range partitions),
  `fact_thermal_exposure_hourly` (minutes out of range, degree-minutes, MKT as additive Arrhenius sums),
  `fact_excursion` + bridge to lots, `fact_batch_integrity`, new `dim_device` / `dim_vehicle`, and the conformed
  dimensions shared with Phases 1-2. Reconciliation (10 checks) runs before the watermark moves.
* **Airflow:** `tcp_03_telemetry_microbatch`, `tcp_04_query_layer` (4-tier benchmark), `tcp_06_bi_refresh` (serving
  schema `tcp_bi` + Superset). `sdi_99_refresh_cycle` refreshes all three marts.
* **Dashboards:** Grafana **TCP · 6 · Phase 3 Telemetry & Cold Chain** (data engineering) and 3 Superset dashboards:
  TCP-1 excursion heatmaps, TCP-2 carrier OTIF & freight cost, TCP-3 batch traceability.
* **Our run:** 293,425 readings (BASE) → 302,644 (R1, 9,219 streamed in 37 micro-batches) → 310,705 (R2); 1,156
  excursions, 594 batches traced (164 to quarantine); 5 mis-configured loggers caught (506 breaches their own alarms
  missed); 45 Superset charts with 0 errors after every refresh; reconciliation 10/10 (DWH) and 7/7 (BI).

## Results of our run (BASE + R1 + R2) — Project.Phase.1

Clean run on the Docker stack (`docker compose down -v` + reset, then `sdi_99_refresh_cycle` BASE → R1 → R2):
every DAG run succeeded, including the watcher-triggered and scheduled ones, with no failed or retried tasks.

| | BASE | R1 (Jan-2026) | R2 (Feb-2026) |
|---|---|---|---|
| Batch rows loaded / rejected | 934,448 / 0 | 14,239 / 23 | 13,023 / 22 |
| Streamed sales events (malformed) | – | 11,221 (97) | 11,257 (98) |
| fact_sales rows | 500,000 | 511,221 | 522,478 |
| Reconciliation staging = mart | ✅ | ✅ | ✅ |

* Streaming: ~396 events/s, avg end-to-end latency ~82 ms (p95 ~123 ms)
* Query layer: Postgres staging ~291.6 ms avg → star schema ~8.2 ms → optimised star ~2.7 ms (≈ 108× faster)
* Storage: sales take 357 MB in the Postgres row store vs 26 MB in the DuckDB columnar fact (≈ 14×)
* SCD: 5 medicine price versions, 1 Type-1 rename, 2 new medicines, HOSP003 bed expansion (2 versions)
* BI (Project.Phase.1.BI): 47 Superset charts render with 0 errors after every refresh (avg fetch ≈ 80 ms);
  BI ↔ mart ↔ staging reconciliation 7/7 PASS

## Key design decisions

* **Idempotent everywhere** — PK-protected staging (`ON CONFLICT DO NOTHING`), anti-join fact loads, watermark committed
  only after reconciliation → any task can be re-run.
* **Quality gates fail the DAG** — staging = mart reconciliation, cross-tier result equivalence of every business query,
  no missing month in date coverage.
* **Safe under concurrency** — the watcher-driven chain and the orchestrator can overlap. Every task that opens DuckDB
  takes a cross-process mart lock (tasks wait, never collide); `ops.mart_state` is LOADING between extract and
  reconcile, and the query benchmark only runs on a READY mart. The staging tier reads the committed-snapshot views
  `staging.c_stg_*` (rows up to the committed watermark), so all query tiers describe the same data even mid-stream.
* **Data-quality findings handled explicitly** (SDI.Excel `05_Data_Quality`): Excel timestamps are UTC+05:00 (converted
  to UTC); 22 % of sales are year-start bulk postings (flagged in a junk dimension, excluded from trend KPIs); GS1 ids
  kept as text; "Hospital" channel derived from pharmacy type.
* **Grafana reads only the `ops` schema** in Postgres; dashboards are version-controlled JSON (`scripts/build_grafana_dashboards.py`).

## Repository layout

```
Project.Phase.1/     Milestone 1 deliverables: Phase.1.Report.pdf, SDI.Excel.xlsx, Oversampling.Report.pdf, figures/
Project.Phase.1.BI/  Milestone 2 deliverables: Phase.1.BI.Report.pdf, SDI.Excel.BI.xlsx, screenshots/{BASE,R1,R2}, figures/
Project.Phase.2/     Phase 2 deliverables: Phase.2.Report.pdf, Phase.2.DWH.Excel.xlsx, Phase.2.BI.Excel.xlsx, screenshots/, figures/
Project.Phase.3/     Phase 3 deliverables: Phase.3.Report.pdf, Phase.3.DWH.Excel.xlsx, Phase.3.BI.Excel.xlsx, screenshots/{BASE,R1,R2}, figures/
group_members.csv    group members (read by the report / Excel builders)
dags/                Airflow DAGs (one per layer + BI refresh + orchestrator) and shared defaults/callbacks
sdi/                 Python package: config, sources registry, generator, ingestion, warehouse, query, monitoring, bi
bi/superset/         Superset config (mounted into the superset containers)
sql/postgres         ops / rejects schemas + generated staging DDL
sql/duckdb           star schema DDL (dims, facts, role-playing views)
grafana/             provisioning (datasource, dashboard provider) + 7 dashboard JSON files (00-04 Phase 1, 05 Phase 2, 06 Phase 3)
scripts/             reset, run cycle, build dashboards / figures / Excel files / reports / BI screenshots
data/                source/ (you add), landing/, archive/, stream_queue/, generated/, mart/ (all git-ignored)
```
