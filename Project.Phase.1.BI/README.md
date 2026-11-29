# Project.Phase.1.BI — SDI Business Intelligence Layer

**Phase 1, Milestone 2.** The SDI data mart taken up to the BI layer: Airflow publishes the mart into a Postgres
serving schema (`sdi_bi`) and keeps four Apache Superset dashboards up to date after every data refresh.

## Deliverables

| # | Requirement | Where |
|---|---|---|
| 1 | Phase.1.BI.Report (PDF, ≤ 5 pages) | [`Phase.1.BI.Report.pdf`](Phase.1.BI.Report.pdf) (5 pages) |
| 2 | SDI.Excel.BI (complete) | [`SDI.Excel.BI.xlsx`](SDI.Excel.BI.xlsx) (23 sheets) |
| 3 | Demo video (≤ 5 min, data refreshed twice) | [Google Drive](https://drive.google.com/drive/folders/16kw8se-JvA-J229vbjVVez8JCQS-Qvax?usp=sharing) |
| 4 | All code (Airflow etc.) | repository root — BI code: `sdi/bi/`, `dags/sdi_06_bi_refresh.py`, `bi/superset/`, `docker/Dockerfile.superset` |
| 5 | Group member information | [root README](../README.md#group-members) and `SDI.Excel.BI.xlsx` sheet `00_Cover` |
| 6 | Refresh evidence (dashboards / DWH refreshed twice) | [`screenshots/`](screenshots/) `BASE` → `R1` → `R2`, and `SDI.Excel.BI.xlsx` sheets `08`, `09`, `15–17` |

## Dashboards (Superset, http://localhost:8088)

| Dashboard | Business question it answers |
|---|---|
| BI-1 · Hospital Forecast vs Actual & Unfulfilled Demand | Are hospital forecasts keeping up with consumption, and where is demand lost? |
| BI-2 · Channel Revenue Split & Gross Margin | How do Retail, Hospital pharmacy and E-commerce compare on revenue and margin? |
| BI-3 · Fast vs Slow-moving Medicines (Cold Chain) | Which medicines move fast or slow, by therapeutic class? |
| BI-4 · Unified Demand & Refresh Tracker | What is total demand across all channels, and did the data refresh? |

Every dashboard has a refresh-status banner, a filter bar, cross-filtering, drill-to-detail and 30-second auto-refresh.

## Refresh run captured here

| Refresh | Data as of | Sales rows | Medicines |
|---|---|---|---|
| BASE | 2025-12-31 | 500,000 | 63 |
| R1 | 2026-01-31 | 511,221 | 63 |
| R2 | 2026-02-28 | 522,478 | 65 |

## Folder contents

| Path | What it is |
|---|---|
| `screenshots/BASE/`, `screenshots/R1/`, `screenshots/R2/` | The four dashboards captured right after each refresh |
| `figures/bi_architecture.png` | BI architecture and the `sdi_06_bi_refresh` DAG |
| `figures/bi_refresh_kpis.png` | Headline KPIs after each refresh |
| `figures/bi_crops/` | Dashboard crops used in the report |
