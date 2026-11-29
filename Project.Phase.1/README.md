# Project.Phase.1 — SDI Data Mart up to the Query Layer

**Phase 1, Milestone 1.** Sales & Demand Intelligence (SDI) data mart, implemented up to the query layer:
oversampling → batch + streaming ingestion → PostgreSQL staging → DuckDB star schema → optimised query layer,
observed through Grafana data-engineering dashboards.

## Deliverables

| # | Requirement | Where |
|---|---|---|
| 1 | Phase.1.Report (PDF, ≤ 5 pages) | [`Phase.1.Report.pdf`](Phase.1.Report.pdf) |
| 2 | SDI.Excel (complete) | [`SDI.Excel.xlsx`](SDI.Excel.xlsx) (26 sheets) |
| 3 | Demo video (≤ 5 min) | [Google Drive](https://drive.google.com/drive/folders/1264p06CBMcvZOJBQY-h6htO9d8-MXxNf?usp=sharing) |
| 4 | All code (Airflow etc.) | repository root: `dags/`, `sdi/`, `sql/`, `scripts/`, `grafana/`, `docker-compose.yml` |
| 5 | Group member information | [root README](../README.md#group-members) and `SDI.Excel.xlsx` sheet `00_Cover` |
| – | Oversampling report (1–2 pages) | [`Oversampling.Report.pdf`](Oversampling.Report.pdf) |
| – | Grafana DE dashboards (batch, streaming, storage, query) | `../grafana/dashboards/` (screenshots in [`figures/`](figures/)) |

## Contents of `figures/`

| File | What it shows |
|---|---|
| `architecture.png` | End-to-end pipeline architecture |
| `star_schema.png` | SDI star schema / fact constellation |
| `dag_flow.png` | The Airflow DAGs and how they chain |
| `dash_batch.png`, `dash_stream.png`, `dash_storage.png`, `dash_query.png` | Grafana data-engineering dashboards |
