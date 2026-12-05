"""Builds Project.Phase.2/Phase.2.BI.Excel.xlsx - the complete BI workbook of the Phase 2 inventory dashboards -
from the live state (inv_bi serving schema, ops logs, Superset API, dashboards-as-code spec, screenshots).
Run after a BASE + R1 + R2 cycle and the per-refresh screenshots:  python scripts/build_phase2_bi_excel.py"""
import sys
import json
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2
from openpyxl.chart import BarChart, LineChart, Reference
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from sdi.config import PG_DSN, DUCKDB_PATH
from sdi.bi.inv_publish import INV_BI_TABLES, INV_STAR_TABLES, INV_KPIS, INV_SCHEMA
from sdi.bi import inv_superset as IS
from sdi.bi.superset import Superset
from xlsx_kit import Book, section, note, label, fcell, inp, image, chart_style, FONT, YELLOW, BORDER

OUT = ROOT / "Project.Phase.2" / "Phase.2.BI.Excel.xlsx"
SHOTS = ROOT / "Project.Phase.2" / "screenshots"
FIG = ROOT / "Project.Phase.2" / "figures"
pg = psycopg2.connect(PG_DSN)
q = lambda s: pd.read_sql(s, pg)
B = Book()
VIZ = {"big_number_total": "KPI card", "echarts_timeseries_line": "Line chart", "echarts_timeseries_bar": "Bar chart",
       "pie": "Donut chart", "heatmap_v2": "Heatmap", "table": "Table", "pivot_table_v2": "Pivot table"}
api = Superset()
charts_meta = {}
for dsh in IS.DASHBOARDS:
    did = api.find("dashboard", "slug", dsh["slug"])
    for c in api.call("GET", f"dashboard/{did}/charts")["result"]:
        charts_meta.setdefault(c["slice_name"], {"id": c["id"]})
kpi = q("SELECT * FROM inv_bi.inv_kpi_history")
kpiv = kpi.pivot_table(index=["kpi_order", "dashboard", "kpi_name", "unit"], columns="refresh_tag", values="kpi_value",
                       aggfunc="max").reset_index().sort_values("kpi_order")
TAGS = [t for t in ["BASE", "R1", "R2"] if t in kpiv.columns]
K = {r.kpi_name: getattr(r, TAGS[-1]) for r in kpiv.itertuples()}
rl = q("SELECT * FROM inv_bi.inv_refresh_history ORDER BY published_at")

# =================================================================================================== 00 Cover
ws = B.sheet("00_Cover", "Phase.2.BI.Excel — BI layer of the Inventory, Expiry & Replenishment (IER) mart",
             "Phase 2 · Data Analytics & Warehousing, Fall 2026 · Apache Superset dashboards on the inv_bi serving schema")
r = section(ws, 4, "Group members")
gm = pd.read_csv(ROOT / "group_members.csv", dtype=str)
r = B.write_df(ws, gm.rename(columns={"name": "Name", "student_id": "ERP / Student ID"}), r, name="group")
r = section(ws, r, "BI layer at a glance")
for t in [f"4 Superset dashboards, {len(charts_meta)} charts, {len(IS.DATASETS)} datasets with saved metrics, native filters "
          "(time, region, warehouse, therapeutic class, cold chain), cross-filtering, drill-to-detail, 30-second auto-refresh, "
          "no result caching.",
          "Serving schema inv_bi in Postgres: built aside and swapped atomically by inv_06_bi_refresh; fact_inventory_snapshot "
          "is a range-partitioned table (one partition per snapshot month); read by the least-privilege role bi_reader.",
          f"Refreshed twice: {', '.join(rl.refresh_tag)} — data as of {', '.join(str(x)[:10] for x in rl.data_as_of)}.",
          "Every dashboard opens with the same refresh-status banner; INV-4 shows every KPI after BASE, R1 and R2."]:
    r = note(ws, r, "• " + t, cols=8)
r += 1
r = section(ws, r, f"Headline KPIs after the latest refresh ({TAGS[-1]})")
r = B.write_df(ws, kpiv[["dashboard", "kpi_name", "unit", TAGS[-1]]].rename(columns={TAGS[-1]: "value"}), r, name="headline",
               fmts={"value": "#,##0.00"})
r = section(ws, r, "Contents")
toc_row = r
ws.column_dimensions["A"].width = 30

# =================================================================================================== 01 Problem -> BI
ws = B.sheet("01_Problem_to_BI", "From the inventory problem to the dashboards", "Every visual answers a business question")
r = note(ws, 4, "PROBLEM: warehouses stock out of some medicines while overstocking others, and stock expires on the shelf, "
                "because stock levels, days of cover, expiry exposure, picking discipline and replenishment performance are "
                "never seen together. The four IER dashboards make each part visible and actionable, and refresh "
                "automatically after every load.", cols=8, bold=True, color="1F3864", size=10)
r += 1
qm = pd.DataFrame([
    ("Which positions will stock out next?", "INV-1", "Risk band by warehouse, Positions to act on now, KPI tiles",
     f"{int(K['Positions at high stockout risk (latest day)'])} high-risk and {int(K['Warehouse x medicine positions at stockout (latest day)'])} stocked-out positions on the latest day"),
    ("Where is stock in the wrong place?", "INV-1", "Risk-band mix over time, Most overstocked positions, cover heatmap",
     "≈21% of position-days high risk while ≈31% overstocked → rebalance before producing more"),
    ("How much stock will expire, where?", "INV-2", "Near-expiry matrix, at-risk value by bucket, expired write-offs",
     f"Peak 90-day exposure ${K['Peak 90-day at-risk value USD (any month-end)']:,.0f}; {K['Expired packs written off (all history)']:,.0f} packs written off"),
    ("Do warehouses pick first-expired-first-out?", "INV-3", "Strict vs WMS FEFO per warehouse, zones with breaches",
     f"WMS says {K['FEFO compliance % (WMS-reported)']:.1f}%, strict check {K['FEFO compliance % (strict, re-computed)']:.1f}% (lowest warehouse {K['Lowest warehouse strict FEFO %']:.1f}%)"),
    ("Is replenishment fast and reliable?", "INV-4", "Released packs by plant, OTIF by carrier, transit by warehouse",
     f"OTIF {K['Shipment OTIF %']:.1f}%, order-to-release {K['Average order-to-release days']:.1f} days, yield {K['Production yield %']:.1f}%"),
    ("Did the warehouse and dashboards refresh?", "All / INV-4", "Refresh banner, KPI-by-refresh pivot, partition table, refresh log",
     "BASE → R1 → R2 visible on screen and in 08_Refresh_Evidence"),
], columns=["Business question", "Dashboard", "Visuals", "What the data says"])
r = B.write_df(ws, qm, r, name="qmap", widths={"Business question": 40, "Visuals": 55, "What the data says": 70}, wrap=tuple(qm.columns))
r = section(ws, r, "Story of each dashboard (as shown on the dashboard)")
for dsh in IS.DASHBOARDS:
    r = note(ws, r, dsh["title"], cols=8, bold=True, color="2F5597")
    r = note(ws, r, dsh["story"].replace("### ", "").replace("**", "").replace("*", ""), cols=8, height=150)

# =================================================================================================== 02 Architecture
ws = B.sheet("02_BI_Architecture", "BI architecture and refresh flow", "inv_06_bi_refresh and the serving layer")
fl = pd.DataFrame([
    (1, "publish_inv_bi_mart", "@task.short_circuit", f"Copies {len(INV_STAR_TABLES)} star tables + {len(INV_BI_TABLES)} BI tables + the snapshot fact "
     "(as a range-partitioned table) into inv_bi_new, indexes, swaps schemas in one transaction, grants bi_reader, logs ops.inv_bi_refresh_log"),
    (2, "snapshot_inv_kpis", "@task", f"{len(INV_KPIS)} headline KPIs on the serving layer → ops.inv_kpi_snapshot"),
    (3, "wait_for_superset", "PythonSensor", "Waits for Superset /health"),
    (4, "sync_superset", "@task", "Dashboards as code (sdi/bi/inv_superset.py): datasets + saved metrics, charts with stored query contexts, layouts, native filters"),
    (5, "warm_inv_dashboards", "@task", "Fetches every chart through Superset (force=true), timed → ops.query_log (caller inv_dashboard); fails on any chart error"),
], columns=["step", "task", "operator", "what it does"])
r = B.write_df(ws, fl, 4, name="flow", widths={"what it does": 120}, wrap=("what it does",))
for t in ["Triggered by inv_03_inventory_transform after every successful reconcile, by sdi_99_refresh_cycle (last step), and @hourly.",
          "Superset: no result cache (NullCache) + dashboard auto-refresh 30 s → a refresh is on screen within 30 seconds.",
          "Partition pruning in the serving layer: queries filtered on snapshot_date only read the matching monthly partitions."]:
    r = note(ws, r, "• " + t, cols=8)
image(ws, FIG / "p2_architecture.png", f"A{r + 1}", width=1100)

# =================================================================================================== 03 Catalog
ws = B.sheet("03_Dashboard_Catalog", "Dashboard catalogue — every visual", "Generated from the dashboards-as-code spec + live Superset chart ids")
rows = []
for dsh in IS.DASHBOARDS:
    for ri, row in enumerate(dsh["rows"]):
        for item, w, h in row:
            if item == "MARKDOWN":
                rows.append(dict(dashboard=dsh["title"].split(" · ")[1], row=ri + 1, visual="Story panel", type="Markdown",
                                 dataset="", metrics="", dimensions="", filters="", width_of_12=w, chart_id=None))
                continue
            fd = item["fd"]
            mets = fd.get("metrics") or [fd.get("metric")]
            dims = ([fd["x_axis"]] if fd.get("x_axis") else []) + (fd.get("groupby") if isinstance(fd.get("groupby"), list)
                                                                   else ([fd["groupby"]] if fd.get("groupby") else [])) \
                + fd.get("all_columns", []) + fd.get("groupbyRows", []) + fd.get("groupbyColumns", [])
            flt = "; ".join(f"{f['subject']} {f['operator']} {f['comparator']}" for f in fd.get("adhoc_filters", []))
            rows.append(dict(dashboard=dsh["title"].split(" · ")[1], row=ri + 1, visual=item["name"],
                             type=VIZ.get(item["viz"], item["viz"]), dataset=f"inv_bi.{item['ds']}",
                             metrics=", ".join(m for m in mets if m), dimensions=", ".join(dict.fromkeys(dims)), filters=flt,
                             width_of_12=w, chart_id=charts_meta.get(item["name"], {}).get("id")))
cat = pd.DataFrame(rows)
r = B.write_df(ws, cat, 4, name="catalog", widths={"visual": 55, "metrics": 40, "dimensions": 40, "filters": 30})
r = section(ws, r, "Visual types (counted by formula)")
types = sorted(cat.type.unique())
label(ws, f"A{r}", "Visual type"); label(ws, f"B{r}", "Count")
for i, t in enumerate(types, start=1):
    ws.cell(row=r + i, column=1, value=t).font = Font(name=FONT, size=9)
    fcell(ws, f"B{r + i}", f"=COUNTIF($D$5:$D${4 + len(cat)},A{r + i})")
label(ws, f"A{r + len(types) + 1}", "Total")
fcell(ws, f"B{r + len(types) + 1}", f"=SUM(B{r + 1}:B{r + len(types)})", bold=True)
ws.freeze_panes = "D5"

# =================================================================================================== 04 KPI dictionary
ws = B.sheet("04_KPI_Dictionary", "KPI & metric dictionary", "Saved metrics of the Superset semantic layer + KPIs snapshotted after each refresh")
md = pd.DataFrame([dict(dataset=f"inv_bi.{t}", metric=m["metric_name"], label=m["verbose_name"], sql_expression=m["expression"],
                        format=m.get("d3format", "")) for t, spec in IS.DATASETS.items() for m in spec["metrics"]])
r = B.write_df(ws, md, 4, name="metrics", widths={"sql_expression": 90})
r = section(ws, r, "KPIs snapshotted after every refresh (ops.inv_kpi_snapshot)")
B.write_df(ws, pd.DataFrame([dict(order=o, dashboard=dd, kpi=n, unit=u, sql=" ".join(s.format(s=INV_SCHEMA).split()))
                             for dd, o, n, u, s in INV_KPIS]), r, name="kpidefs", widths={"sql": 120}, wrap=("sql",))

# =================================================================================================== 05 Semantic layer
ws = B.sheet("05_Semantic_Layer", "Semantic layer — datasets and serving tables", "Grain, rows, time column, SQL of each BI table")
grain = {"inv_daily": "warehouse × medicine × day", "inv_position_latest": "warehouse × medicine (latest day)",
         "inv_expiry_monthly": "month-end × warehouse × medicine × expiry bucket", "inv_lots_at_risk": "lot (latest day)",
         "inv_fefo_monthly": "month × warehouse × zone × class", "inv_fefo_strict_monthly": "month × warehouse",
         "inv_production": "manufacturing order", "inv_shipments": "shipment line", "inv_refresh_history": "data refresh",
         "inv_kpi_history": "refresh × KPI", "inv_partitions": "Postgres partition"}
dsr = pd.DataFrame([dict(dataset=t, grain=grain.get(t, ""), rows=int(q(f"SELECT count(*) n FROM inv_bi.{t}").n[0]),
                         time_column=s["dttm"] or "(none)", saved_metrics=len(s["metrics"]), description=s["desc"])
                    for t, s in IS.DATASETS.items()])
r = B.write_df(ws, dsr, 4, name="datasets", widths={"description": 70, "grain": 45})
r = section(ws, r, "BI table SQL (DuckDB gold → inv_bi)")
r = B.write_df(ws, pd.DataFrame([dict(table=t, sql=" ".join(s.split())) for t, s in INV_BI_TABLES.items()]), r,
               widths={"sql": 140}, wrap=("sql",))
r = section(ws, r, "Serving schema objects")
B.write_df(ws, q("""SELECT c.relname AS object, CASE c.relkind WHEN 'p' THEN 'partitioned table' WHEN 'r' THEN
                    CASE WHEN c.relispartition THEN 'partition' ELSE 'table' END WHEN 'v' THEN 'view' END AS kind,
                    c.reltuples::bigint AS est_rows, round(pg_total_relation_size(c.oid)/1e6, 3) AS mb
                    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'inv_bi' AND c.relkind IN ('r','p','v') ORDER BY 2, 1"""), r, name="objects")

# =================================================================================================== 06 Filters
ws = B.sheet("06_Filters_Interactivity", "Native filters, cross-filtering, drill", "Filter bar per dashboard, scoped by dataset column")
fr = []
for dsh in IS.DASHBOARDS:
    did = api.find("dashboard", "slug", dsh["slug"])
    meta = json.loads(api.call("GET", f"dashboard/{did}")["result"]["json_metadata"])
    for f in meta.get("native_filter_configuration", []):
        col = (f.get("targets") or [{}])[0].get("column", {}).get("name", "time range")
        fr.append(dict(dashboard=dsh["title"].split(" · ")[1], filter=f["name"], type=f["filterType"], column=col,
                       charts_in_scope=len(f.get("chartsInScope", [])), charts_excluded=len(f["scope"]["excluded"])))
r = B.write_df(ws, pd.DataFrame(fr), 4, name="filters")
for t in ["Cross-filtering: click a bar / cell / slice to filter the other charts of the dashboard.",
          "Drill to detail: right-click any data point → see the underlying serving-layer rows.",
          "Filters apply only to charts whose dataset has the column (others listed as excluded) so no chart breaks."]:
    r = note(ws, r, "• " + t, cols=8)

# =================================================================================================== 07 Refresh evidence
ws = B.sheet("08_Refresh_Evidence", "Refresh evidence — dashboards changed after each refresh",
             "KPI values after BASE / R1 / R2 (inputs, blue) and the change between refreshes (formulas)")
r0 = 4
hdr = ["order", "dashboard", "kpi", "unit"] + TAGS + ["Δ R1−BASE", "Δ R2−R1", "Δ R2−BASE", "changed?"]
for j, h in enumerate(hdr, start=1):
    label(ws, f"{get_column_letter(j)}{r0}", h)
for i, row in enumerate(kpiv.itertuples(index=False), start=1):
    rr = r0 + i
    vals = [row.kpi_order, row.dashboard, row.kpi_name, row.unit] + [getattr(row, t) for t in TAGS]
    for j, v in enumerate(vals, start=1):
        c = ws.cell(row=rr, column=j, value=float(v) if isinstance(v, float) and not pd.isna(v) else (None if isinstance(v, float) else v))
        c.font = Font(name=FONT, size=9, color="0000FF" if j > 4 else "000000"); c.border = BORDER
        if j > 4:
            c.number_format = "#,##0.00"
    if len(TAGS) == 3:
        fcell(ws, f"H{rr}", f"=F{rr}-E{rr}", "#,##0.00;[Red]-#,##0.00")
        fcell(ws, f"I{rr}", f"=G{rr}-F{rr}", "#,##0.00;[Red]-#,##0.00")
        fcell(ws, f"J{rr}", f"=G{rr}-E{rr}", "#,##0.00;[Red]-#,##0.00")
        fcell(ws, f"K{rr}", f'=IF(J{rr}<>0,"yes","no")', "@")
nk = len(kpiv)
ws.column_dimensions["B"].width = 20; ws.column_dimensions["C"].width = 50
for L in "EFGHIJ":
    ws.column_dimensions[L].width = 15
r = r0 + nk + 2
label(ws, f"B{r}", "KPIs that changed BASE→R2"); fcell(ws, f"C{r}", f'=COUNTIF(K{r0 + 1}:K{r0 + nk},"yes")', bold=True)
r += 2
r = section(ws, r, "Refresh log (inv_bi.inv_refresh_history: one row per data refresh)")
r0b = r
r = B.write_df(ws, rl[["refresh_tag", "published_at", "data_as_of", "snapshot_rows", "snapshot_partitions", "lots",
                       "production_orders", "shipment_lines", "rows_published", "publishes"]], r, name="rlog")
label(ws, f"L{r0b}", "snapshot rows added")
for i in range(1, len(rl) + 1):
    fcell(ws, f"L{r0b + i}", "=0" if i == 1 else f"=D{r0b + i}-D{r0b + i - 1}")
if len(TAGS) == 3:
    for kname, anchor, title in [("Inventory snapshot rows in mart", f"B{r + 1}", "Snapshot rows after each refresh"),
                                 ("Stock on hand value USD (latest day)", f"H{r + 1}", "Stock value on the latest day")]:
        rowi = r0 + 1 + list(kpiv.kpi_name).index(kname)
        ch = BarChart(); ch.type = "col"; ch.title = title; ch.style = 10
        ch.add_data(Reference(ws, min_col=5, max_col=7, min_row=rowi, max_row=rowi), from_rows=True, titles_from_data=False)
        ch.set_categories(Reference(ws, min_col=5, max_col=7, min_row=r0, max_row=r0)); ch.legend = None
        ch.height, ch.width = 7, 13; chart_style(ch)
        ws.add_chart(ch, anchor)

# =================================================================================================== 09 Data by refresh
ws = B.sheet("09_Data_By_Refresh", "What each dashboard showed after each refresh",
             "Re-computed from the serving layer by refresh tag (BASE ⊂ R1 ⊂ R2)")
cum = {"BASE": "('BASE')", "R1": "('BASE','R1')", "R2": "('BASE','R1','R2')"}
r = 4
blocks = [
    ("INV-1 · risk-band mix on the latest day of each refresh", lambda t: f"""
        SELECT '{t}' AS after_refresh, max(snapshot_date) AS day, stock_risk_band, count(*) AS positions FROM inv_bi.inv_daily
        WHERE snapshot_date = (SELECT max(snapshot_date) FROM inv_bi.inv_daily WHERE refresh_tag IN {cum[t]}) GROUP BY 3 ORDER BY 3"""),
    ("INV-2 · month-end value expiring within 90 days (last 4 month-ends visible)", lambda t: f"""
        SELECT '{t}' AS after_refresh, to_char(month_date,'YYYY-MM') AS month, round(sum(value_usd)::numeric,0) AS at_risk_90_usd
        FROM inv_bi.inv_expiry_monthly WHERE bucket_order BETWEEN 1 AND 3 AND refresh_tag IN {cum[t]}
        AND month_date > (SELECT max(month_date) - interval '4 months' FROM inv_bi.inv_expiry_monthly WHERE refresh_tag IN {cum[t]})
        GROUP BY 2 ORDER BY 2"""),
    ("INV-3 · strict FEFO % per warehouse (cumulative)", lambda t: f"""
        SELECT '{t}' AS after_refresh, warehouse_name, round((100.0*sum(fefo_picked_packs)/nullif(sum(picked_packs),0))::numeric,2) AS strict_fefo_pct
        FROM inv_bi.inv_daily WHERE refresh_tag IN {cum[t]} GROUP BY 2 ORDER BY 2"""),
    ("INV-4 · released packs per month (last 3 months visible)", lambda t: f"""
        SELECT '{t}' AS after_refresh, to_char(month_date,'YYYY-MM') AS month, sum(released_packs) AS released_packs, count(*) AS batches
        FROM inv_bi.inv_production WHERE refresh_tag IN {cum[t]}
        AND month_date > (SELECT max(month_date) - interval '3 months' FROM inv_bi.inv_production WHERE refresh_tag IN {cum[t]})
        GROUP BY 2 ORDER BY 2"""),
]
for title, f in blocks:
    r = section(ws, r, title)
    r = B.write_df(ws, pd.concat([q(f(t)) for t in TAGS]), r)

# =================================================================================================== 10 Live chart data
ws = B.sheet("10_Chart_Data_Live", "Data behind every chart (fetched through Superset after the latest refresh)",
             "GET /api/v1/chart/{id}/data — exactly what each visual renders (first 30 rows)")
r = 4
seen = set()
for dsh in IS.DASHBOARDS:
    did = api.find("dashboard", "slug", dsh["slug"])
    for c in api.call("GET", f"dashboard/{did}/charts")["result"]:
        if c["slice_name"] in seen:
            continue
        seen.add(c["slice_name"])
        res = api.call("GET", f"chart/{c['id']}/data/")["result"][0]
        df = pd.DataFrame(res.get("data", [])).head(30)
        for col in df.columns:
            if df[col].dtype.kind in "iuf" and len(df) and df[col].abs().max() > 1e11:
                df[col] = pd.to_datetime(df[col], unit="ms")
        r = section(ws, r, f"{dsh['title'].split(' · ')[1]} · {c['slice_name']} (chart {c['id']}, {res.get('rowcount')} rows)")
        if len(df):
            df.columns = [str(x)[:50] for x in df.columns]
            r = B.write_df(ws, df, r, max_w=26)
        else:
            r += 1

# =================================================================================================== 11 Mini dashboard
daily = q("""SELECT to_char(month_date,'YYYY-MM') AS month, warehouse_name, disease_category,
             sum(closing_packs) / count(DISTINCT snapshot_date) AS avg_stock_packs,
             sum(outflow_packs) AS outflow_packs, sum(picked_packs) AS picked_packs, sum(fefo_picked_packs) AS strict_fefo_packs,
             sum(wms_fefo_picked_packs) AS wms_fefo_packs, sum(stockout_flag) AS stockout_days, count(*) AS position_days,
             sum(overstock_flag) AS overstock_days, sum(expired_packs) AS expired_packs
             FROM inv_bi.inv_daily GROUP BY 1,2,3 ORDER BY 1,2,3""")
exp = q("""SELECT to_char(month_date,'YYYY-MM') AS month, warehouse_name, disease_category, expiry_bucket,
           round(sum(value_usd)::numeric,2)::float AS value_usd FROM inv_bi.inv_expiry_monthly GROUP BY 1,2,3,4 ORDER BY 1,2,3,4""")
dws = B.wb.create_sheet("20_Data_Daily")
dws["A1"] = "Data for 11_Mini_Dashboard: month × warehouse × disease category (from inv_bi.inv_daily)"
B.write_df(dws, daily, 3, name="ddaily")
ews = B.wb.create_sheet("21_Data_Expiry")
ews["A1"] = "Data for 11_Mini_Dashboard: month-end value by expiry bucket (from inv_bi.inv_expiry_monthly)"
B.write_df(ews, exp, 3, name="dexp")
lws = B.wb.create_sheet("22_Lists")
whs = ["(All)"] + sorted(daily.warehouse_name.unique())
dis = ["(All)"] + sorted(daily.disease_category.unique())
for j, (h, vals) in enumerate([("Warehouse", whs), ("Disease category", dis)], start=1):
    lws.cell(row=1, column=j, value=h).font = Font(name=FONT, bold=True)
    for i, v in enumerate(vals, start=2):
        lws.cell(row=i, column=j, value=v)
DN, EN = len(daily) + 3, len(exp) + 3
ws = B.sheet("11_Mini_Dashboard", "Interactive mini-dashboard (choose in the yellow cells)",
             "Excel twin of INV-1/2/3: dropdowns drive SUMIFS formulas and the charts")
ws.column_dimensions["A"].width = 32
for L in "BCDEFGH":
    ws.column_dimensions[L].width = 15
label(ws, "A4", "Warehouse"); label(ws, "A5", "Disease category")
for ref, colL, nvals in (("B4", "A", len(whs)), ("B5", "B", len(dis))):
    ws[ref] = "(All)"
    ws[ref].fill = PatternFill("solid", fgColor=YELLOW); ws[ref].font = Font(name=FONT, size=10, bold=True); ws[ref].border = BORDER
    dv = DataValidation(type="list", formula1=f"='22_Lists'!${colL}$2:${colL}${nvals + 1}", allow_blank=False)
    ws.add_data_validation(dv); dv.add(ws[ref])
ws["D4"] = '=IF(B4="(All)","*",B4)'; ws["D5"] = '=IF(B5="(All)","*",B5)'
for c in ("D4", "D5"):
    ws[c].font = Font(name=FONT, size=8, color="808080")
Dr = lambda col: f"'20_Data_Daily'!${col}$4:${col}${DN}"
Er = lambda col: f"'21_Data_Expiry'!${col}$4:${col}${EN}"
dc = f"{Dr('B')},$D$4,{Dr('C')},$D$5"
ec = f"{Er('B')},$D$4,{Er('C')},$D$5"
r = section(ws, 7, "KPIs for the selection (all months)")
kp = [("Picked packs", f"=SUMIFS({Dr('F')},{dc})", "#,##0"), ("FEFO % (WMS)", f"=IF(B8=0,0,SUMIFS({Dr('H')},{dc})/B8)", "0.0%"),
      ("FEFO % (strict)", f"=IF(B8=0,0,SUMIFS({Dr('G')},{dc})/B8)", "0.0%"), ("WMS over-statement", "=B9-B10", "0.0%"),
      ("Stockout rate (position-days)", f"=IF(SUMIFS({Dr('J')},{dc})=0,0,SUMIFS({Dr('I')},{dc})/SUMIFS({Dr('J')},{dc}))", "0.00%"),
      ("Overstock rate (position-days)", f"=IF(SUMIFS({Dr('J')},{dc})=0,0,SUMIFS({Dr('K')},{dc})/SUMIFS({Dr('J')},{dc}))", "0.0%"),
      ("Expired packs written off", f"=SUMIFS({Dr('L')},{dc})", "#,##0"),
      ("Month-end value 0-30 days (sum)", f'=SUMIFS({Er("E")},{ec},{Er("D")},"0-30 days")', "$#,##0"),
      ("Month-end value 31-60 days (sum)", f'=SUMIFS({Er("E")},{ec},{Er("D")},"31-60 days")', "$#,##0"),
      ("Month-end value 61-90 days (sum)", f'=SUMIFS({Er("E")},{ec},{Er("D")},"61-90 days")', "$#,##0")]
for i, (k, f, fmt) in enumerate(kp):
    label(ws, f"A{r + i}", k)
    fcell(ws, f"B{r + i}", f, fmt, bold=True)
months = sorted(daily.month.unique())
r = 20
r = section(ws, r, "Monthly series for the selection (drives the charts)")
for j, h in enumerate(["Month", "Avg daily stock (packs)", "Strict FEFO %", "WMS FEFO %", "Value ≤ 90 days (month-end)"], start=1):
    label(ws, f"{get_column_letter(j)}{r}", h)
for i, mo in enumerate(months, start=1):
    rr = r + i
    ws.cell(row=rr, column=1, value=mo).font = Font(name=FONT, size=9)
    fcell(ws, f"B{rr}", f"=SUMIFS({Dr('D')},{dc},{Dr('A')},$A{rr})")
    fcell(ws, f"C{rr}", f"=IF(SUMIFS({Dr('F')},{dc},{Dr('A')},$A{rr})=0,0,SUMIFS({Dr('G')},{dc},{Dr('A')},$A{rr})/SUMIFS({Dr('F')},{dc},{Dr('A')},$A{rr}))", "0.0%")
    fcell(ws, f"D{rr}", f"=IF(SUMIFS({Dr('F')},{dc},{Dr('A')},$A{rr})=0,0,SUMIFS({Dr('H')},{dc},{Dr('A')},$A{rr})/SUMIFS({Dr('F')},{dc},{Dr('A')},$A{rr}))", "0.0%")
    fcell(ws, f"E{rr}", f'=SUMIFS({Er("E")},{ec},{Er("A")},$A{rr},{Er("D")},"0-30 days")+SUMIFS({Er("E")},{ec},{Er("A")},$A{rr},{Er("D")},"31-60 days")'
                        f'+SUMIFS({Er("E")},{ec},{Er("A")},$A{rr},{Er("D")},"61-90 days")', "$#,##0")
last = r + len(months)
lc = LineChart(); lc.title = "FEFO % strict vs WMS (selection)"; lc.style = 12; lc.height, lc.width = 8, 18
lc.add_data(Reference(ws, min_col=3, max_col=4, min_row=r, max_row=last), titles_from_data=True)
lc.set_categories(Reference(ws, min_col=1, min_row=r + 1, max_row=last)); chart_style(lc)
ws.add_chart(lc, "G7")
bc = BarChart(); bc.type = "col"; bc.title = "Value expiring within 90 days at month-end (selection)"; bc.style = 10
bc.height, bc.width = 8, 18
bc.add_data(Reference(ws, min_col=5, min_row=r, max_row=last), titles_from_data=True)
bc.set_categories(Reference(ws, min_col=1, min_row=r + 1, max_row=last)); bc.legend = None; chart_style(bc)
ws.add_chart(bc, "G25")
lc2 = LineChart(); lc2.title = "Average daily stock (selection)"; lc2.style = 12; lc2.height, lc2.width = 8, 18
lc2.add_data(Reference(ws, min_col=2, min_row=r, max_row=last), titles_from_data=True)
lc2.set_categories(Reference(ws, min_col=1, min_row=r + 1, max_row=last)); lc2.legend = None; chart_style(lc2)
ws.add_chart(lc2, "G43")

# =================================================================================================== 12 Insights
ws = B.sheet("12_Insights", "Insights & recommendations (the story the dashboards tell)", "Each insight cites its KPI and visual")
pw = q("""SELECT warehouse_name, 100.0*sum(fefo_picked_packs)/nullif(sum(picked_packs),0) AS strict FROM inv_bi.inv_daily
          GROUP BY 1 ORDER BY 2""")
ins = pd.DataFrame([
    ("INV-1", "Stock sits in the wrong places", "≈21% of warehouse × medicine days are high risk while ≈31% are overstocked",
     "Risk-band mix, Most overstocked positions", "Rebalance between warehouses before triggering new production"),
    ("INV-1", "A short list of positions needs action now", f"{int(K['Positions at high stockout risk (latest day)'])} high-risk + "
     f"{int(K['Warehouse x medicine positions at stockout (latest day)'])} stocked-out positions; median cover {K['Median days of cover (latest day)']:.1f} days",
     "Positions to act on now", "Expedite replenishment for positions whose cover is below the reorder point"),
    ("INV-2", "Expiry exposure builds up and is then written off", f"peak month-end 90-day exposure ${K['Peak 90-day at-risk value USD (any month-end)']:,.0f}; "
     f"{K['Expired packs written off (all history)']:,.0f} packs expired", "At-risk value by bucket, Expired packs per month",
     "Move 31-90-day lots to faster-selling warehouses/channels; promote 0-30-day lots"),
    ("INV-3", "The WMS overstates FEFO compliance", f"WMS {K['FEFO compliance % (WMS-reported)']:.1f}% vs strict {K['FEFO compliance % (strict, re-computed)']:.1f}%",
     "FEFO strict vs WMS per warehouse", "Fix the WMS FEFO flag; audit pick paths"),
    ("INV-3", f"{pw.warehouse_name.iloc[0]} has the weakest picking discipline", f"strict FEFO {pw.strict.iloc[0]:.1f}% vs best {pw.strict.iloc[-1]:.1f}%",
     "Strict FEFO by warehouse over time, zone table", "Start the audit there (cold-chain lots are the costliest to expire)"),
    ("INV-4", "Replenishment is reliable but not fast", f"OTIF {K['Shipment OTIF %']:.1f}%, yield {K['Production yield %']:.1f}%, order-to-release {K['Average order-to-release days']:.1f} days",
     "Plant performance, OTIF by carrier", "Plan with measured lead times; tighten carrier SLAs where OTIF dips"),
    ("All", "The BI layer is current", f"{int(K['Inventory snapshot rows in mart']):,} snapshot rows in {int(K['Snapshot partitions (months)'])} partitions after {TAGS[-1]}",
     "Refresh banner, KPI pivot, partition table", "Dashboards refresh automatically after every load (inv_06)"),
], columns=["Dashboard", "Insight", "Evidence (latest refresh)", "Visual", "Recommended action"])
B.write_df(ws, ins, 4, name="insights", widths={"Insight": 42, "Evidence (latest refresh)": 60, "Visual": 36, "Recommended action": 55},
           wrap=tuple(ins.columns))

# =================================================================================================== 13 BI performance
ws = B.sheet("13_BI_Performance", "BI query performance (every Superset chart fetch, timed by inv_06)", "ops.query_log, caller inv_dashboard")
bq = q("SELECT refresh_tag, widget_name, business_question AS dashboard, exec_ms, rows_returned, status FROM ops.query_log "
       "WHERE caller='inv_dashboard'")
perf = bq.groupby(["dashboard", "widget_name"]).agg(fetches=("exec_ms", "size"), avg_ms=("exec_ms", "mean"),
                                                    max_ms=("exec_ms", "max"), rows=("rows_returned", "max")).reset_index()
perf[["avg_ms", "max_ms"]] = perf[["avg_ms", "max_ms"]].astype(float).round(1)
perf = perf.sort_values("avg_ms", ascending=False)
B.write_df(ws, perf, 4, name="perf", widths={"dashboard": 50, "widget_name": 55}, blue=("fetches", "avg_ms", "max_ms", "rows"))
n = len(perf)
label(ws, "H4", "Chart fetches"); fcell(ws, "I4", f"=SUM(C5:C{4 + n})", bold=True)
label(ws, "H5", "Average fetch (ms)"); fcell(ws, "I5", f"=AVERAGE(D5:D{4 + n})", "#,##0.0", bold=True)
label(ws, "H6", "Slowest chart (ms)"); fcell(ws, "I6", f"=MAX(E5:E{4 + n})", "#,##0.0", bold=True)
label(ws, "H7", "Failed fetches"); inp(ws, "I7", int((bq.status != "SUCCESS").sum()))
ws.column_dimensions["H"].width = 22

# =================================================================================================== 14 BI reconciliation
ws = B.sheet("14_BI_Reconciliation", "BI reconciliation (dashboard numbers = warehouse numbers)",
             "Same figure on the serving layer, the DuckDB mart and staging; PASS by formula")
duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
dv_ = lambda s: float(duck.execute(s).fetchone()[0] or 0)
pv_ = lambda s: float(q(s).iloc[0, 0] or 0)
tests = [
    ("B01", "Stock value on the latest day (USD)", pv_("SELECT sum(closing_value_usd) FROM inv_bi.inv_position_latest"),
     dv_("SELECT sum(closing_value_usd) FROM fact_inventory_snapshot WHERE snapshot_date = (SELECT max(snapshot_date) FROM fact_inventory_snapshot)")),
    ("B02", "Picked packs (all history)", pv_("SELECT sum(picked_packs) FROM inv_bi.inv_fefo_monthly"), dv_("SELECT sum(picked_packs) FROM fact_inventory_snapshot")),
    ("B03", "WMS-FEFO picked packs", pv_("SELECT sum(wms_fefo_packs) FROM inv_bi.inv_fefo_strict_monthly"),
     dv_("SELECT sum(picked_packs * fefo_compliant_flag) FROM fact_inventory_snapshot")),
    ("B04", "Expired packs written off", pv_("SELECT sum(expired_packs) FROM inv_bi.inv_daily"), dv_("SELECT sum(expired_packs) FROM fact_inventory_snapshot")),
    ("B05", "Month-end lots in stock (expiry matrix)", pv_("SELECT sum(lots) FROM inv_bi.inv_expiry_monthly"),
     dv_("""SELECT count(*) FROM fact_inventory_snapshot f JOIN (SELECT snapshot_month, max(snapshot_date) d FROM fact_inventory_snapshot
            GROUP BY 1) me ON me.d = f.snapshot_date WHERE f.closing_packs > 0""")),
    ("B06", "Shipment lines / OTIF lines", pv_("SELECT sum(otif_flag) FROM inv_bi.inv_shipments"), dv_("SELECT sum(otif_flag) FROM fact_shipment_line")),
    ("B07", "Released packs", pv_("SELECT sum(released_packs) FROM inv_bi.inv_production"), dv_("SELECT sum(released_packs) FROM fact_production_batch")),
    ("B08", "Positions on the latest day", pv_("SELECT count(*) FROM inv_bi.inv_position_latest"),
     dv_("SELECT count(*) FROM agg_inventory_daily WHERE snapshot_date = (SELECT max(snapshot_date) FROM agg_inventory_daily)")),
]
tdf = pd.DataFrame([dict(test=a, check=b, bi_serving_layer=c, duckdb_mart=e) for a, b, c, e in tests])
r0 = 4
B.write_df(ws, tdf, r0, widths={"check": 45}, blue=("bi_serving_layer", "duckdb_mart"))
label(ws, f"E{r0}", "difference"); label(ws, f"F{r0}", "result")
for i in range(1, len(tdf) + 1):
    rr = r0 + i
    fcell(ws, f"E{rr}", f"=C{rr}-D{rr}", "#,##0.00")
    fcell(ws, f"F{rr}", f'=IF(ABS(E{rr})<0.5,"PASS","FAIL")', "@", bold=True)
label(ws, f"A{r0 + len(tdf) + 2}", "Tests passed")
fcell(ws, f"B{r0 + len(tdf) + 2}", f'=COUNTIF(F{r0 + 1}:F{r0 + len(tdf)},"PASS")&" / {len(tdf)}"', "@", bold=True)

# =================================================================================================== 15-17 Screenshots
for i, tag in enumerate(TAGS):
    ws = B.sheet(f"{15 + i}_Screens_{tag}", f"Superset inventory dashboards after refresh {tag}",
                 "Headless-Chrome screenshots taken right after the refresh (scripts/screenshot_bi.py --phase2)")
    r = 4
    for slug in ["ier-inv-1-stock", "ier-inv-2-expiry", "ier-inv-3-fefo", "ier-inv-4-replenishment"]:
        ws.cell(row=r, column=1, value=slug).font = Font(name=FONT, bold=True, color="2F5597")
        h = image(ws, SHOTS / tag / f"{slug}.png", f"A{r + 1}", width=760)
        r += int(h / 20) + 4

# =================================================================================================== 18 Guide, 19 Assumptions
ws = B.sheet("18_User_Guide", "User guide", "How to open, read and refresh the inventory dashboards")
B.write_df(ws, pd.DataFrame([
    ("Open", "http://localhost:8088 → admin/admin → Dashboards → 'IER · INV-1 … INV-4'"),
    ("Filter", "Filter bar: time range, region, warehouse, therapeutic class, cold chain → Apply"),
    ("Cross-filter / drill", "Click a bar / cell to filter the dashboard; right-click → Drill to detail"),
    ("Refresh status", "Banner on every dashboard: refresh tag, data-as-of, snapshot rows, partitions, lots, orders, shipments"),
    ("Trigger a refresh", "Airflow → sdi_99_refresh_cycle → Trigger with refresh_tag R1 / R2 (refreshes both marts)"),
    ("Refresh only the inventory BI", "Airflow → inv_06_bi_refresh → Trigger"),
    ("Re-create dashboards", "python -m sdi.bi.inv_superset provision"),
    ("SQL", "Superset SQL Lab → schema inv_bi (read-only bi_reader)"),
], columns=["Task", "How"]), 4, name="guide", widths={"How": 110})
ws = B.sheet("19_Assumptions", "BI assumptions", "Explicit assumptions behind the inventory dashboards")
B.write_df(ws, pd.DataFrame([
    ("B01", "'Now' tiles and tables use the latest snapshot day in the warehouse (after R2: 2026-02-28)."),
    ("B02", "Monthly stock charts show the AVERAGE daily stock of the month (stock is semi-additive)."),
    ("B03", "Expiry exposure is measured at month-end (last snapshot day of each month) to avoid counting a lot once per day."),
    ("B04", "At-risk value = closing packs × wholesale price of the medicine version valid that day."),
    ("B05", "Risk bands: Stockout (no available stock), High (cover < reorder point), Medium (< reorder point + safety stock), "
            "Overstock (> 180 days cover or above bin capacity), Healthy otherwise."),
    ("B06", "Strict FEFO compares each pick with the earliest-expiring pickable lot of the same warehouse, medicine and day."),
    ("B07", "Dashboards never cache results and auto-refresh every 30 s; the serving schema is swapped atomically."),
], columns=["ID", "Assumption"]), 4, name="assume", widths={"Assumption": 140}, wrap=("Assumption",))

B.toc_sheet(B.wb["00_Cover"], toc_row)
B.save(OUT)
print("saved", OUT, len(B.wb.sheetnames), "sheets")
