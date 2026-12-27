"""Builds Project.Phase.3/Phase.3.BI.Excel.xlsx - the BI workbook of the Phase 3 cold-chain dashboards - from the live state
(tcp_bi serving schema, ops logs, Superset API, dashboards-as-code spec, screenshots).  python scripts/build_phase3_bi_excel.py"""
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
from sdi.bi.tcp_publish import TCP_BI_TABLES, TCP_STAR_TABLES, TCP_KPIS, TCP_SCHEMA
from sdi.bi import tcp_superset as TS
from sdi.bi.superset import Superset
from xlsx_kit import Book, section, note, label, fcell, inp, image, chart_style, FONT, YELLOW, BORDER

OUT = ROOT / "Project.Phase.3" / "Phase.3.BI.Excel.xlsx"
SHOTS, FIG = ROOT / "Project.Phase.3" / "screenshots", ROOT / "Project.Phase.3" / "figures"
pg = psycopg2.connect(PG_DSN)
q = lambda s: pd.read_sql(s, pg)
B = Book()
VIZ = {"big_number_total": "KPI card", "echarts_timeseries_line": "Line chart", "echarts_timeseries_bar": "Bar chart",
       "pie": "Donut chart", "heatmap_v2": "Heatmap", "table": "Table", "pivot_table_v2": "Pivot table"}
api = Superset()
charts_meta = {}
for dsh in TS.DASHBOARDS:
    did = api.find("dashboard", "slug", dsh["slug"])
    for c in api.call("GET", f"dashboard/{did}/charts")["result"]:
        charts_meta.setdefault(c["slice_name"], {"id": c["id"]})
kpi = q("SELECT * FROM tcp_bi.tcp_kpi_history")
kpiv = kpi.pivot_table(index=["kpi_order", "dashboard", "kpi_name", "unit"], columns="refresh_tag", values="kpi_value",
                       aggfunc="max").reset_index().sort_values("kpi_order")
TAGS = [t for t in ["BASE", "R1", "R2"] if t in kpiv.columns]
K = {r.kpi_name: getattr(r, TAGS[-1]) for r in kpiv.itertuples()}
rl = q("SELECT * FROM tcp_bi.tcp_refresh_history ORDER BY published_at")

# ============================================================================================= 00 Cover
ws = B.sheet("00_Cover", "Phase.3.BI.Excel — BI layer of the Traceability & Cold Chain Performance (TCP) mart",
             "Phase 3 · Data Analytics & Warehousing, Fall 2026 · Apache Superset dashboards on the tcp_bi serving schema")
r = section(ws, 4, "Group members")
gm = pd.read_csv(ROOT / "group_members.csv", dtype=str)
r = B.write_df(ws, gm.rename(columns={"name": "Name", "student_id": "ERP / Student ID"}), r, name="group")
r = section(ws, r, "BI layer at a glance")
for t in [f"3 Superset dashboards, {len(charts_meta)} charts, {len(TS.DATASETS)} datasets with saved metrics, native filters, "
          "cross-filtering, drill-to-detail, 30-second auto-refresh, no result caching.",
          "Serving schema tcp_bi: built aside and swapped atomically by tcp_06_bi_refresh; fact_sensor_reading is a Postgres table "
          "partitioned by month; read by the read-only role bi_reader.",
          f"Refreshed twice: {', '.join(rl.refresh_tag)} — data as of {', '.join(str(x)[:16] for x in rl.data_as_of)}.",
          "Every dashboard opens with the refresh banner; TCP-3 shows every KPI after BASE, R1 and R2 and the micro-batch runs."]:
    r = note(ws, r, "• " + t, cols=8)
r += 1
r = section(ws, r, f"Headline KPIs after the latest refresh ({TAGS[-1]})")
r = B.write_df(ws, kpiv[["dashboard", "kpi_name", "unit", TAGS[-1]]].rename(columns={TAGS[-1]: "value"}), r, name="headline",
               fmts={"value": "#,##0.00"})
r = section(ws, r, "Contents")
toc_row = r
ws.column_dimensions["A"].width = 30

# ============================================================================================= 01 Problem -> BI
ws = B.sheet("01_Problem_to_BI", "From the cold-chain problem to the dashboards", "Every visual answers a business question")
r = note(ws, 4, "PROBLEM: medicines must stay inside their allowed temperature range from release to dispensing, and every "
                "excursion must be detected, traced to the exposed batches and acted on. Carriers must be judged on reliability, "
                "cost and handling quality. The TCP dashboards make all of this visible and refresh automatically.",
         cols=8, bold=True, color="1F3864", size=10)
r += 1
qm = pd.DataFrame([
    ("Where and when did zones / vehicles leave the allowed range?", "TCP-1", "Zone x month heatmap, live hourly cold-room line, alert feed",
     f"{int(K['Temperature excursions (all history)'])} temperature excursions, {int(K['Critical storage excursions (all history)'])} critical; spread over all six warehouses"),
    ("How much thermal stress accumulated?", "TCP-1", "Minutes out of range, cold-room MKT trend",
     f"cold-room MKT {K['Cold-room MKT, latest month (C)']:.2f} C in the latest month (inside 2-8 C on average, but excursions are frequent)"),
    ("Which carriers are reliable, cheap and gentle?", "TCP-2", "OTIF by carrier, cost per pack by mode, shock-rate heatmap, scorecard",
     f"OTIF {K['OTIF % (all shipment lines)']:.1f}% (lowest carrier {K['Lowest carrier OTIF %']:.1f}%); {K['Shipments with shock events %']:.0f}% of shipments had shock events"),
    ("Which batches must be quarantined or investigated?", "TCP-3", "Integrity donut, release decision by category, quarantine list, genealogy",
     f"{int(K['Batches to quarantine'])} to quarantine, {int(K['Batches to investigate'])} to investigate of {int(K['Batches traced'])} batches"),
    ("Did the stream and the dashboards refresh?", "TCP-3 / all", "Refresh banner, KPI-by-refresh pivot, micro-batch runs",
     f"{int(K['Readings streamed by micro-batch']):,} readings streamed by micro-batch after {TAGS[-1]}"),
], columns=["Business question", "Dashboard", "Visuals", "What the data says"])
r = B.write_df(ws, qm, r, name="qmap", widths={"Business question": 45, "Visuals": 55, "What the data says": 75}, wrap=tuple(qm.columns))
r = section(ws, r, "Story of each dashboard")
for dsh in TS.DASHBOARDS:
    r = note(ws, r, dsh["title"], cols=8, bold=True, color="2F5597")
    r = note(ws, r, dsh["story"].replace("### ", "").replace("**", "").replace("*", ""), cols=8, height=150)

# ============================================================================================= 02 Architecture
ws = B.sheet("02_BI_Architecture", "BI architecture and refresh flow", "tcp_06_bi_refresh and the serving layer")
fl = pd.DataFrame([
    (1, "publish_tcp_bi_mart", f"Copies {len(TCP_STAR_TABLES)} star tables + {len(TCP_BI_TABLES)} BI tables + the readings fact "
     "(range-partitioned by month) into tcp_bi_new, indexes, swaps schemas in one transaction, logs ops.tcp_bi_refresh_log"),
    (2, "snapshot_tcp_kpis", f"{len(TCP_KPIS)} headline KPIs → ops.tcp_kpi_snapshot"),
    (3, "wait_for_superset", "Waits for Superset /health"),
    (4, "sync_superset", "Dashboards as code (sdi/bi/tcp_superset.py)"),
    (5, "warm_tcp_dashboards", "Fetches every chart through Superset, timed → ops.query_log (caller tcp_dashboard); fails on any chart error"),
], columns=["step", "task", "what it does"])
r = B.write_df(ws, fl, 4, name="flow", widths={"what it does": 120}, wrap=("what it does",))
r = note(ws, r, "• Triggered by tcp_03_telemetry_microbatch once a queued refresh is fully streamed, by sdi_99_refresh_cycle, and @hourly.", cols=8)
image(ws, FIG / "p3_architecture.png", f"A{r + 2}", width=1100)

# ============================================================================================= 03 Catalog
ws = B.sheet("03_Dashboard_Catalog", "Dashboard catalogue — every visual", "From the dashboards-as-code spec + live chart ids")
rows = []
for dsh in TS.DASHBOARDS:
    for ri, row in enumerate(dsh["rows"]):
        for item, w, h in row:
            if item == "MARKDOWN":
                rows.append(dict(dashboard=dsh["title"].split(" · ")[2], row=ri + 1, visual="Story panel", type="Markdown",
                                 dataset="", metrics="", dimensions="", filters="", width_of_12=w, chart_id=None))
                continue
            fd = item["fd"]
            mets = fd.get("metrics") or [fd.get("metric")]
            dims = ([fd["x_axis"]] if fd.get("x_axis") else []) + (fd.get("groupby") if isinstance(fd.get("groupby"), list)
                                                                   else ([fd["groupby"]] if fd.get("groupby") else [])) \
                + fd.get("all_columns", []) + fd.get("groupbyRows", []) + fd.get("groupbyColumns", [])
            flt = "; ".join(f"{f['subject']} {f['operator']} {f['comparator']}" for f in fd.get("adhoc_filters", []))
            rows.append(dict(dashboard=dsh["title"].split(" · ")[2], row=ri + 1, visual=item["name"], type=VIZ.get(item["viz"], item["viz"]),
                             dataset=f"tcp_bi.{item['ds']}", metrics=", ".join(m for m in mets if m),
                             dimensions=", ".join(dict.fromkeys(dims)), filters=flt, width_of_12=w,
                             chart_id=charts_meta.get(item["name"], {}).get("id")))
cat = pd.DataFrame(rows)
r = B.write_df(ws, cat, 4, name="catalog", widths={"visual": 60, "metrics": 40, "dimensions": 40, "filters": 30, "dashboard": 50})
r = section(ws, r, "Visual types (counted by formula)")
types = sorted(cat.type.unique())
label(ws, f"A{r}", "Visual type"); label(ws, f"B{r}", "Count")
for i, t in enumerate(types, start=1):
    ws.cell(row=r + i, column=1, value=t).font = Font(name=FONT, size=9)
    fcell(ws, f"B{r + i}", f"=COUNTIF($D$5:$D${4 + len(cat)},A{r + i})")
label(ws, f"A{r + len(types) + 1}", "Total"); fcell(ws, f"B{r + len(types) + 1}", f"=SUM(B{r + 1}:B{r + len(types)})", bold=True)
ws.freeze_panes = "D5"

# ============================================================================================= 04 KPI dictionary
ws = B.sheet("04_KPI_Dictionary", "KPI & metric dictionary", "Saved metrics of the semantic layer + KPIs snapshotted after each refresh")
md = pd.DataFrame([dict(dataset=f"tcp_bi.{t}", metric=m["metric_name"], label=m["verbose_name"], sql_expression=m["expression"],
                        format=m.get("d3format", "")) for t, spec in TS.DATASETS.items() for m in spec["metrics"]])
r = B.write_df(ws, md, 4, name="metrics", widths={"sql_expression": 95})
r = section(ws, r, "KPIs snapshotted after every refresh (ops.tcp_kpi_snapshot)")
B.write_df(ws, pd.DataFrame([dict(order=o, dashboard=dd, kpi=n, unit=u, sql=" ".join(s.format(s=TCP_SCHEMA).split()))
                             for dd, o, n, u, s in TCP_KPIS]), r, name="kpidefs", widths={"sql": 120}, wrap=("sql",))

# ============================================================================================= 05 Semantic layer
ws = B.sheet("05_Semantic_Layer", "Semantic layer — datasets and serving tables", "Grain, rows, SQL")
dsr = pd.DataFrame([dict(dataset=t, rows=int(q(f"SELECT count(*) n FROM tcp_bi.{t}").n[0]), time_column=s["dttm"] or "(none)",
                         saved_metrics=len(s["metrics"]), description=s["desc"]) for t, s in TS.DATASETS.items()])
r = B.write_df(ws, dsr, 4, name="datasets", widths={"description": 80})
r = section(ws, r, "BI table SQL (DuckDB gold → tcp_bi)")
B.write_df(ws, pd.DataFrame([dict(table=t, sql=" ".join(s.split())) for t, s in TCP_BI_TABLES.items()]), r,
           widths={"sql": 140}, wrap=("sql",))

# ============================================================================================= 06 Filters
ws = B.sheet("06_Filters", "Native filters and interactivity", "Filter bar per dashboard, scoped by dataset column")
fr = []
for dsh in TS.DASHBOARDS:
    did = api.find("dashboard", "slug", dsh["slug"])
    meta = json.loads(api.call("GET", f"dashboard/{did}")["result"]["json_metadata"])
    for f in meta.get("native_filter_configuration", []):
        col = (f.get("targets") or [{}])[0].get("column", {}).get("name", "time range")
        fr.append(dict(dashboard=dsh["title"].split(" · ")[2], filter=f["name"], type=f["filterType"], column=col,
                       charts_in_scope=len(f.get("chartsInScope", [])), charts_excluded=len(f["scope"]["excluded"])))
r = B.write_df(ws, pd.DataFrame(fr), 4, name="filters")
for t in ["Cross-filtering: click a bar / cell / slice to filter the dashboard.", "Drill to detail: right-click a data point.",
          "Dashboards auto-refresh every 30 seconds and never cache results."]:
    r = note(ws, r, "• " + t, cols=8)

# ============================================================================================= 07 Refresh evidence
ws = B.sheet("07_Refresh_Evidence", "Refresh evidence — dashboards changed after each refresh",
             "KPI values after BASE / R1 / R2 (inputs, blue) and the change (formulas)")
r0 = 4
for j, h in enumerate(["order", "dashboard", "kpi", "unit"] + TAGS + ["Δ R1−BASE", "Δ R2−R1", "Δ R2−BASE", "changed?"], start=1):
    label(ws, f"{get_column_letter(j)}{r0}", h)
for i, row in enumerate(kpiv.itertuples(index=False), start=1):
    rr = r0 + i
    vals = [row.kpi_order, row.dashboard, row.kpi_name, row.unit] + [getattr(row, t) for t in TAGS]
    for j, v in enumerate(vals, start=1):
        c = ws.cell(row=rr, column=j, value=None if (isinstance(v, float) and pd.isna(v)) else (float(v) if isinstance(v, float) else v))
        c.font = Font(name=FONT, size=9, color="0000FF" if j > 4 else "000000"); c.border = BORDER
        if j > 4:
            c.number_format = "#,##0.00"
    if len(TAGS) == 3:
        fcell(ws, f"H{rr}", f"=F{rr}-E{rr}", "#,##0.00;[Red]-#,##0.00")
        fcell(ws, f"I{rr}", f"=G{rr}-F{rr}", "#,##0.00;[Red]-#,##0.00")
        fcell(ws, f"J{rr}", f"=G{rr}-E{rr}", "#,##0.00;[Red]-#,##0.00")
        fcell(ws, f"K{rr}", f'=IF(J{rr}<>0,"yes","no")', "@")
nk = len(kpiv)
ws.column_dimensions["B"].width = 20; ws.column_dimensions["C"].width = 48
for L in "EFGHIJ":
    ws.column_dimensions[L].width = 15
r = r0 + nk + 2
label(ws, f"B{r}", "KPIs that changed BASE→R2"); fcell(ws, f"C{r}", f'=COUNTIF(K{r0 + 1}:K{r0 + nk},"yes")', bold=True)
r += 2
r = section(ws, r, "Refresh log (tcp_bi.tcp_refresh_history)")
r = B.write_df(ws, rl[["refresh_tag", "published_at", "data_as_of", "sensor_readings", "reading_partitions", "devices", "excursions",
                       "batches", "rows_published", "publishes"]], r, name="rlog")
if len(TAGS) == 3:
    rowi = r0 + 1 + list(kpiv.kpi_name).index("Sensor readings in mart")
    ch = BarChart(); ch.type = "col"; ch.title = "Sensor readings after each refresh"; ch.style = 10
    ch.add_data(Reference(ws, min_col=5, max_col=7, min_row=rowi, max_row=rowi), from_rows=True, titles_from_data=False)
    ch.set_categories(Reference(ws, min_col=5, max_col=7, min_row=r0, max_row=r0)); ch.legend = None
    ch.height, ch.width = 7, 13; chart_style(ch)
    ws.add_chart(ch, f"B{r + 1}")
r += 16
r = section(ws, r, "Micro-batch runs that streamed the R1 / R2 sensor logs (tcp_bi.tcp_microbatch_runs)")
B.write_df(ws, q("SELECT * FROM tcp_bi.tcp_microbatch_runs ORDER BY finished_at"), r, name="mbr")

# ============================================================================================= 08 Data by refresh
ws = B.sheet("08_Data_By_Refresh", "What each dashboard showed after each refresh", "Re-computed from tcp_bi by refresh tag")
cum = {"BASE": "('BASE')", "R1": "('BASE','R1')", "R2": "('BASE','R1','R2')"}
r = 4
for title, f in [
    ("TCP-1 · minutes out of range in the last 3 months visible, by warehouse", lambda t: f"""
        SELECT '{t}' AS after_refresh, warehouse_name, round(sum(minutes_out_of_range)) AS minutes_out_of_range
        FROM tcp_bi.tcp_zone_daily WHERE refresh_tag IN {cum[t]}
        AND month_date > (SELECT max(month_date) - interval '3 months' FROM tcp_bi.tcp_zone_daily WHERE refresh_tag IN {cum[t]})
        GROUP BY 2 ORDER BY 2"""),
    ("TCP-2 · OTIF % and cost per pack by carrier (cumulative)", lambda t: f"""
        SELECT '{t}' AS after_refresh, carrier_name, round((100.0*avg(otif_flag))::numeric, 2) AS otif_pct,
        round((sum(freight_cost_usd)/nullif(sum(shipped_packs),0))::numeric, 4) AS cost_per_pack
        FROM tcp_bi.tcp_carrier_shipments WHERE refresh_tag IN {cum[t]} GROUP BY 2 ORDER BY 2"""),
    ("TCP-3 · batches by release decision (cumulative)", lambda t: f"""
        SELECT '{t}' AS after_refresh, release_decision, count(*) AS batches FROM tcp_bi.tcp_batch_integrity
        WHERE refresh_tag IN {cum[t]} GROUP BY 2 ORDER BY 2"""),
]:
    r = section(ws, r, title)
    r = B.write_df(ws, pd.concat([q(f(t)) for t in TAGS]), r)

# ============================================================================================= 09 Live chart data
ws = B.sheet("09_Chart_Data_Live", "Data behind every chart (fetched through Superset)", "First 30 rows per chart")
r = 4
seen = set()
for dsh in TS.DASHBOARDS:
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
        r = section(ws, r, f"{dsh['title'].split(' · ')[2]} · {c['slice_name']} (chart {c['id']}, {res.get('rowcount')} rows)")
        if len(df):
            df.columns = [str(x)[:50] for x in df.columns]
            r = B.write_df(ws, df, r, max_w=26)
        else:
            r += 1

# ============================================================================================= 10 Mini dashboard
zd = q("""SELECT to_char(month_date,'YYYY-MM') AS month, warehouse_name, zone_type, sum(valid_readings) AS valid_readings,
          sum(temp_breach_readings) AS breach_readings, round(sum(minutes_out_of_range)::numeric,1)::float AS minutes_out,
          sum(arrhenius_sum) AS arrhenius_sum FROM tcp_bi.tcp_zone_daily GROUP BY 1,2,3 ORDER BY 1,2,3""")
cs = q("""SELECT to_char(month_date,'YYYY-MM') AS month, carrier_name, transport_mode, count(*) AS lines, sum(otif_flag) AS otif_lines,
          round(sum(freight_cost_usd)::numeric,2)::float AS freight_usd, sum(shipped_packs) AS shipped_packs,
          sum(shock_shipment) AS shock_lines FROM tcp_bi.tcp_carrier_shipments GROUP BY 1,2,3 ORDER BY 1,2,3""")
d1 = B.wb.create_sheet("20_Data_Zones"); d1["A1"] = "Data for 10_Mini_Dashboard: month × warehouse × zone type (tcp_bi.tcp_zone_daily)"
B.write_df(d1, zd, 3, name="dz")
d2 = B.wb.create_sheet("21_Data_Carriers"); d2["A1"] = "Data for 10_Mini_Dashboard: month × carrier × mode (tcp_bi.tcp_carrier_shipments)"
B.write_df(d2, cs, 3, name="dc")
lw = B.wb.create_sheet("22_Lists")
lists = [("Warehouse", ["(All)"] + sorted(zd.warehouse_name.unique())), ("Zone type", ["(All)"] + sorted(zd.zone_type.unique())),
         ("Carrier", ["(All)"] + sorted(cs.carrier_name.unique())), ("Mode", ["(All)"] + sorted(cs.transport_mode.unique()))]
for j, (h, vals) in enumerate(lists, start=1):
    lw.cell(row=1, column=j, value=h).font = Font(name=FONT, bold=True)
    for i, v in enumerate(vals, start=2):
        lw.cell(row=i, column=j, value=v)
ZN, CN = len(zd) + 3, len(cs) + 3
ws = B.sheet("10_Mini_Dashboard", "Interactive mini-dashboard (choose in the yellow cells)", "Excel twin of TCP-1 and TCP-2")
ws.column_dimensions["A"].width = 30; ws.column_dimensions["D"].width = 30
for L in "BCEFGH":
    ws.column_dimensions[L].width = 15
for ref, lab_ref, lab, colL, nvals in (("B4", "A4", "Warehouse", "A", len(lists[0][1])), ("B5", "A5", "Zone type", "B", len(lists[1][1])),
                                       ("E4", "D4", "Carrier", "C", len(lists[2][1])), ("E5", "D5", "Transport mode", "D", len(lists[3][1]))):
    label(ws, lab_ref, lab)
    ws[ref] = "(All)"; ws[ref].fill = PatternFill("solid", fgColor=YELLOW); ws[ref].font = Font(name=FONT, size=10, bold=True)
    ws[ref].border = BORDER
    dv = DataValidation(type="list", formula1=f"='22_Lists'!${colL}$2:${colL}${nvals + 1}", allow_blank=False)
    ws.add_data_validation(dv); dv.add(ws[ref])
for ref, src in (("G4", "B4"), ("G5", "B5"), ("H4", "E4"), ("H5", "E5")):
    ws[ref] = f'=IF({src}="(All)","*",{src})'; ws[ref].font = Font(name=FONT, size=8, color="808080")
Z = lambda col: f"'20_Data_Zones'!${col}$4:${col}${ZN}"
Cc = lambda col: f"'21_Data_Carriers'!${col}$4:${col}${CN}"
zc = f"{Z('B')},$G$4,{Z('C')},$G$5"
cc = f"{Cc('B')},$H$4,{Cc('C')},$H$5"
r = section(ws, 7, "TCP-1 · storage exposure for the selection")
kp = [("Valid readings", f"=SUMIFS({Z('D')},{zc})", "#,##0"), ("Breach readings", f"=SUMIFS({Z('E')},{zc})", "#,##0"),
      ("Breach rate", "=IF(B8=0,0,B9/B8)", "0.00%"), ("Minutes out of range", f"=SUMIFS({Z('F')},{zc})", "#,##0"),
      ("MKT (C)", f"=IF(B8=0,0,10000/-LN(SUMIFS({Z('G')},{zc})/B8)-273.15)", "0.00")]
for i, (k_, f, fmt) in enumerate(kp):
    label(ws, f"A{r + i}", k_); fcell(ws, f"B{r + i}", f, fmt, bold=True)
section(ws, 7, "TCP-2 · carrier performance for the selection", col=4)
kp2 = [("Shipment lines", f"=SUMIFS({Cc('D')},{cc})", "#,##0"), ("OTIF", f"=IF(E8=0,0,SUMIFS({Cc('E')},{cc})/E8)", "0.0%"),
       ("Freight cost per pack", f"=IF(SUMIFS({Cc('G')},{cc})=0,0,SUMIFS({Cc('F')},{cc})/SUMIFS({Cc('G')},{cc}))", "$0.000"),
       ("Lines with shock events", f"=IF(E8=0,0,SUMIFS({Cc('H')},{cc})/E8)", "0.0%")]
for i, (k_, f, fmt) in enumerate(kp2):
    label(ws, f"D{8 + i}", k_); fcell(ws, f"E{8 + i}", f, fmt, bold=True)
months = sorted(set(zd.month) | set(cs.month))
r = 15
r = section(ws, r, "Monthly series for the selection (drives the charts)")
for j, h in enumerate(["Month", "Minutes out of range", "Breach rate", "OTIF", "Freight cost / pack"], start=1):
    label(ws, f"{get_column_letter(j)}{r}", h)
for i, mo in enumerate(months, start=1):
    rr = r + i
    ws.cell(row=rr, column=1, value=mo).font = Font(name=FONT, size=9)
    fcell(ws, f"B{rr}", f"=SUMIFS({Z('F')},{zc},{Z('A')},$A{rr})")
    fcell(ws, f"C{rr}", f"=IF(SUMIFS({Z('D')},{zc},{Z('A')},$A{rr})=0,0,SUMIFS({Z('E')},{zc},{Z('A')},$A{rr})/SUMIFS({Z('D')},{zc},{Z('A')},$A{rr}))", "0.00%")
    fcell(ws, f"D{rr}", f"=IF(SUMIFS({Cc('D')},{cc},{Cc('A')},$A{rr})=0,0,SUMIFS({Cc('E')},{cc},{Cc('A')},$A{rr})/SUMIFS({Cc('D')},{cc},{Cc('A')},$A{rr}))", "0.0%")
    fcell(ws, f"E{rr}", f"=IF(SUMIFS({Cc('G')},{cc},{Cc('A')},$A{rr})=0,0,SUMIFS({Cc('F')},{cc},{Cc('A')},$A{rr})/SUMIFS({Cc('G')},{cc},{Cc('A')},$A{rr}))", "$0.000")
last = r + len(months)
bc = BarChart(); bc.type = "col"; bc.title = "Minutes out of range per month (selection)"; bc.style = 10; bc.height, bc.width = 8, 18
bc.add_data(Reference(ws, min_col=2, min_row=r, max_row=last), titles_from_data=True)
bc.set_categories(Reference(ws, min_col=1, min_row=r + 1, max_row=last)); bc.legend = None; chart_style(bc)
ws.add_chart(bc, "G7")
lc = LineChart(); lc.title = "OTIF per month (selection)"; lc.style = 12; lc.height, lc.width = 8, 18
lc.add_data(Reference(ws, min_col=4, min_row=r, max_row=last), titles_from_data=True)
lc.set_categories(Reference(ws, min_col=1, min_row=r + 1, max_row=last)); lc.legend = None; chart_style(lc)
ws.add_chart(lc, "G25")

# ============================================================================================= 11 Insights
ws = B.sheet("11_Insights", "Insights & recommendations", "Each insight cites its KPI and visual")
car = q("""SELECT carrier_name, 100.0*avg(otif_flag) otif, sum(freight_cost_usd)/sum(shipped_packs) cpp, 100.0*avg(shock_shipment) shock
           FROM tcp_bi.tcp_carrier_shipments GROUP BY 1 ORDER BY 2""")
_d = duckdb.connect(str(DUCKDB_PATH), read_only=True)
mis_dev, mis_extra = _d.execute("""SELECT count(DISTINCT device_key) FILTER (WHERE limit_mismatch_flag),
    count(*) FILTER (WHERE temp_breach_flag AND NOT src_temp_breach_flag) FROM fact_sensor_reading""").fetchone()
_d.close()
ins = pd.DataFrame([
    ("TCP-1", "Excursions are systemic, not one bad site", f"{int(K['Temperature excursions (all history)'])} temperature excursions spread across all six warehouses; "
     f"{int(K['Critical storage excursions (all history)'])} critical", "Zone × month heatmap, excursion minutes by warehouse",
     "Review cold-room controls and alarm thresholds network-wide, starting with the zones with most minutes out of range"),
    ("TCP-1", "Average MKT hides short excursions", f"cold-room MKT {K['Cold-room MKT, latest month (C)']:.2f} C is inside 2-8 C, yet breaches occur every month",
     "MKT trend vs excursions per month", "Alert on excursions (as built), not only on averages"),
    ("TCP-2", f"{car.carrier_name.iloc[0]} has the lowest OTIF", f"OTIF {car.otif.iloc[0]:.1f}% vs best {car.otif.iloc[-1]:.1f}%",
     "OTIF by carrier, scorecard", "Move time-critical lanes away from the weakest carrier or tighten its SLA"),
    ("TCP-2", "Air costs about 3× more per pack", "cost per pack by mode (scorecard / bar chart)", "Freight cost per pack by carrier and mode",
     "Use air only where shelf life or cold-chain risk requires it"),
    ("TCP-2", "Road shipments carry the handling risk", f"{K['Shipments with shock events %']:.0f}% of shipments had shock events, mostly on road",
     "Shock-rate heatmap", "Shock-proof packaging / handling training for road carriers"),
    ("TCP-3", "Many batches need QA attention", f"{int(K['Batches to quarantine'])} quarantine + {int(K['Batches to investigate'])} investigate "
     f"of {int(K['Batches traced'])}", "Integrity donut, quarantine list", "Hold the remaining stock of Quarantine batches; QA reviews the list"),
    ("TCP-3", "Mis-configured loggers hide real breaches", f"{mis_dev} loggers carry limits that differ from the medicine's allowed range; "
     f"dynamic validation flags {mis_extra} breaches the logger itself did not (e.g. a 2-8 C medicine logged against 15-25 C)",
     "Range validation (DE dashboard TCP · 6), batch integrity table", "Configure each logger from the medicine master at dispatch; "
     "keep validating against medicine limits, not logger limits"),
], columns=["Dashboard", "Insight", "Evidence", "Visual", "Recommended action"])
B.write_df(ws, ins, 4, name="insights", widths={"Insight": 40, "Evidence": 60, "Visual": 36, "Recommended action": 60}, wrap=tuple(ins.columns))

# ============================================================================================= 12 BI performance
ws = B.sheet("12_BI_Performance", "BI query performance (every Superset chart fetch)", "ops.query_log, caller tcp_dashboard")
bq = q("SELECT widget_name, business_question AS dashboard, exec_ms, rows_returned, status FROM ops.query_log WHERE caller='tcp_dashboard'")
perf = bq.groupby(["dashboard", "widget_name"]).agg(fetches=("exec_ms", "size"), avg_ms=("exec_ms", "mean"),
                                                    max_ms=("exec_ms", "max"), rows=("rows_returned", "max")).reset_index()
perf[["avg_ms", "max_ms"]] = perf[["avg_ms", "max_ms"]].astype(float).round(1)
perf = perf.sort_values("avg_ms", ascending=False)
B.write_df(ws, perf, 4, name="perf", widths={"dashboard": 50, "widget_name": 60}, blue=("fetches", "avg_ms", "max_ms", "rows"))
n = len(perf)
label(ws, "H4", "Chart fetches"); fcell(ws, "I4", f"=SUM(C5:C{4 + n})", bold=True)
label(ws, "H5", "Average fetch (ms)"); fcell(ws, "I5", f"=AVERAGE(D5:D{4 + n})", "#,##0.0", bold=True)
label(ws, "H6", "Failed fetches"); inp(ws, "I6", int((bq.status != "SUCCESS").sum()))

# ============================================================================================= 13 BI reconciliation
ws = B.sheet("13_BI_Reconciliation", "BI reconciliation (dashboard numbers = warehouse numbers)", "PASS by formula")
duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
dv_ = lambda s: float(duck.execute(s).fetchone()[0] or 0)
pv_ = lambda s: float(q(s).iloc[0, 0] or 0)
tests = [
    ("B01", "Zone minutes out of range", pv_("SELECT sum(minutes_out_of_range) FROM tcp_bi.tcp_zone_daily"),
     dv_("SELECT sum(minutes_out_of_range) FROM fact_thermal_exposure_hourly WHERE asset_type='WarehouseZone'")),
    ("B02", "Excursions", pv_("SELECT count(*) FROM tcp_bi.tcp_excursions"), dv_("SELECT count(*) FROM fact_excursion")),
    ("B03", "OTIF lines", pv_("SELECT sum(otif_flag) FROM tcp_bi.tcp_carrier_shipments"), dv_("SELECT sum(otif_flag) FROM fact_shipment_line")),
    ("B04", "Freight cost USD", pv_("SELECT sum(freight_cost_usd) FROM tcp_bi.tcp_carrier_shipments"), dv_("SELECT sum(freight_cost_usd) FROM fact_shipment_line")),
    ("B05", "Batches to quarantine", pv_("SELECT count(*) FROM tcp_bi.tcp_batch_integrity WHERE release_decision='Quarantine'"),
     dv_("SELECT count(*) FROM fact_batch_integrity WHERE release_decision='Quarantine'")),
    ("B06", "Transit shock events", pv_("SELECT sum(shock_events) FROM tcp_bi.tcp_transit_daily"),
     dv_("SELECT sum(shock_events) FROM fact_thermal_exposure_hourly WHERE asset_type='Shipment'")),
    ("B07", "Sensor readings", pv_("SELECT count(*) FROM tcp_bi.fact_sensor_reading"), dv_("SELECT count(*) FROM fact_sensor_reading")),
]
tdf = pd.DataFrame([dict(test=a, check=b, bi_serving_layer=c, duckdb_mart=e) for a, b, c, e in tests])
r0 = 4
B.write_df(ws, tdf, r0, widths={"check": 40}, blue=("bi_serving_layer", "duckdb_mart"))
label(ws, f"E{r0}", "difference"); label(ws, f"F{r0}", "result")
for i in range(1, len(tdf) + 1):
    rr = r0 + i
    fcell(ws, f"E{rr}", f"=C{rr}-D{rr}", "#,##0.00"); fcell(ws, f"F{rr}", f'=IF(ABS(E{rr})<0.5,"PASS","FAIL")', "@", bold=True)
label(ws, f"A{r0 + len(tdf) + 2}", "Tests passed")
fcell(ws, f"B{r0 + len(tdf) + 2}", f'=COUNTIF(F{r0 + 1}:F{r0 + len(tdf)},"PASS")&" / {len(tdf)}"', "@", bold=True)

# ============================================================================================= 14-16 Screenshots, guide, assumptions
for i, tag in enumerate(TAGS):
    ws = B.sheet(f"{14 + i}_Screens_{tag}", f"Superset cold-chain dashboards after refresh {tag}", "Headless-Chrome screenshots")
    r = 4
    for slug in ["tcp-1-excursions", "tcp-2-carriers", "tcp-3-traceability"]:
        ws.cell(row=r, column=1, value=slug).font = Font(name=FONT, bold=True, color="2F5597")
        h = image(ws, SHOTS / tag / f"{slug}.png", f"A{r + 1}", width=760)
        r += int(h / 20) + 4
ws = B.sheet("17_User_Guide", "User guide", "How to open, read and refresh the cold-chain dashboards")
B.write_df(ws, pd.DataFrame([
    ("Open", "http://localhost:8088 → admin/admin → Dashboards → 'TCP · 1 … 3'"),
    ("Filter", "Filter bar: time range, warehouse, zone type / carrier, mode / therapeutic class, cold chain, decision"),
    ("Live stream", "tcp_03_telemetry_microbatch runs every 2 minutes; new readings appear after the next run + 30 s auto-refresh"),
    ("Trigger a refresh", "Airflow → sdi_99_refresh_cycle → Trigger with refresh_tag R1 / R2 (all three marts)"),
    ("Re-create dashboards", "python -m sdi.bi.tcp_superset provision"),
], columns=["Task", "How"]), 4, name="guide", widths={"How": 110})
ws = B.sheet("18_Assumptions", "BI assumptions", "Explicit assumptions behind the cold-chain dashboards")
B.write_df(ws, pd.DataFrame([
    ("B01", "Storage heatmaps use zone loggers; transit views use the per-shipment loggers."),
    ("B02", "MKT shown on dashboards is computed from the additive Arrhenius sums of the hourly table (exact roll-up)."),
    ("B03", "'Open' alerts = Critical / Major excursions ending in the last 7 days of data."),
    ("B04", "Carrier efficiency = freight cost per pack and per mile; handling quality = share of shipment lines with shock > 2.5 G."),
    ("B05", "The exposed value of a batch counts each exposed lot once, at its highest exposed value."),
], columns=["ID", "Assumption"]), 4, name="assume", widths={"Assumption": 140}, wrap=("Assumption",))

B.toc_sheet(B.wb["00_Cover"], toc_row)
B.save(OUT)
print("saved", OUT, len(B.wb.sheetnames), "sheets")
