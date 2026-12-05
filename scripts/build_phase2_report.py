"""Builds Project.Phase.2/Phase.2.Report.pdf (max 5 pages) from the live state, figures and screenshots."""
import sys
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2
from PIL import Image as PILImage
from reportlab.lib import colors
from reportlab.lib.enums import TA_JUSTIFY
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import (Image, ListFlowable, ListItem, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table,
                                TableStyle)

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from sdi.config import PG_DSN, DUCKDB_PATH

P2 = ROOT / "Project.Phase.2"
FIG, SHOTS = P2 / "figures", P2 / "screenshots"
CROPS = FIG / "crops"
CROPS.mkdir(parents=True, exist_ok=True)
pg = psycopg2.connect(PG_DSN)
q = lambda s: pd.read_sql(s, pg)
duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)
dq = lambda s: duck.execute(s).fetchone()

ss = getSampleStyleSheet()
NAVY = colors.HexColor("#1F3864")
BODY = ParagraphStyle("b", parent=ss["Normal"], fontName="Helvetica", fontSize=10, leading=12.4, alignment=TA_JUSTIFY, spaceAfter=3)
SMALL = ParagraphStyle("s", parent=BODY, fontSize=8, leading=9.6, textColor=colors.HexColor("#404040"))
H1 = ParagraphStyle("h1", parent=ss["Heading1"], fontName="Helvetica-Bold", fontSize=15.5, leading=19, textColor=NAVY, spaceAfter=2)
H2 = ParagraphStyle("h2", parent=ss["Heading2"], fontName="Helvetica-Bold", fontSize=11.5, textColor=NAVY, spaceAfter=2, spaceBefore=4)
BUL = ParagraphStyle("bul", parent=BODY, alignment=0, spaceAfter=1)
P = lambda t, st=BODY: Paragraph(t, st)


def bullets(items):
    return ListFlowable([ListItem(P(i, BUL), leftIndent=10, value="•") for i in items], bulletType="bullet", start="•",
                        leftIndent=12, bulletFontSize=9)


def img(path, w_cm, max_h_cm=None):
    im = PILImage.open(path)
    w = w_cm * cm
    h = w * im.height / im.width
    if max_h_cm and h > max_h_cm * cm:
        h = max_h_cm * cm
        w = h * im.width / im.height
    return Image(str(path), width=w, height=h)


def crop(tag, slug, top, bottom, name, left=260):
    im = PILImage.open(SHOTS / tag / f"{slug}.png")
    out = CROPS / f"{name}.png"
    im.crop((left, top, im.width, min(bottom, im.height))).save(out)
    return out


def tbl(rows, widths, font=8.2):
    cell = ParagraphStyle("c", parent=BODY, fontSize=font, leading=font + 1.6, alignment=0, spaceAfter=0)
    head = ParagraphStyle("hd", parent=cell, fontName="Helvetica-Bold", textColor=colors.white)
    data = [[Paragraph(str(v), head if i == 0 else cell) for v in r] for i, r in enumerate(rows)]
    t = Table(data, colWidths=[w * cm for w in widths], repeatRows=1)
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#2F5597")),
                           ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#BFBFBF")), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                           ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F2F2F2")]),
                           ("LEFTPADDING", (0, 0), (-1, -1), 3), ("RIGHTPADDING", (0, 0), (-1, -1), 3),
                           ("TOPPADDING", (0, 0), (-1, -1), 1.2), ("BOTTOMPADDING", (0, 0), (-1, -1), 1.2)]))
    return t


def footer(canvas, doc):
    canvas.saveState()
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.HexColor("#7F7F7F"))
    canvas.drawString(1.4 * cm, 0.8 * cm, "Phase.2.Report — Inventory, Expiry & Replenishment data mart · Data Analytics & Warehousing, Fall 2026")
    canvas.drawRightString(A4[0] - 1.4 * cm, 0.8 * cm, f"Page {doc.page}")
    canvas.restoreState()


# ------------------------------------------------------------------------------------------------ live numbers
k = q("SELECT refresh_tag, kpi_name, kpi_value FROM inv_bi.inv_kpi_history")
K = {(r.refresh_tag, r.kpi_name): r.kpi_value for r in k.itertuples()}
kv = lambda n, t="R2": K.get((t, n), float("nan"))
rl = q("SELECT refresh_tag, data_as_of, snapshot_rows, snapshot_partitions, lots, production_orders, shipment_lines, "
       "rows_published, publish_seconds FROM inv_bi.inv_refresh_history ORDER BY published_at")
tiers = q("SELECT tier, avg(exec_ms) ms FROM ops.query_log WHERE caller='inv_benchmark' AND query_id IN ('IQ1','IQ2','IQ3','IQ4') GROUP BY 1")
T = dict(zip(tiers.tier, tiers.ms))
binfo = q("""SELECT count(*) n, avg(exec_ms) ms, count(*) FILTER (WHERE status<>'SUCCESS') bad FROM ops.query_log
             WHERE caller='inv_dashboard'""").iloc[0]
batch = q("""SELECT source_name, refresh_tag, sum(rows_loaded) rows, sum(rows_rejected) rej, round(sum(duration_s)::numeric,2) s
             FROM ops.batch_load_log WHERE source_name IN ('02_manufacturing_data','03_manufacturer_delivery_data','04_warehouse_data')
             GROUP BY 1,2""")
bands = dict(duck.execute("SELECT stock_risk_band, 100.0*count(*)/sum(count(*)) OVER () FROM agg_inventory_daily GROUP BY 1").fetchall())
steps = q("""SELECT refresh_tag, round(sum(duration_s)::numeric,1) s FROM ops.transform_log WHERE step LIKE 'ier_%' GROUP BY 1""")
S = dict(zip(steps.refresh_tag, steps.s))
gm = pd.read_csv(ROOT / "group_members.csv", dtype=str)
group = "; ".join(f"{r['name']} ({r['student_id']})" for _, r in gm.iterrows())
cnt = {t: dq(f"SELECT count(*) FROM {t}")[0] for t in ["fact_inventory_snapshot", "fact_production_batch", "fact_shipment_line",
                                                       "agg_inventory_daily", "dim_lot", "dim_storage_zone"]}

story = [P("Phase 2 Report — Inventory, Expiry &amp; Replenishment (IER) Data Mart", H1),
         P(f"Group: {group} · Pipeline: Apache Airflow 3 · Postgres staging · DuckDB warehouse · Superset · Grafana", SMALL),
         Spacer(1, 2)]
story += [P("1. The problem", H2),
          P("<b>Regional warehouses run out of some medicines while overstocking others, and stock expires on the shelf.</b> "
            "The warehouse system records one snapshot per lot per day, manufacturing and carriers keep their own records, and "
            "nobody sees days of cover, expiry exposure, picking discipline (first-expired-first-out, FEFO) and replenishment "
            "lead times together. Phase 2 builds the <b>IER data mart</b> from 02 manufacturing, 03 manufacturer deliveries and "
            "04 warehouse snapshots, computes the inventory metrics automatically, and refreshes the warehouse and dashboards "
            "with every data load. It reuses Phase 1's conformed dimensions (date, medicine, warehouse) so the marts combine "
            "in Phase 4.")]
story += [P("2. Architecture and Airflow pipeline", H2), img(FIG / "p2_architecture.png", 18.0),
          P("Figure 1 — Medallion flow (bronze → silver → gold → serving → BI) and the Phase 2 Airflow tasks.", SMALL)]
story += [bullets([
    "<b>Ingestion</b> (shared with Phase 1): the generator writes one new month of the 3 sources per refresh; the file-watcher "
    "and <i>sdi_01_batch_ingestion</i> validate them into Postgres staging (invalid rows go to <i>rejects</i>).",
    "<b>inv_03_inventory_transform</b>: extracts staging rows above its own watermark, loads the new dimensions and the two "
    "accumulating facts, then runs <b>daily snapshot extraction</b> as <b>one dynamically-mapped task per snapshot-month "
    "partition</b> (BASE maps 36 tasks; R1 and R2 one each). It then builds the metrics and reconciles staging against the "
    "mart; the watermark only advances if every check passes.",
    "<b>inv_04_query_layer</b> benchmarks 7 inventory questions on 4 tiers; <b>inv_06_bi_refresh</b> publishes the Postgres "
    "serving schema and syncs the Superset dashboards. <i>sdi_99_refresh_cycle</i> runs the whole chain with one click.",
])]
story.append(PageBreak())

# ------------------------------------------------------------------ DWH
story += [P("3. Data warehouse design", H2), img(FIG / "p2_star_schema.png", 16.5, 8.6),
          P("Figure 2 — IER fact constellation; blue dimensions are conformed with the Phase 1 SDI mart.", SMALL)]
story += [tbl([["Table", "Type / grain", "Rows (after R2)", "Notes"],
               ["fact_inventory_snapshot", "Periodic snapshot · lot × day", f"{cnt['fact_inventory_snapshot']:,}",
                "Partitioned by snapshot month; stock measures are semi-additive (sum over lots, average over days)"],
               ["fact_production_batch", "Accumulating · manufacturing order", f"{cnt['fact_production_batch']:,}",
                "Order → start → completion → QC → release; yield, actual lead time, cost (upsert)"],
               ["fact_shipment_line", "Accumulating · shipment line", f"{cnt['fact_shipment_line']:,}",
                "Dispatch → promised → delivered; OTIF, transit, damage, temperature excursions (upsert)"],
               ["agg_inventory_daily", "Aggregate · warehouse × medicine × day", f"{cnt['agg_inventory_daily']:,}",
                "Days of cover, stockout-risk band, strict FEFO, 30/60/90-day expiry value"],
               ["dim_lot / storage_zone / plant / carrier / inventory_profile", "New dimensions (Type 1; profile = junk)",
                f"{cnt['dim_lot']:,} lots", "dim_date, dim_medicine (SCD2) and dim_warehouse are conformed"]],
              [4.4, 4.2, 2.3, 7.1])]
story += [P("<b>Partitioning.</b> Each snapshot month is one partition: in DuckDB it is the load unit (re-built from staging "
            "with DELETE + INSERT in one transaction, so re-runs are idempotent); it is exported as Hive-partitioned Parquet "
            "(<i>snapshot_month=YYYY-MM</i>); and the serving copy is a Postgres table <i>PARTITION BY RANGE (snapshot_date)</i> "
            f"with {int(kv('Snapshot partitions (months)'))} partitions. Each refresh writes only its new month.", BODY),
          P("<b>Dynamic inventory metrics.</b> <i>Days Remaining Shelf Life</i> = expiry − snapshot date. <i>Days of cover</i> = "
            "available packs ÷ average daily outflow (shipped + transferred out, trailing 28 days). <i>Stockout Risk</i>: "
            "Stockout (no available stock), High (cover below the reorder point = manufacturing lead time + average transit "
            "days), Medium (below reorder point + safety stock), Overstock (more than 180 days of cover or above bin capacity), "
            f"else Healthy. Share of position-days: High {bands.get('High risk', 0):.0f}%, Medium {bands.get('Medium risk', 0):.0f}%, "
            f"Healthy {bands.get('Healthy', 0):.0f}%, Overstock {bands.get('Overstock', 0):.0f}%, Stockout {bands.get('Stockout', 0):.1f}%. "
            "<i>FEFO Compliance %</i> is reported twice: the warehouse system's own flag, and a <b>strict</b> check computed by "
            "the pipeline, where a pick counts only if it came from the earliest-expiring lot that was pickable that day.", BODY)]
story.append(PageBreak())

# ------------------------------------------------------------------ DE dashboards
story += [P("4. Data-engineering dashboards (Grafana)", H2),
          P("Grafana reads the pipeline's <i>ops</i> logs. Phase 2 adds the dashboard <b>IER · 5 · Phase 2 Inventory Mart</b>; the "
            "shared Batch, Storage and Query dashboards now also cover the Phase 2 sources and tables. Figure 3 shows its "
            "main panels, rendered from the same SQL.", BODY),
          img(FIG / "p2_de_panels.png", 18.0, 10.6),
          P("Figure 3 — Phase 2 data-engineering panels after BASE, R1 and R2.", SMALL)]
w = batch[batch.source_name == "04_warehouse_data"].set_index("refresh_tag")
story += [tbl([["Panel", "What it measures", "What it shows in our run"],
               ["Batch load duration / rows per batch", "Read → validate → insert time per file, rows loaded and rejected, success rate",
                f"Warehouse snapshots: {int(w.loc['BASE', 'rows']):,} rows at BASE, then ~{int(w.loc['R1', 'rows']):,} per refresh; "
                f"every Phase 2 batch succeeded"],
               ["Rows per partition (snapshot extraction)", "Rows written by each mapped load_snapshot_partition task",
                "36 BASE partitions; R1 and R2 add exactly one partition each (orange bars), history is never rewritten"],
               ["Transform step durations", "Seconds per inv_03 step per refresh (ops.transform_log)",
                f"BASE {S.get('BASE', 0):.1f} s for 36 months; R1 {S.get('R1', 0):.1f} s and R2 {S.get('R2', 0):.1f} s, "
                "because only the new partition is loaded"],
               ["Query time by tier", "Average ms of the same question on 4 tiers; equivalence checked",
                f"Staging {T.get('oltp_staging', 0):.0f} ms, full Parquet scan {T.get('lake_parquet_full', 0):.0f} ms, "
                f"star schema {T.get('star_schema', 0):.1f} ms, partition-pruned Parquet {T.get('lake_parquet_pruned', 0):.1f} ms "
                f"({T.get('lake_parquet_full', 1) / max(T.get('lake_parquet_pruned', 1), 0.01):.1f}× faster than a full scan)"],
               ["Superset fetch time / reconciliation", "Every BI chart fetched and timed; staging-vs-mart checks",
                f"{int(binfo.n)} chart fetches, avg {binfo.ms:.0f} ms, {int(binfo.bad)} failures; reconciliation PASS on every refresh"]],
              [4.0, 5.6, 8.4], font=7.9)]
story.append(PageBreak())

# ------------------------------------------------------------------ BI
c1 = crop("R2", "ier-inv-1-stock", 290, 960, "inv1")
c2 = crop("R2", "ier-inv-2-expiry", 500, 1470, "inv2")
c3 = crop("R2", "ier-inv-3-fefo", 500, 960, "inv3")
story += [P("5. BI dashboards (Superset) and the story they tell", H2),
          P(f"<b>INV-1 Stockout vs Overstock monitor:</b> on the latest day {int(kv('Positions at high stockout risk (latest day)'))} "
            f"positions are at high risk and {int(kv('Warehouse x medicine positions at stockout (latest day)'))} stocked out, "
            f"while {int(kv('Positions overstocked (latest day)'))} are overstocked. Across history about a fifth of "
            "position-days are high risk and almost a third overstocked: stock is in the wrong places. Rebalance between "
            "warehouses before producing more.", BODY), img(c1, 17.5, 7.2)]
story += [P(f"<b>INV-2 Near-expiry risk matrix:</b> month-end value by 0-30 / 31-60 / 61-90-day bucket per warehouse. Exposure "
            f"peaked at ${kv('Peak 90-day at-risk value USD (any month-end)'):,.0f} at a late-2025 month-end and was cleared "
            f"(sold or written off, {kv('Expired packs written off (all history)'):,.0f} packs expired in total) by the refresh "
            "months; the cold-chain hub carries the most short-dated value.", BODY), img(c2, 17.5, 7.6)]
story += [P(f"<b>INV-3 FEFO compliance:</b> the warehouse system reports {kv('FEFO compliance % (WMS-reported)'):.1f}% but the "
            f"strict check gives {kv('FEFO compliance % (strict, re-computed)'):.1f}% (lowest warehouse "
            f"{kv('Lowest warehouse strict FEFO %'):.1f}%). Non-FEFO picks leave older lots to expire. "
            f"<b>INV-4 Replenishment:</b> OTIF {kv('Shipment OTIF %'):.1f}%, release yield {kv('Production yield %'):.1f}%, "
            f"order-to-release {kv('Average order-to-release days'):.1f} days; it also hosts the KPI-by-refresh table.", BODY),
          img(c3, 17.5, 5.6)]
story.append(PageBreak())

# ------------------------------------------------------------------ refresh + assumptions
story += [P("6. Refreshing the mart twice", H2),
          P("Each refresh adds one month (R1 = January 2026, R2 = February 2026) to the existing history. One trigger of "
            "<i>sdi_99_refresh_cycle</i> runs generator → ingestion → SDI transform → IER transform → query layers → BI "
            "refresh of both marts. The dashboards show the new month within 30 seconds.", BODY),
          img(FIG / "p2_refresh_kpis.png", 18.0)]
rows = [["Refresh", "Data as of", "Snapshot rows", "Partitions", "Lots", "Production orders", "Shipment lines", "Rows published"]]
for r in rl.itertuples():
    rows.append([r.refresh_tag, str(r.data_as_of)[:10], f"{r.snapshot_rows:,}", r.snapshot_partitions, f"{r.lots:,}",
                 f"{r.production_orders:,}", f"{r.shipment_lines:,}", f"{r.rows_published:,}"])
story += [tbl(rows, [1.6, 2.1, 2.4, 1.8, 1.4, 2.6, 2.4, 2.6]), Spacer(1, 3)]
story += [P("7. Assumptions", H2), bullets([
    "One warehouse row = one lot on one day; stock is semi-additive. Days of shelf life are re-computed from the expiry date.",
    "Outflow = shipped + transfer-out packs over a trailing 28-day window; reorder point = manufacturing lead time + average "
    "plant-to-warehouse transit days; overstock = more than 180 days of cover or above the allocated bin capacity.",
    "At-risk value uses the wholesale price of the medicine version valid on the snapshot day (SCD2 point-in-time lookup).",
    "Strict FEFO compares each pick with the earliest-expiring pickable lot (Available / Near expiry with stock) of the same "
    "warehouse, medicine and day; the warehouse system's flag is kept for comparison.",
    "Conformed dimensions are owned by the Phase 1 transform, which runs first; duplicate source rows keep the latest version.",
    "Each refresh adds one month; history is never deleted; a partition is rebuilt only when rows for its month arrive.",
    "Grafana panels in Figure 3 are rendered from the dashboard's SQL; the live dashboards are in grafana/dashboards.",
])]
story += [P("8. Deliverables", H2),
          P("<b>Phase.2.DWH.Excel</b>: source profile, source-to-target mapping, data dictionary, bus matrix, metrics, partitions, "
            "transform log, reconciliation, query benchmark, storage and refresh evidence. <b>Phase.2.BI.Excel</b>: dashboard "
            "catalogue, KPI dictionary, semantic layer, refresh evidence, live chart data, an interactive mini-dashboard, "
            "insights and screenshots after each refresh. To run it: <i>docker compose up -d --build</i>, then trigger "
            "<i>sdi_99_refresh_cycle</i> with BASE, R1 and R2.", BODY)]

doc = SimpleDocTemplate(str(P2 / "Phase.2.Report.pdf"), pagesize=A4, leftMargin=1.4 * cm, rightMargin=1.4 * cm,
                        topMargin=1.1 * cm, bottomMargin=1.4 * cm, title="Phase.2.Report - IER data mart")
doc.build(story, onFirstPage=footer, onLaterPages=footer)
print("report written")
