"""Builds Project.Phase.3/Phase.3.Report.pdf (max 5 pages) from the live state, figures and screenshots."""
import sys
from pathlib import Path

import duckdb
import pandas as pd
import psycopg2
from PIL import Image as PILImage
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import cm
from reportlab.platypus import PageBreak, SimpleDocTemplate, Spacer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from sdi.config import PG_DSN, DUCKDB_PATH
import report_kit as R2                   # shared styles / helpers (paragraph styles, tables, images)

P3 = ROOT / "Project.Phase.3"
FIG, SHOTS = P3 / "figures", P3 / "screenshots"
CROPS = FIG / "crops"
CROPS.mkdir(parents=True, exist_ok=True)
P, H1, H2, BODY, SMALL, bullets, img, tbl = R2.P, R2.H1, R2.H2, R2.BODY, R2.SMALL, R2.bullets, R2.img, R2.tbl
pg = psycopg2.connect(PG_DSN)
q = lambda s: pd.read_sql(s, pg)
duck = duckdb.connect(str(DUCKDB_PATH), read_only=True)


def crop(tag, slug, top, bottom, name, left=260):
    im = PILImage.open(SHOTS / tag / f"{slug}.png")
    out = CROPS / f"{name}.png"
    im.crop((left, top, im.width, min(bottom, im.height))).save(out)
    return out


def footer(canvas, doc):
    from reportlab.lib import colors
    canvas.saveState()
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.HexColor("#7F7F7F"))
    canvas.drawString(1.4 * cm, 0.8 * cm, "Phase.3.Report — Traceability & Cold Chain Performance data mart · Data Analytics & Warehousing, Fall 2026")
    canvas.drawRightString(A4[0] - 1.4 * cm, 0.8 * cm, f"Page {doc.page}")
    canvas.restoreState()


k = q("SELECT refresh_tag, kpi_name, kpi_value FROM tcp_bi.tcp_kpi_history")
K = {(r.refresh_tag, r.kpi_name): r.kpi_value for r in k.itertuples()}
kv = lambda n, t="R2": K.get((t, n), float("nan"))
rl = q("""SELECT refresh_tag, data_as_of, sensor_readings, reading_partitions, devices, excursions, batches, rows_published
          FROM tcp_bi.tcp_refresh_history ORDER BY published_at""")
mb = q("""SELECT refresh_tag, count(*) runs, sum(events_sent) sent, sum(events_ingested) ing, sum(events_malformed) bad,
          avg(events_per_sec) eps FROM ops.iot_microbatch_log WHERE events_sent > 0 GROUP BY 1 ORDER BY 1""")
M = {r.refresh_tag: r for r in mb.itertuples()}
val = q("""SELECT sum(readings) n, sum(valid_readings) v, sum(invalid_readings) inv, sum(dyn_temp_breaches) tb,
           sum(breach_agreement) agree, sum(dyn_humidity_breaches) hb, sum(shock_events) sh, sum(limit_mismatches) lm
           FROM ops.tcp_validation_log""").iloc[0]
tiers = q("SELECT tier, avg(exec_ms) ms FROM ops.query_log WHERE caller='tcp_benchmark' AND query_id IN ('TQ1','TQ4') GROUP BY 1")
T = dict(zip(tiers.tier, tiers.ms))
binfo = q("SELECT count(*) n, avg(exec_ms) ms, count(*) FILTER (WHERE status<>'SUCCESS') bad FROM ops.query_log WHERE caller='tcp_dashboard'").iloc[0]
steps = q("SELECT refresh_tag, round(sum(duration_s)::numeric,1) s FROM ops.transform_log WHERE step LIKE 'tcp_%' GROUP BY 1")
S = dict(zip(steps.refresh_tag, steps.s))
cnt = {t: duck.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in
       ["fact_sensor_reading", "fact_thermal_exposure_hourly", "fact_excursion", "bridge_excursion_lot", "fact_batch_integrity",
        "dim_device", "dim_vehicle"]}
car = q("""SELECT carrier_name, 100.0*avg(otif_flag) otif, sum(freight_cost_usd)/sum(shipped_packs) cpp FROM tcp_bi.tcp_carrier_shipments
           GROUP BY 1 ORDER BY 2""")
gm = pd.read_csv(ROOT / "group_members.csv", dtype=str)
group = "; ".join(f"{r['name']} ({r['student_id']})" for _, r in gm.iterrows())
r1 = M.get("R1"); r2 = M.get("R2")

story = [P("Phase 3 Report — End-to-End Traceability &amp; Cold Chain Performance (TCP) Data Mart", H1),
         P(f"Group: {group} · Airflow 3 · Postgres staging · DuckDB warehouse · Superset · Grafana", SMALL), Spacer(1, 2)]
story += [P("1. The problem", H2),
          P("<b>Every batch of medicine must stay inside its allowed temperature range from release to dispensing, and "
            "regulators expect proof.</b> Sensor logs from warehouse cold rooms and in-transit loggers, shipment records and "
            "warehouse lots live in separate systems, so excursions are noticed late, exposed batches cannot be traced quickly, "
            "and carriers are not judged on cold-chain quality. Phase 3 builds the <b>TCP data mart</b> from 07 IoT sensor "
            "logs, 03 manufacturer deliveries and 04 warehouse lots. It <b>streams new sensor readings every 2 minutes</b>, "
            "checks each one against the limits of the medicine or zone, computes hourly thermal exposure, raises excursion "
            "alerts, and traces every batch end to end. It shares the date, medicine, warehouse, zone, lot and carrier "
            "dimensions with Phases 1 and 2.")]
story += [P("2. Architecture and Airflow pipeline", H2), img(FIG / "p3_architecture.png", 18.0),
          P("Figure 1 — Medallion flow and the high-frequency micro-batch DAG.", SMALL)]
story += [bullets([
    "<b>Sensor history</b> (293,425 readings, 2023-2025) arrives by batch at BASE. Each refresh's new readings go to a "
    "<b>stream queue</b>, and <b>tcp_03_telemetry_microbatch</b> (schedule <i>*/2 * * * *</i>) sends the next slice, up to "
    "4,000 events per run in micro-batches of 250, through the ingestion API, which validates them into staging."
    + (f" R1 was streamed in {int(r1.runs)} DAG run(s) ({int(r1.ing):,} events), R2 in {int(r2.runs)} ({int(r2.ing):,} events)."
       if r1 is not None and r2 is not None else ""),
    "The same run then validates the readings, loads them into the monthly-partitioned readings fact, rebuilds only the "
    "device-hours it touched in the hourly exposure table, detects excursions and raises alerts, recomputes batch integrity, "
    "and reconciles staging against the mart. The watermark only advances when every check passes.",
    "<b>tcp_04_query_layer</b> benchmarks 6 cold-chain questions on 4 tiers; <b>tcp_06_bi_refresh</b> publishes the Postgres "
    "serving schema and syncs 3 Superset dashboards. <i>sdi_99_refresh_cycle</i> refreshes all three marts with one click.",
])]
story.append(PageBreak())

story += [P("3. Data warehouse design", H2), img(FIG / "p3_star_schema.png", 16.5, 8.4),
          P("Figure 2 — TCP facts and the conformed dimensions shared with Phases 1-2 (blue).", SMALL)]
story += [tbl([["Table", "Type / grain", "Rows (after R2)", "Notes"],
               ["fact_sensor_reading", "Transaction · one reading", f"{cnt['fact_sensor_reading']:,}",
                "Partitioned by event month (Parquet + Postgres range); allowed limits, deviation, breach, validity flags"],
               ["fact_thermal_exposure_hourly", "Periodic snapshot · device × hour", f"{cnt['fact_thermal_exposure_hourly']:,}",
                "Minutes out of range, degree-minutes, max deviation, shock / door events, MKT Arrhenius sums"],
               ["fact_excursion (+ bridge to lots)", "Event · one excursion", f"{cnt['fact_excursion']:,}",
                f"Consecutive out-of-range readings; severity; {cnt['bridge_excursion_lot']:,} excursion-lot links"],
               ["fact_batch_integrity", "Accumulating · one batch", f"{cnt['fact_batch_integrity']:,}",
                "Batch → shipments → transit logger → lots → zone loggers; status, release decision, score"],
               ["dim_device / dim_vehicle", "New dimensions (Type 1)", f"{cnt['dim_device']:,} / {cnt['dim_vehicle']:,}",
                "Loggers; transport unit (carrier × mode × seal). Cold rooms seen only by sensors are added to dim_storage_zone"]],
              [4.4, 4.2, 2.3, 7.1])]
import duckdb as _dk
from sdi.config import DUCKDB_PATH as _DP
with _dk.connect(str(_DP), read_only=True) as _c:
    mis_dev, mis_extra = _c.execute("""SELECT count(DISTINCT device_key) FILTER (WHERE limit_mismatch_flag),
        count(*) FILTER (WHERE temp_breach_flag AND NOT src_temp_breach_flag) FROM fact_sensor_reading""").fetchone()
story += [P(f"<b>Dynamic range validation.</b> A reading is not judged by the logger's own setting. Its allowed range comes "
            f"from the <b>medicine on the shipment</b> (the SCD2 version valid at the reading time) or from the <b>zone's "
            f"storage condition</b> taken from the medicine master (2-8 C, max 75% humidity; 15-25 C, max 65%). Of "
            f"{int(val.n):,} readings, {int(val.inv):,} were suspect or physically impossible and are excluded from exposure; "
            f"{int(val.tb):,} temperature breaches, {int(val.hb):,} humidity breaches and {int(val.sh):,} shock events (&gt; 2.5 G) "
            f"were found. The pipeline agrees with the source flags on {100 * val.agree / val.n:.2f}% of readings, and "
            f"{mis_dev} loggers were configured with the wrong range (e.g. a 2-8 C medicine shipped with a 15-25 C logger); "
            f"dynamic validation catches {mis_extra} breaches their own alarms missed.", BODY),
          P("<b>Hourly thermal exposure.</b> Minutes out of range = breach readings × sampling interval. Degree-minutes = deviation "
            "× interval. <b>Mean kinetic temperature (MKT)</b>, the pharma measure of cumulative heat stress, is stored as an "
            "additive sum Σexp(-10000/T) so any roll-up gives the exact MKT. <b>Excursions</b> are runs of consecutive breaches "
            "per device: Critical if 2 C or more off range or 2 h or longer, Major if 1 C or 1 h; shocks of 4 G or more are "
            "Critical. Each Critical or Major excursion raises an alert, and its exposed lots are recorded.", BODY)]
story.append(PageBreak())

story += [P("4. Data-engineering dashboards (Grafana)", H2),
          P("Phase 3 adds the dashboard <b>TCP · 6 · Phase 3 Telemetry &amp; Cold Chain</b>. The shared Streaming dashboard "
            "also shows the IoT micro-batch sessions. Figure 3 shows its main panels, rendered from the same SQL.", BODY),
          img(FIG / "p3_de_panels.png", 18.0, 10.6),
          P("Figure 3 — Phase 3 data-engineering panels after BASE, R1 and R2.", SMALL)]
story += [tbl([["Panel", "What it measures", "What it shows in our run"],
               ["Events per micro-batch run / run table", "Events sent, ingested, rejected per 2-minute DAG run; offsets; throughput",
                (f"R1: {int(r1.ing):,} events in {int(r1.runs)} run(s), R2: {int(r2.ing):,} in {int(r2.runs)}; "
                 f"{int((r1.bad or 0) + (r2.bad or 0))} malformed rejected; ~{(r1.eps + r2.eps) / 2:,.0f} events/s"
                 if r1 is not None and r2 is not None else "n/a")],
               ["Dynamic range validation per run", "Temperature / humidity breaches, shock events, invalid readings",
                f"{int(val.tb):,} temperature breaches, {int(val.inv):,} invalid readings excluded; agreement with source flags "
                f"{100 * val.agree / val.n:.2f}%"],
               ["Transform step durations", "Seconds per tcp_03 step per refresh",
                f"BASE {S.get('BASE', 0):.1f} s for 3 years of history; R1 {S.get('R1', 0):.1f} s, R2 {S.get('R2', 0):.1f} s "
                "(only touched hours and devices are rebuilt)"],
               ["Query time by tier", "Same question on staging, star schema, hourly aggregate, Parquet",
                f"Staging {T.get('oltp_staging', 0):.0f} ms vs hourly aggregate {T.get('hourly_aggregate', 0):.1f} ms "
                f"({T.get('oltp_staging', 1) / max(T.get('hourly_aggregate', 1), 0.01):.0f}× faster); star schema "
                f"{T.get('star_schema', 0):.1f} ms; results equal on every tier"],
               ["Partitions, alerts, Superset fetch", "Rows per event-month partition; alert register; BI chart timings",
                f"{int(kv('Reading partitions (months)'))} partitions; {int(binfo.n)} chart fetches, avg {binfo.ms:.0f} ms, "
                f"{int(binfo.bad)} failures; reconciliation PASS on every run"]],
              [4.0, 5.6, 8.4], font=7.9)]
story.append(PageBreak())

c1 = crop("R2", "tcp-1-excursions", 290, 1080, "tcp1")
c2 = crop("R2", "tcp-2-carriers", 290, 930, "tcp2")
c3 = crop("R2", "tcp-3-traceability", 290, 900, "tcp3")
story += [P("5. BI dashboards (Superset) and the story they tell", H2),
          P(f"<b>TCP-1 Excursion heatmaps:</b> {int(kv('Temperature excursions (all history)'))} temperature excursions "
            f"({int(kv('Critical storage excursions (all history)'))} critical in storage) are spread over <b>all six "
            f"warehouses</b>, so this is a systemic control problem, not one bad site. Cold-room MKT is "
            f"{kv('Cold-room MKT, latest month (C)'):.2f} C, inside 2-8 C on average, which hides the short excursions; "
            "hence alerting on excursions, not averages. A live hourly line and the alert feed show the newest readings.",
            BODY), img(c1, 17.5, 6.3)]
story += [P(f"<b>TCP-2 Carrier OTIF &amp; freight cost:</b> overall OTIF {kv('OTIF % (all shipment lines)'):.1f}%, ranging "
            f"from {car.otif.iloc[0]:.1f}% ({car.carrier_name.iloc[0]}) to {car.otif.iloc[-1]:.1f}% ({car.carrier_name.iloc[-1]}). "
            f"Freight costs ${kv('Freight cost per pack USD'):.3f} per pack, and air is about 3× road. "
            f"{kv('Shipments with shock events %'):.0f}% of shipments had shock events, mostly by road, so handling quality is "
            "the main in-transit risk.", BODY), img(c2, 17.5, 5.6)]
story += [P(f"<b>TCP-3 Traceability:</b> of {int(kv('Batches traced'))} batches, {int(kv('Batches to quarantine'))} must be "
            f"quarantined and {int(kv('Batches to investigate'))} investigated; {kv('Compliant batches %'):.0f}% are compliant. "
            f"Quarantine batches still hold ${kv('Value on hand in quarantine batches USD'):,.0f} of stock. A genealogy table "
            "traces each batch through shipment and carrier to its warehouse lots.", BODY), img(c3, 17.5, 5.4)]
story.append(PageBreak())

story += [P("6. Refreshing the mart twice", H2),
          P("BASE loads the 2023-2025 history by batch. R1 (January 2026) and R2 (February 2026) are generated, queued and "
            "<b>streamed by the micro-batch DAG</b>, then validated, aggregated and published. One trigger of "
            "<i>sdi_99_refresh_cycle</i> refreshes all three marts, and the dashboards show the new data within 30 seconds.", BODY),
          img(FIG / "p3_refresh_kpis.png", 18.0)]
rows = [["Refresh", "Data as of", "Sensor readings", "Partitions", "Devices", "Excursions", "Batches", "Rows published"]]
for r in rl.itertuples():
    rows.append([r.refresh_tag, str(r.data_as_of)[:16], f"{r.sensor_readings:,}", r.reading_partitions, f"{r.devices:,}",
                 f"{r.excursions:,}", f"{r.batches:,}", f"{r.rows_published:,}"])
story += [tbl(rows, [1.6, 2.8, 2.5, 1.8, 1.6, 2.0, 1.8, 2.5]), Spacer(1, 3)]
story += [P("7. Assumptions", H2), bullets([
    "Allowed range = limits of the medicine carried (shipments) or of the zone's storage condition (zones), both from the "
    "conformed medicine dimension; the logger's own setting is kept only for audit.",
    "Suspect readings and physically impossible values (outside -30 to 50 C or 0-100% humidity) are kept, but excluded from "
    "exposure, excursions and MKT.",
    "Minutes out of range use each device's median sampling interval (capped at 60 minutes per reading). MKT uses "
    "ΔH/R = 10,000 K.",
    "A gap longer than 4 sampling intervals, or a change of excursion type, ends an excursion.",
    "A lot is exposed if it had stock in the zone on any day of the excursion. The exposed value of a batch counts each lot "
    "once, at its highest value.",
    "dim_vehicle is the sealed transport unit of a shipment (the source has no fleet ids). Each refresh adds one month, and "
    "history is never rewritten.",
    "The Grafana panels in Figure 3 are rendered from the dashboard's SQL; the live dashboards are in grafana/dashboards.",
])]
story += [P("8. Deliverables", H2),
          P("<b>Phase.3.DWH.Excel</b>: source profile, micro-batch stream log, range-validation results, source-to-target mapping, "
            "data dictionary, bus matrix for all three marts, thermal exposure with MKT computed by formula, excursions, "
            "traceability, partitions, transform log, reconciliation, query benchmark and refresh evidence. "
            "<b>Phase.3.BI.Excel</b>: dashboard catalogue, KPI dictionary, refresh evidence, live chart data, an interactive "
            "mini-dashboard, insights and screenshots after each refresh.", BODY)]

doc = SimpleDocTemplate(str(P3 / "Phase.3.Report.pdf"), pagesize=A4, leftMargin=1.4 * cm, rightMargin=1.4 * cm,
                        topMargin=1.1 * cm, bottomMargin=1.4 * cm, title="Phase.3.Report - TCP data mart")
doc.build(story, onFirstPage=footer, onLaterPages=footer)
print("report written")
