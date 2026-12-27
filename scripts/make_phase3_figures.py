"""Phase 3 figures -> Project.Phase.3/figures/: p3_architecture.png, p3_star_schema.png, p3_de_panels.png (rendered from
the SAME SQL as the Grafana dashboard 'TCP · 6 · Phase 3 Telemetry & Cold Chain'), p3_refresh_kpis.png."""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from sdi.config import PG_DSN
from make_phase2_figures import box, arrow, C

FIG = ROOT / "Project.Phase.3" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})


def architecture():
    fig, ax = plt.subplots(figsize=(12, 4.9))
    ax.set_xlim(0, 26); ax.set_ylim(0, 10); ax.axis("off")
    cols = [(0.2, "BRONZE", "07 IoT sensor logs\nBASE: batch history\nR1/R2: stream_queue/iot\n(+03 shipments,\n04 warehouse lots)", "#E8EEF7"),
            (4.6, "SILVER", "Ingestion API\n(micro-batches of 250)\n→ Postgres staging\nvalidated, append-only", "#FDF0DC"),
            (9.0, "GOLD", "DuckDB TCP mart\nreadings (monthly part.)\nhourly thermal exposure\nexcursions · batch\nintegrity", "#E9E3F5"),
            (14.0, "SERVING", "Postgres tcp_bi\nreadings PARTITION BY\nRANGE(event_ts)\natomic swap · bi_reader", "#DCEFE3"),
            (19.0, "BI", "Superset: 3 dashboards\nexcursion heatmaps ·\ncarrier OTIF & freight ·\nbatch traceability", "#FBE3E3")]
    for x, t, body, c in cols:
        ax.text(x + 2.1, 9.5, t, ha="center", fontsize=10, weight="bold", color="#1F3864")
        box(ax, x, 5.3, 4.3 if t != "BI" else 6.6, 3.7, body, c)
    for x in (4.5, 8.9, 13.9, 18.9):
        arrow(ax, x, 7.15, x + 0.12, 7.15)
    ax.text(13, 4.5, "Airflow tcp_03_telemetry_microbatch — scheduled every 2 minutes (after sdi_03 / inv_03 conformed dims)",
            ha="center", fontsize=8.5, weight="bold")
    steps = [("stream micro-batch", "≤ 4,000 events / run\nvia ingestion API"), ("validate ranges", "limits of medicine /\nzone condition"),
             ("readings + hourly", "fact + Parquet part.;\nmin out of range, MKT"), ("excursions + alerts", "islands → episodes;\nexposed lots"),
             ("batch integrity", "trace + release\ndecision; reconcile")]
    for i, (t, d) in enumerate(steps):
        x = 0.4 + i * 5.2
        box(ax, x, 1.6, 4.4, 2.0, f"{t}\n{d}", "#2F5597", fs=7.6, color="white")
        if i < 4:
            arrow(ax, x + 4.4, 2.6, x + 5.2, 2.6)
    ax.text(13, 0.6, "tcp_04 (4-tier query benchmark) · tcp_06 (serving + Superset) · Grafana 'TCP · 6' reads ops.* "
                     "(micro-batch runs, validation, partitions, alerts, query tiers)", ha="center", fontsize=8, style="italic")
    fig.savefig(FIG / "p3_architecture.png", dpi=170, bbox_inches="tight"); plt.close(fig)


def star():
    fig, ax = plt.subplots(figsize=(12, 6.6))
    ax.set_xlim(0, 24); ax.set_ylim(0, 14); ax.axis("off")
    B = {}

    def b(key, x, y, w, h, t, c, fs=8, bold=False):
        box(ax, x, y, w, h, t, c, fs=fs, bold=bold)
        B[key] = (x + w / 2, y + h / 2)
    b("read", 8.3, 6.4, 7.4, 2.6, "fact_sensor_reading\ntransaction · 1 row per reading\npartitioned by event month\n"
                                 "temp, humidity, shock, allowed limits,\nbreach / deviation / validity flags", "#F4B183", bold=True)
    b("hour", 8.6, 2.9, 6.8, 2.3, "fact_thermal_exposure_hourly\nperiodic snapshot · device × hour\nmin out of range, degree-min, MKT",
      "#F8CBAD", bold=True)
    b("exc", 0.3, 10.6, 6.6, 2.3, "fact_excursion\nevent · 1 row per excursion\nduration, peak, severity, exposed lots",
      "#F8CBAD", bold=True)
    b("batch", 17.0, 10.6, 6.7, 2.3, "fact_batch_integrity\naccumulating · 1 row per batch\nrelease → shipment → lots → verdict",
      "#F8CBAD", bold=True)
    b("bridge", 0.6, 7.1, 5.6, 1.6, "bridge_excursion_lot\n(excursion × lot)", "#FFE699")
    b("ship", 17.4, 7.1, 6.0, 1.6, "fact_shipment_line (Phase 2)\nOTIF, freight cost", "#FFE699")
    b("dev", 9.6, 11.1, 4.8, 1.3, "dim_device", "#C5E0B4")
    b("veh", 17.6, 4.4, 4.8, 1.3, "dim_vehicle", "#C5E0B4")
    b("date", 0.6, 4.3, 5.2, 1.7, "dim_date (conformed)", "#BDD7EE")
    b("med", 0.6, 1.6, 5.2, 1.7, "dim_medicine (conformed,\nSCD2: allowed limits)", "#BDD7EE")
    b("zone", 17.6, 1.6, 5.6, 1.7, "dim_storage_zone / dim_warehouse\n(conformed)", "#BDD7EE")
    b("lot", 6.6, 0.2, 4.2, 1.2, "dim_lot (P2)", "#BDD7EE")
    b("car", 12.6, 0.2, 4.4, 1.2, "dim_carrier (P2)", "#BDD7EE")
    for a, c in [("read", "dev"), ("read", "date"), ("read", "med"), ("read", "zone"), ("read", "veh"), ("read", "hour"),
                 ("hour", "zone"), ("hour", "car"), ("exc", "dev"), ("exc", "bridge"), ("bridge", "lot"), ("batch", "ship"),
                 ("batch", "med"), ("ship", "car"), ("veh", "car"), ("read", "exc"), ("batch", "bridge")]:
        (x1, y1), (x2, y2) = B[a], B[c]
        ax.plot([x1, x2], [y1, y2], color="#AFAFAF", lw=0.8, zorder=1)
    ax.text(12, 13.6, "TCP mart — telemetry facts sharing conformed dimensions (blue) with Phases 1 and 2",
            ha="center", fontsize=10, weight="bold", color="#1F3864")
    fig.savefig(FIG / "p3_star_schema.png", dpi=170, bbox_inches="tight"); plt.close(fig)


def de_panels():
    with psycopg2.connect(PG_DSN) as c:
        q = lambda s: pd.read_sql(s, c)
        mb = q("""SELECT refresh_tag, to_char(finished_at, 'HH24:MI:SS') run, events_ingested, events_per_sec
                  FROM ops.iot_microbatch_log WHERE events_sent > 0 ORDER BY finished_at""")
        val = q("""SELECT refresh_tag, sum(readings) readings, sum(dyn_temp_breaches) temp, sum(dyn_humidity_breaches) hum,
                          sum(shock_events) shock, sum(invalid_readings) invalid FROM ops.tcp_validation_log GROUP BY 1""")
        steps = q("SELECT step, refresh_tag, sum(duration_s) s FROM ops.transform_log WHERE step LIKE 'tcp_%' GROUP BY 1,2")
        tiers = q("SELECT query_id, tier, avg(exec_ms) ms FROM ops.query_log WHERE caller='tcp_benchmark' GROUP BY 1,2")
    fig, axes = plt.subplots(2, 2, figsize=(13, 7.4))
    ax = axes[0, 0]
    if len(mb):
        colors = [C[1] if t == "R1" else C[2] for t in mb.refresh_tag]
        ax.bar(range(len(mb)), mb.events_ingested, color=colors)
        ax.set_xticks(range(len(mb))); ax.set_xticklabels(mb.refresh_tag + " " + mb.run, rotation=60, fontsize=6.5)
    ax.set_title("Events per micro-batch run (orange = R1, green = R2)", fontsize=9.5, weight="bold")
    ax = axes[0, 1]
    v = val.set_index("refresh_tag").reindex(["BASE", "R1", "R2"])[["temp", "hum", "shock", "invalid"]]
    v.columns = ["temperature breaches", "humidity breaches", "shock events", "invalid / suspect"]
    v.plot.bar(ax=ax, color=C[:4], width=0.8, logy=True)
    ax.set_title("Dynamic range validation per refresh (log scale)", fontsize=9.5, weight="bold")
    ax.tick_params(axis="x", rotation=0); ax.legend(fontsize=7); ax.set_xlabel("")
    ax = axes[1, 0]
    pv = tiers.pivot(index="query_id", columns="tier", values="ms").reindex(
        columns=["oltp_staging", "star_schema", "hourly_aggregate", "lake_parquet_pruned"])
    pv.plot.bar(ax=ax, color=C[:4], width=0.8)
    ax.set_title("Query time by tier (ms)", fontsize=9.5, weight="bold")
    ax.legend(["Postgres staging", "TCP star schema", "Hourly exposure aggregate", "Parquet pruned"], fontsize=7, ncol=2)
    ax.tick_params(axis="x", rotation=0); ax.set_xlabel("")
    ax = axes[1, 1]
    sp = steps.pivot_table(index="step", columns="refresh_tag", values="s", aggfunc="sum").reindex(columns=["BASE", "R1", "R2"])
    sp.index = sp.index.str.replace("tcp_", "")
    sp.plot.barh(ax=ax, color=C[:3], width=0.8)
    ax.set_title("tcp_03 step duration per refresh (s)", fontsize=9.5, weight="bold"); ax.set_ylabel("")
    ax.tick_params(labelsize=7.5)
    fig.suptitle("Grafana 'TCP · 6 · Phase 3 Telemetry & Cold Chain' — panels rendered from the same SQL (ops schema)",
                 fontsize=10.5, weight="bold", y=1.0)
    fig.tight_layout()
    fig.savefig(FIG / "p3_de_panels.png", dpi=160, bbox_inches="tight"); plt.close(fig)


def refresh_kpis():
    with psycopg2.connect(PG_DSN) as c:
        k = pd.read_sql("SELECT refresh_tag, kpi_name, kpi_value FROM tcp_bi.tcp_kpi_history", c)
    pick = [("Sensor readings in mart", "Sensor readings", "{:,.0f}"), ("Reading partitions (months)", "Partitions", "{:.0f}"),
            ("Readings streamed by micro-batch", "Streamed readings", "{:,.0f}"),
            ("Temperature excursions (all history)", "Temp. excursions", "{:,.0f}"),
            ("Batches traced", "Batches traced", "{:,.0f}"), ("Batches to quarantine", "To quarantine", "{:,.0f}")]
    fig, axes = plt.subplots(1, 6, figsize=(12.5, 2.5))
    for ax, (kpi, title, fmt) in zip(axes, pick):
        d = k[k.kpi_name == kpi].set_index("refresh_tag").reindex(["BASE", "R1", "R2"]).kpi_value.fillna(0)
        bars = ax.bar(d.index, d.values, color=["#9DB3D9", "#2F5597", "#1F3864"])
        lo = d.min() * 0.95 if d.min() > 0 else 0
        ax.set_ylim(lo, d.max() * 1.05 if d.max() > 0 else 1)
        ax.set_title(title, fontsize=8.5); ax.set_yticks([]); ax.tick_params(labelsize=7.5)
        for bb, v in zip(bars, d.values):
            ax.text(bb.get_x() + bb.get_width() / 2, v, fmt.format(v), ha="center", va="bottom", fontsize=6.5)
    fig.suptitle("Cold-chain dashboards after each refresh: BASE → R1 → R2 (ops.tcp_kpi_snapshot)", fontsize=9.5,
                 weight="bold", y=1.05)
    fig.tight_layout()
    fig.savefig(FIG / "p3_refresh_kpis.png", dpi=170, bbox_inches="tight"); plt.close(fig)


if __name__ == "__main__":
    architecture()
    star()
    if "--static" not in sys.argv:
        de_panels()
        refresh_kpis()
    print("figures ok")
