"""Phase 2 figures -> Project.Phase.2/figures/:
p2_architecture.png, p2_star_schema.png, p2_de_*.png (data-engineering panels rendered from the SAME SQL as the Grafana
dashboard 'IER · 5 · Phase 2 Inventory Mart'), p2_refresh_kpis.png."""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
import pandas as pd
import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from sdi.config import PG_DSN

FIG = ROOT / "Project.Phase.2" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})
C = ["#2F5597", "#ED7D31", "#70AD47", "#FFC000", "#5B9BD5", "#A5A5A5"]


def box(ax, x, y, w, h, t, fc, fs=8, color="black", bold=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12", fc=fc, ec="#44546A", lw=1, zorder=2))
    ax.text(x + w / 2, y + h / 2, t, ha="center", va="center", fontsize=fs, zorder=3, color=color,
            weight="bold" if bold else "normal")


def arrow(ax, x1, y1, x2, y2):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle="-|>", color="#44546A", lw=1.2), zorder=1)


def architecture():
    fig, ax = plt.subplots(figsize=(12, 4.8))
    ax.set_xlim(0, 26); ax.set_ylim(0, 10); ax.axis("off")
    cols = [(0.2, "BRONZE", "02 manufacturing\n03 deliveries\n04 warehouse snapshots\n(generator → landing,\nfile-watcher)", "#E8EEF7"),
            (4.6, "SILVER", "Postgres staging\nvalidated, typed,\nappend-only\n(rejects schema)", "#FDF0DC"),
            (9.0, "GOLD", "DuckDB IER mart\nsnapshot fact (monthly\npartitions) + 2 accum.\nfacts + metrics agg\n+ Parquet partitions", "#E9E3F5"),
            (14.0, "SERVING", "Postgres inv_bi\nfact PARTITION BY\nRANGE(snapshot_date)\natomic swap · bi_reader", "#DCEFE3"),
            (19.0, "BI", "Superset: 4 dashboards\nstockout/overstock ·\nnear-expiry matrix ·\nFEFO · replenishment", "#FBE3E3")]
    for x, t, body, c in cols:
        ax.text(x + 2.1, 9.5, t, ha="center", fontsize=10, weight="bold", color="#1F3864")
        box(ax, x, 5.4, 4.3 if t != "BI" else 6.6, 3.6, body, c)
    for x in (4.5, 8.9, 13.9, 18.9):
        arrow(ax, x, 7.2, x + 0.12, 7.2)
    ax.text(13, 4.6, "Airflow (Phase 2 DAGs; conformed dims come from sdi_03_transform)", ha="center", fontsize=8.5, weight="bold")
    steps = [("inv_03 extract delta", "IER watermark,\nchanged months"), ("load dims + facts", "lot, zone, plant,\ncarrier; upserts"),
             ("load_snapshot_partition", ".expand(month):\n1 task / partition"), ("metrics + reconcile", "cover, risk, FEFO,\nexpiry; checks"),
             ("inv_04 / inv_06", "4-tier benchmark;\npublish + Superset")]
    for i, (t, d) in enumerate(steps):
        x = 0.4 + i * 5.2
        box(ax, x, 1.7, 4.4, 2.0, f"{t}\n{d}", "#2F5597", fs=7.6, color="white")
        if i < 4:
            arrow(ax, x + 4.4, 2.7, x + 5.2, 2.7)
    ax.text(13, 0.7, "Grafana 'IER · 5' + shared batch / storage / query dashboards read ops.* (loads, partitions, transform steps, "
                     "query tiers, Superset fetch times)", ha="center", fontsize=8, style="italic")
    fig.savefig(FIG / "p2_architecture.png", dpi=170, bbox_inches="tight"); plt.close(fig)


def star():
    fig, ax = plt.subplots(figsize=(12, 6.6))
    ax.set_xlim(0, 24); ax.set_ylim(0, 14); ax.axis("off")
    B = {}
    def b(key, x, y, w, h, t, c, fs=8, bold=False):
        box(ax, x, y, w, h, t, c, fs=fs, bold=bold)
        B[key] = (x + w / 2, y + h / 2)
    b("snap", 8.2, 5.0, 7.6, 3.0, "fact_inventory_snapshot\nperiodic snapshot · lot × day\npartitioned by snapshot month\n"
                                  "closing / available / picked / expired packs,\ndays_to_expiry, FEFO flag, value USD", "#F4B183", bold=True)
    b("prod", 0.3, 10.9, 6.8, 2.3, "fact_production_batch\naccumulating · order → release\nyield, lead time, cost", "#F8CBAD", bold=True)
    b("ship", 16.9, 10.9, 6.8, 2.3, "fact_shipment_line\naccumulating · dispatch → delivery\nOTIF, transit, damage", "#F8CBAD", bold=True)
    b("date", 9.3, 11.2, 5.4, 1.7, "dim_date (conformed,\nrole-playing)", "#BDD7EE")
    b("plant", 1.4, 8.2, 4.6, 1.2, "dim_plant", "#C5E0B4")
    b("carrier", 18.0, 8.2, 4.6, 1.2, "dim_carrier", "#C5E0B4")
    b("med", 0.6, 5.6, 5.0, 1.7, "dim_medicine\n(conformed, SCD2)", "#BDD7EE")
    b("wh", 18.4, 5.6, 5.0, 1.7, "dim_warehouse\n(conformed + capacity)", "#BDD7EE")
    b("lot", 0.6, 2.6, 4.6, 1.2, "dim_lot", "#C5E0B4")
    b("prof", 5.6, 2.4, 4.8, 1.7, "dim_inventory_profile\n(junk)", "#C5E0B4")
    b("zone", 18.4, 2.6, 4.6, 1.2, "dim_storage_zone", "#C5E0B4")
    b("agg", 11.2, 0.2, 7.2, 2.2, "agg_inventory_daily (metrics)\nwarehouse × medicine × day: days of cover,\nrisk band, strict FEFO, "
                                "30/60/90 exposure", "#FFE699", fs=7.6)
    for a, c in [("snap", "date"), ("snap", "med"), ("snap", "wh"), ("snap", "lot"), ("snap", "prof"), ("snap", "zone"),
                 ("snap", "agg"), ("prod", "date"), ("prod", "plant"), ("prod", "med"), ("ship", "date"), ("ship", "carrier"),
                 ("ship", "wh"), ("ship", "plant")]:
        (x1, y1), (x2, y2) = B[a], B[c]
        ax.plot([x1, x2], [y1, y2], color="#9F9F9F", lw=0.9, zorder=1)
    ax.text(12, 13.6, "IER mart — fact constellation sharing conformed dimensions (blue) with the Phase 1 SDI mart",
            ha="center", fontsize=10, weight="bold", color="#1F3864")
    fig.savefig(FIG / "p2_star_schema.png", dpi=170, bbox_inches="tight"); plt.close(fig)


def de_panels():
    with psycopg2.connect(PG_DSN) as c:
        q = lambda s: pd.read_sql(s, c)
        bl = q("""SELECT source_name || ' [' || refresh_tag || ']' AS f, avg(duration_s) s, sum(rows_loaded) n FROM ops.batch_load_log
                  WHERE source_name IN ('02_manufacturing_data','03_manufacturer_delivery_data','04_warehouse_data')
                  GROUP BY 1 ORDER BY 2""")
        parts = q("""SELECT partition_month, rows_loaded FROM (SELECT DISTINCT ON (partition_month) partition_month, rows_loaded
                     FROM ops.inv_partition_log ORDER BY partition_month, loaded_at DESC) x ORDER BY 1""")
        steps = q("""SELECT step, refresh_tag, sum(duration_s) s FROM ops.transform_log WHERE step LIKE 'ier_%' GROUP BY 1,2""")
        tiers = q("""SELECT query_id, tier, avg(exec_ms) ms FROM ops.query_log WHERE caller='inv_benchmark' GROUP BY 1,2""")
        bi = q("""SELECT left(widget_name, 48) w, avg(exec_ms) ms FROM ops.query_log WHERE caller='inv_dashboard' AND status='SUCCESS'
                  GROUP BY 1 ORDER BY 2 DESC LIMIT 12""")
    fig, axes = plt.subplots(2, 2, figsize=(13, 7.4))
    ax = axes[0, 0]
    ax.barh(bl.f.str.replace("_data", "").str.replace("manufacturer_delivery", "deliveries"), bl.s, color=C[0])
    ax.set_title("Batch load duration per Phase 2 file (s)", fontsize=9.5, weight="bold"); ax.tick_params(labelsize=7.5)
    ax = axes[0, 1]
    ax.bar(parts.partition_month, parts.rows_loaded, color=[C[1] if m >= "2026-01" else C[0] for m in parts.partition_month])
    ax.set_title("Rows per snapshot-month partition (orange = loaded by R1 / R2)", fontsize=9.5, weight="bold")
    ax.set_xticks(range(0, len(parts), 4)); ax.set_xticklabels(parts.partition_month[::4], rotation=45, fontsize=7)
    ax = axes[1, 0]
    pv = tiers.pivot(index="query_id", columns="tier", values="ms").reindex(
        columns=["oltp_staging", "star_schema", "lake_parquet_full", "lake_parquet_pruned"])
    pv.plot.bar(ax=ax, color=C[:4], width=0.8)
    ax.set_title("Query time by tier (ms) — staging vs star vs Parquet full vs partition-pruned", fontsize=9.5, weight="bold")
    ax.legend(["Postgres staging", "IER star schema", "Parquet full scan", "Parquet pruned"], fontsize=7, ncol=2)
    ax.tick_params(axis="x", rotation=0, labelsize=8); ax.set_xlabel("")
    ax = axes[1, 1]
    sp = steps.pivot_table(index="step", columns="refresh_tag", values="s", aggfunc="sum").reindex(columns=["BASE", "R1", "R2"])
    sp.index = sp.index.str.replace("ier_", "")
    sp.plot.barh(ax=ax, color=C[:3], width=0.8)
    ax.set_title("inv_03 transform step duration per refresh (s)", fontsize=9.5, weight="bold"); ax.tick_params(labelsize=7.5)
    ax.set_ylabel("")
    fig.suptitle("Grafana 'IER · 5 · Phase 2 Inventory Mart' — panels rendered from the same SQL (ops schema)", fontsize=10.5,
                 weight="bold", y=1.0)
    fig.tight_layout()
    fig.savefig(FIG / "p2_de_panels.png", dpi=160, bbox_inches="tight"); plt.close(fig)
    if len(bi):
        fig, ax = plt.subplots(figsize=(9, 4))
        ax.barh(bi.w[::-1], bi.ms[::-1], color=C[0]); ax.set_title("Slowest Phase 2 Superset charts (avg fetch ms)", fontsize=9.5, weight="bold")
        ax.tick_params(labelsize=7.5)
        fig.tight_layout(); fig.savefig(FIG / "p2_de_bi_fetch.png", dpi=160, bbox_inches="tight"); plt.close(fig)


def refresh_kpis():
    with psycopg2.connect(PG_DSN) as c:
        k = pd.read_sql("SELECT refresh_tag, kpi_name, kpi_value FROM inv_bi.inv_kpi_history", c)
    pick = [("Inventory snapshot rows in mart", "Snapshot rows", "{:,.0f}"), ("Snapshot partitions (months)", "Partitions", "{:.0f}"),
            ("Stock on hand value USD (latest day)", "Stock value now", "${:,.0f}"),
            ("Positions at high stockout risk (latest day)", "High-risk positions", "{:.0f}"),
            ("FEFO compliance % (strict, re-computed)", "Strict FEFO %", "{:.2f}%"),
            ("Production orders in mart", "Production orders", "{:,.0f}")]
    fig, axes = plt.subplots(1, 6, figsize=(12.5, 2.5))
    for ax, (kpi, title, fmt) in zip(axes, pick):
        dd = k[k.kpi_name == kpi].set_index("refresh_tag").reindex(["BASE", "R1", "R2"]).kpi_value
        bars = ax.bar(dd.index, dd.values, color=["#9DB3D9", "#2F5597", "#1F3864"])
        lo = dd.min() * 0.95 if dd.min() > 0 else 0
        ax.set_ylim(lo, dd.max() * 1.04 if dd.max() > 0 else 1)
        ax.set_title(title, fontsize=8.5); ax.set_yticks([]); ax.tick_params(labelsize=7.5)
        for b, v in zip(bars, dd.values):
            ax.text(b.get_x() + b.get_width() / 2, v, fmt.format(v), ha="center", va="bottom", fontsize=6.5)
    fig.suptitle("Inventory dashboards after each refresh: BASE → R1 → R2 (ops.inv_kpi_snapshot)", fontsize=9.5, weight="bold", y=1.05)
    fig.tight_layout()
    fig.savefig(FIG / "p2_refresh_kpis.png", dpi=170, bbox_inches="tight"); plt.close(fig)


if __name__ == "__main__":
    architecture()
    star()
    if "--static" not in sys.argv:
        de_panels()
        refresh_kpis()
    print("figures ok")
