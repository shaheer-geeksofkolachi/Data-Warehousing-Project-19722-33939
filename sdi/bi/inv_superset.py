"""Phase 2 BI dashboards as code (Apache Superset) on the inv_bi serving schema.
Reuses the provisioning / warm-up engine of sdi/bi/superset.py with its own datasets and dashboards.
    python -m sdi.bi.inv_superset provision | warm [--no-log]"""
import sys
import json

from .superset import (Superset, provision, warm as _warm, M, F, big, ts, catbar, table, raw_table, NUM, USD)
from .inv_publish import INV_SCHEMA

PCT = ".1%"
PER_DAY = "NULLIF(COUNT(DISTINCT snapshot_date),0)"
DATASETS = {
    "inv_daily": dict(dttm="month_date", desc="Warehouse x medicine x day with days of cover, risk band, FEFO, expiry exposure",
        metrics=[M("avg_stock_packs", f"SUM(closing_packs)*1.0/{PER_DAY}", NUM, "Avg daily stock (packs)"),
                 M("avg_available_packs", f"SUM(available_packs)*1.0/{PER_DAY}", NUM, "Avg daily available (packs)"),
                 M("avg_stock_value", f"SUM(closing_value_usd)*1.0/{PER_DAY}", USD, "Avg daily stock value"),
                 M("avg_daily_outflow", f"SUM(outflow_packs)*1.0/{PER_DAY}", NUM, "Avg daily outflow (packs)"),
                 M("avg_bin_capacity", f"SUM(bin_capacity_packs)*1.0/{PER_DAY}", NUM, "Avg bin capacity (packs)"),
                 M("bin_utilisation", "SUM(closing_packs)*1.0/NULLIF(SUM(bin_capacity_packs),0)", PCT, "Bin utilisation"),
                 M("position_days", "COUNT(*)", NUM, "Warehouse x medicine days"),
                 M("stockout_rate", "AVG(stockout_flag)", ".2%", "Stockout rate (share of position-days)"),
                 M("overstock_rate", "AVG(overstock_flag)", PCT, "Overstock rate"),
                 M("high_risk_rate", "AVG(CASE WHEN stock_risk_band IN ('High risk','Stockout') THEN 1.0 ELSE 0 END)", PCT,
                   "High-risk + stockout rate"),
                 M("median_days_of_cover", "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days_of_cover)", ",.1f",
                   "Median days of cover"),
                 M("strict_fefo_pct", "SUM(fefo_picked_packs)*1.0/NULLIF(SUM(picked_packs),0)", PCT, "FEFO % (strict)"),
                 M("wms_fefo_pct", "SUM(wms_fefo_picked_packs)*1.0/NULLIF(SUM(picked_packs),0)", PCT, "FEFO % (WMS)"),
                 M("expired_packs", "SUM(expired_packs)", NUM, "Expired packs written off"),
                 M("damaged_packs", "SUM(damaged_packs)", NUM, "Damaged packs"),
                 M("received_packs", "SUM(received_packs)", NUM, "Received packs")]),
    "inv_position_latest": dict(dttm=None, desc="Latest snapshot day: one row per warehouse x medicine position",
        metrics=[M("positions", "COUNT(*)", NUM, "Positions"),
                 M("stockouts", "SUM(CASE WHEN stock_risk_band='Stockout' THEN 1 ELSE 0 END)", NUM, "Stockouts"),
                 M("high_risk", "SUM(CASE WHEN stock_risk_band='High risk' THEN 1 ELSE 0 END)", NUM, "High risk"),
                 M("overstock", "SUM(CASE WHEN stock_risk_band='Overstock' THEN 1 ELSE 0 END)", NUM, "Overstock"),
                 M("stock_value", "SUM(closing_value_usd)", USD, "Stock value"),
                 M("available_packs", "SUM(available_packs)", NUM, "Available (packs)"),
                 M("median_cover", "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY days_of_cover)", ",.1f", "Median days of cover"),
                 M("bin_utilisation", "SUM(closing_packs)*1.0/NULLIF(SUM(bin_capacity_packs),0)", PCT, "Bin utilisation")]),
    "inv_expiry_monthly": dict(dttm="month_date", desc="Month-end stock by expiry bucket (lot grain at the last day of each month)",
        metrics=[M("value_usd", "SUM(value_usd)", USD, "Stock value"),
                 M("at_risk_90_value", "SUM(CASE WHEN bucket_order BETWEEN 1 AND 3 THEN value_usd ELSE 0 END)", USD,
                   "Value expiring within 90 days"),
                 M("packs", "SUM(packs)", NUM, "Packs"), M("lots", "SUM(lots)", NUM, "Lots")]),
    "inv_lots_at_risk": dict(dttm=None, desc="Latest day: every lot in stock with its remaining shelf life",
        metrics=[M("value_usd", "SUM(value_usd)", USD, "Stock value"), M("packs", "SUM(closing_packs)", NUM, "Packs"),
                 M("lots", "COUNT(*)", NUM, "Lots"),
                 M("lots_12m", "SUM(CASE WHEN days_to_expiry <= 365 THEN 1 ELSE 0 END)", NUM, "Lots expiring within 12 months"),
                 M("value_12m", "SUM(CASE WHEN days_to_expiry <= 365 THEN value_usd ELSE 0 END)", USD,
                   "Value expiring within 12 months"),
                 M("min_shelf_life", "MIN(days_to_expiry)", NUM, "Shortest remaining shelf life (days)")]),
    "inv_fefo_monthly": dict(dttm="month_date", desc="Picking discipline per warehouse x storage zone x month (WMS flags)",
        metrics=[M("wms_fefo_pct", "SUM(wms_fefo_packs)*1.0/NULLIF(SUM(picked_packs),0)", PCT, "FEFO % (WMS)"),
                 M("fefo_breaches", "SUM(wms_fefo_breaches)", NUM, "FEFO breaches (lot-days)"),
                 M("picked_packs", "SUM(picked_packs)", NUM, "Picked packs"),
                 M("picking_accuracy", "AVG(picking_accuracy_pct)/100.0", ".2%", "Picking accuracy"),
                 M("dock_to_stock_hours", "AVG(dock_to_stock_hours)", ",.1f", "Dock-to-stock hours"),
                 M("cycle_count_variance", "SUM(cycle_count_abs_variance)", NUM, "Cycle-count variance (packs)")]),
    "inv_fefo_strict_monthly": dict(dttm="month_date", desc="Strict FEFO (re-computed from lot expiry) vs WMS flag",
        metrics=[M("strict_fefo_pct", "SUM(fefo_picked_packs)*1.0/NULLIF(SUM(picked_packs),0)", PCT, "FEFO % (strict)"),
                 M("wms_fefo_pct", "SUM(wms_fefo_packs)*1.0/NULLIF(SUM(picked_packs),0)", PCT, "FEFO % (WMS)"),
                 M("fefo_gap_pct", "(SUM(wms_fefo_packs)-SUM(fefo_picked_packs))*1.0/NULLIF(SUM(picked_packs),0)", PCT,
                   "WMS over-statement"),
                 M("picked_packs", "SUM(picked_packs)", NUM, "Picked packs")]),
    "inv_production": dict(dttm="month_date", desc="Production batches (accumulating snapshot) by release month",
        metrics=[M("batches", "COUNT(*)", NUM, "Batches"), M("released_packs", "SUM(released_packs)", NUM, "Released packs"),
                 M("yield_pct", "SUM(released_packs)*1.0/NULLIF(SUM(actual_packs),0)", PCT, "Release yield"),
                 M("order_to_release", "AVG(order_to_release_days)", ",.1f", "Order-to-release days"),
                 M("avg_delay", "AVG(delay_days)", ",.1f", "Avg delay (days)"),
                 M("deviation_rate", "AVG(deviation_flag)", PCT, "Deviation rate")]),
    "inv_shipments": dict(dttm="month_date", desc="Plant -> warehouse shipment lines by delivery month",
        metrics=[M("otif_pct", "AVG(otif_flag)", PCT, "OTIF"), M("on_time_pct", "AVG(on_time_flag)", PCT, "On time"),
                 M("in_full_pct", "AVG(in_full_flag)", PCT, "In full"),
                 M("received_packs", "SUM(received_packs)", NUM, "Received packs"),
                 M("lines", "COUNT(*)", NUM, "Shipment lines"),
                 M("avg_transit_hours", "AVG(transit_hours)", ",.1f", "Avg transit hours"),
                 M("damage_rate", "SUM(damaged_packs)*1.0/NULLIF(SUM(shipped_packs),0)", ".2%", "Damage rate"),
                 M("excursion_rate", "AVG(temperature_excursion)", ".2%", "Temperature excursion rate")]),
    "inv_refresh_history": dict(dttm="published_at", desc="One row per data refresh (latest inventory BI publish per tag)",
        metrics=[M("snapshot_rows", "MAX(snapshot_rows)", NUM, "Snapshot rows")]),
    "inv_kpi_history": dict(dttm=None, desc="Inventory headline KPIs snapshotted after every refresh",
        metrics=[M("kpi_value", "MAX(kpi_value)", ",.2f", "KPI value")]),
    "inv_partitions": dict(dttm=None, desc="Postgres partitions of fact_inventory_snapshot (one per snapshot month)",
        metrics=[M("partitions", "COUNT(*)", NUM, "Partitions"), M("mb", "SUM(bytes)/1048576.0", ",.2f", "Size (MB)")]),
}

BANNER = raw_table("IER · Data refresh status", "inv_refresh_history",
                   ["refresh_tag", "data_as_of", "published_at", "snapshot_rows", "snapshot_partitions", "lots",
                    "production_orders", "shipment_lines"], "published_at", limit=3)
RISK = ["Stockout", "High risk"]


def heat(name, ds, x, y, metric, fmt, scheme="oranges", filters=()):
    return dict(name=name, ds=ds, viz="heatmap_v2", fd={
        "x_axis": x, "groupby": y, "metric": metric, "adhoc_filters": list(filters), "row_limit": 10000, "sort_x_axis": "alpha_asc",
        "sort_y_axis": "alpha_asc", "normalize_across": "heatmap", "linear_color_scheme": scheme, "show_values": True,
        "show_legend": True, "y_axis_format": fmt, "left_margin": "auto", "bottom_margin": "auto", "value_bounds": [None, None]})


FILTERS = lambda ds: [("Time range", "time", None), ("Region", "region", ds), ("Warehouse", "warehouse_name", ds),
                      ("Therapeutic class", "therapeutic_class", ds), ("Cold chain", "cold_chain_flag", ds)]

DASHBOARDS = [
    dict(slug="ier-inv-1-stock", title="IER · INV-1 · Regional Warehouse Stockout vs Overstock Monitor",
         story=("### How to read this dashboard\n"
                "**Question:** which warehouse x medicine positions are about to run out, and where is cash tied up in "
                "excess stock?\n\n"
                "* **Days of cover** = available packs / average daily outflow (last 28 days).\n"
                "* **Reorder point** = manufacturing lead time + plant-to-warehouse transit days. Cover below it = "
                "**High risk**; below reorder point + safety stock = **Medium**; over 180 days or above bin capacity = "
                "**Overstock**; no available stock = **Stockout**.\n"
                "* About a fifth of position-days are high risk while almost a third are overstocked: stock sits in "
                "the wrong places rather than being short overall.\n\n"
                "**Action:** rebalance from overstocked to high-risk warehouses before triggering new production. "
                "Each refresh adds a month of daily snapshots."),
         filters=FILTERS("inv_daily"),
         rows=[
             [(BANNER, 12, 22)],
             [(big("Stockouts now", "inv_position_latest", "stockouts", "positions with no available stock"), 2, 26),
              (big("High risk now", "inv_position_latest", "high_risk", "cover below reorder point"), 2, 26),
              (big("Overstocked now", "inv_position_latest", "overstock", ">180 days cover or > bin capacity"), 2, 26),
              (big("Median days of cover", "inv_position_latest", "median_cover", "latest snapshot day", ",.1f"), 2, 26),
              (big("Stock value now", "inv_position_latest", "stock_value", "closing packs x wholesale price", "$,.0f"), 2, 26),
              (big("Stockout rate (history)", "inv_daily", "stockout_rate", "share of position-days", ".2%"), 2, 26)],
             [(catbar("Current risk band by warehouse (positions)", "inv_position_latest", "warehouse_name", ["positions"],
                      ["stock_risk_band"], stack=True, extra={"legendType": "plain"}), 7, 55),
              ("MARKDOWN", 5, 55)],
             [(ts("Risk-band mix over time (share of position-days)", "inv_daily", "echarts_timeseries_bar",
                  ["position_days"], ["stock_risk_band"], extra={"stack": "Stack", "contributionMode": "row",
                                                                 "y_axis_format": ".0%"}), 7, 55),
              (ts("Stockout rate by month", "inv_daily", "echarts_timeseries_line", ["stockout_rate", "high_risk_rate"],
                  fmt=".1%"), 5, 55)],
             [(ts("Average daily stock vs bin capacity by warehouse", "inv_daily", "echarts_timeseries_line",
                  ["bin_utilisation"], ["warehouse_name"], fmt=".0%"), 6, 55),
              (heat("Median days of cover: warehouse x disease category", "inv_daily", "disease_category",
                    "warehouse_name", "median_days_of_cover", ",.0f", "blue_white_yellow"), 6, 55)],
             [(raw_table("Positions to act on now (stockout / high risk, lowest cover first)", "inv_position_latest",
                         ["warehouse_name", "generic_name", "therapeutic_class", "available_packs", "avg_daily_outflow",
                          "days_of_cover", "reorder_point_days", "stock_risk_band"], "days_of_cover", limit=25,
                         filters=[F("stock_risk_band", "IN", RISK)], asc=True), 7, 60),
              (table("Most overstocked positions (value tied up)", "inv_position_latest", ["warehouse_name", "generic_name"],
                     ["stock_value", "median_cover"], filters=[F("stock_risk_band", "==", "Overstock")], limit=15,
                     order="stock_value"), 5, 60)],
         ]),
    dict(slug="ier-inv-2-expiry", title="IER · INV-2 · Near-Expiry Risk Matrix (30 / 60 / 90 days)",
         story=("### How to read this dashboard\n"
                "**Question:** how much stock will expire before it is sold, where, and for how much money?\n\n"
                "* Lots are bucketed by **days of remaining shelf life** at each month-end: expired, 0-30, 31-60, "
                "61-90, 91-180, >180 days.\n"
                "* **At-risk value** = closing packs x wholesale price of the lots inside the bucket.\n"
                "* The matrix shows which **warehouses** and **therapeutic classes** carry the short-dated stock; the "
                "trend shows exposure building up in late 2025 and being cleared (sold or written off) in the refresh "
                "months.\n\n"
                "**Action:** move 31-90-day lots to the fastest-selling warehouse or channel first; push 0-30-day lots "
                "into promotions or hospital use before they become write-offs."),
         filters=FILTERS("inv_expiry_monthly"),
         rows=[
             [(BANNER, 12, 22)],
             [(big("Value expiring ≤ 90 days (filtered months)", "inv_expiry_monthly", "at_risk_90_value",
                   "month-end exposure, summed", "$,.0f"), 3, 26),
              (big("Shortest shelf life in stock now", "inv_lots_at_risk", "min_shelf_life", "days, latest snapshot day"), 3, 26),
              (big("Value expiring within 12 months now", "inv_lots_at_risk", "value_12m", "latest snapshot day", "$,.0f"), 3, 26),
              (big("Expired packs written off", "inv_daily", "expired_packs", "all history (filterable)"), 3, 26)],
             [(heat("Near-expiry risk matrix: warehouse x expiry bucket (month-end value, ≤ 180 days)", "inv_expiry_monthly",
                    "expiry_bucket", "warehouse_name", "value_usd", "$,.0f", "reds", filters=[F("bucket_order", "<=", 4)]), 7, 60),
              ("MARKDOWN", 5, 60)],
             [(ts("At-risk value by expiry bucket (month-end)", "inv_expiry_monthly", "echarts_timeseries_bar", ["value_usd"],
                  ["expiry_bucket"], filters=[F("bucket_order", "<=", 3)], fmt="$,.0f",
                  extra={"stack": "Stack"}), 7, 55),
              (ts("Expired packs written off per month", "inv_daily", "echarts_timeseries_bar", ["expired_packs"]), 5, 55)],
             [(heat("At-risk value (≤ 90 days): disease category x warehouse", "inv_expiry_monthly", "warehouse_name",
                    "disease_category", "at_risk_90_value", "$,.0f", "reds"), 7, 60),
              (dict(name="Month-end stock by shelf-life bucket (value share)", ds="inv_expiry_monthly", viz="pie",
                    fd={"groupby": ["expiry_bucket"], "metric": "value_usd", "donut": True, "show_labels": True,
                        "label_type": "key_percent", "labels_outside": True, "number_format": "$,.0f", "innerRadius": 40,
                        "outerRadius": 75, "show_legend": True, "legendOrientation": "top", "adhoc_filters": [],
                        "row_limit": 100, "sort_by_metric": True}), 5, 60)],
             [(raw_table("Shortest-dated lots in stock now (sell / move these first)", "inv_lots_at_risk",
                         ["warehouse_name", "generic_name", "warehouse_lot_id", "batch_expiry_date", "days_to_expiry",
                          "expiry_bucket", "closing_packs", "value_usd", "zone_type"], "days_to_expiry", limit=20,
                         asc=True), 12, 50)],
         ]),
    dict(slug="ier-inv-3-fefo", title="IER · INV-3 · FEFO (First-Expired, First-Out) Compliance per Warehouse",
         story=("### How to read this dashboard\n"
                "**Question:** do warehouses pick the earliest-expiring lot first?\n\n"
                "* **FEFO % (WMS)** = share of picked packs the warehouse system flags as FEFO-compliant.\n"
                "* **FEFO % (strict)** is re-computed by the pipeline: a pick counts only if it came from the "
                "earliest-expiring lot that was available that day.\n"
                "* The WMS reports ~96% everywhere, but the strict check is far lower and differs by warehouse — "
                "the **cold-chain hub** is the weakest. Non-FEFO picks leave older lots behind to expire.\n\n"
                "**Action:** audit pick-path rules in the lowest-scoring warehouses and zones; fix the WMS flag so it "
                "measures what matters."),
         filters=FILTERS("inv_fefo_monthly"),
         rows=[
             [(BANNER, 12, 22)],
             [(big("FEFO % (WMS-reported)", "inv_fefo_strict_monthly", "wms_fefo_pct", "picked packs flagged FEFO", ".1%"), 3, 26),
              (big("FEFO % (strict)", "inv_fefo_strict_monthly", "strict_fefo_pct", "picked from earliest-expiry lot", ".1%"), 3, 26),
              (big("WMS over-statement", "inv_fefo_strict_monthly", "fefo_gap_pct", "WMS − strict", ".1%"), 3, 26),
              (big("Picking accuracy", "inv_fefo_monthly", "picking_accuracy", "average", ".2%"), 3, 26)],
             [(catbar("FEFO compliance per warehouse: strict vs WMS", "inv_fefo_strict_monthly", "warehouse_name",
                      ["strict_fefo_pct", "wms_fefo_pct"], fmt=".0%", sort_metric="strict_fefo_pct", asc=True,
                      extra={"legendType": "plain"}), 7, 55),
              ("MARKDOWN", 5, 55)],
             [(ts("Strict FEFO % by warehouse over time", "inv_fefo_strict_monthly", "echarts_timeseries_line",
                  ["strict_fefo_pct"], ["warehouse_name"], fmt=".0%"), 7, 55),
              (catbar("FEFO % (WMS) by zone type", "inv_fefo_monthly", "zone_type", ["wms_fefo_pct", "picking_accuracy"],
                      fmt=".1%", extra={"legendType": "plain"}), 5, 55)],
             [(heat("FEFO breaches (WMS): warehouse x disease category", "inv_fefo_monthly", "disease_category",
                    "warehouse_name", "fefo_breaches", ",.0f", "reds"), 7, 60),
              (table("Storage zones with most FEFO breaches", "inv_fefo_monthly", ["warehouse_name", "storage_zone_id"],
                     ["fefo_breaches", "wms_fefo_pct", "picked_packs"], limit=12, order="fefo_breaches"), 5, 60)],
             [(ts("Dock-to-stock hours by warehouse", "inv_fefo_monthly", "echarts_timeseries_line",
                  ["dock_to_stock_hours"], ["warehouse_name"], fmt=",.1f"), 12, 45)],
         ]),
    dict(slug="ier-inv-4-replenishment", title="IER · INV-4 · Replenishment Pipeline & Refresh Tracker",
         story=("### How to read this dashboard\n"
                "**Question:** is replenishment fast and reliable enough to keep warehouses stocked, and did the data "
                "refresh?\n\n"
                "* **Production:** batches released per month, yield, and order-to-release lead time per plant.\n"
                "* **Shipments:** On-Time-In-Full (OTIF) by carrier and transit time per warehouse — late or short "
                "deliveries push positions into the high-risk band on INV-1.\n"
                "* The **KPI table** and **refresh log** show the warehouse and every dashboard changing after BASE, "
                "R1 and R2; the **partition table** shows one Postgres partition per snapshot month.\n\n"
                "**Action:** tighten SLAs with the carriers with lowest OTIF; plan production with the measured "
                "order-to-release time, not the planned one."),
         filters=[("Time range", "time", None), ("Warehouse", "warehouse_name", "inv_shipments"),
                  ("Plant", "plant_name", "inv_production"), ("Therapeutic class", "therapeutic_class", "inv_production")],
         rows=[
             [(BANNER, 12, 22)],
             [(big("Shipment OTIF", "inv_shipments", "otif_pct", "on time and in full", ".1%"), 3, 26),
              (big("Release yield", "inv_production", "yield_pct", "released / produced", ".1%"), 3, 26),
              (big("Order-to-release days", "inv_production", "order_to_release", "actual plant lead time", ",.1f"), 3, 26),
              (big("Temperature excursions", "inv_shipments", "excursion_rate", "share of shipment lines", ".2%"), 3, 26)],
             [(ts("Released packs per month by plant", "inv_production", "echarts_timeseries_bar", ["released_packs"],
                  ["plant_name"], extra={"stack": "Stack"}), 7, 55),
              ("MARKDOWN", 5, 55)],
             [(ts("OTIF by carrier (monthly)", "inv_shipments", "echarts_timeseries_line", ["otif_pct"], ["carrier_name"],
                  fmt=".0%"), 6, 50),
              (catbar("Average transit hours by warehouse", "inv_shipments", "warehouse_name",
                      ["avg_transit_hours"], sort_metric="avg_transit_hours", asc=False), 6, 50)],
             [(table("Plant performance", "inv_production", ["plant_name"],
                     ["batches", "released_packs", "yield_pct", "order_to_release", "avg_delay", "deviation_rate"],
                     limit=10, order="released_packs"), 6, 45),
              (table("Delivery exceptions", "inv_shipments", ["delivery_exception_reason"], ["lines", "otif_pct"],
                     limit=10, order="lines"), 6, 45)],
             [(dict(name="Inventory KPIs after each refresh (BASE → R1 → R2)", ds="inv_kpi_history", viz="pivot_table_v2",
                    fd={"groupbyRows": ["dashboard", "kpi_name"], "groupbyColumns": ["refresh_tag"], "metrics": ["kpi_value"],
                        "aggregateFunction": "Sum", "metricsLayout": "COLUMNS", "valueFormat": ",.2f", "rowOrder": "key_a_to_z",
                        "colOrder": "key_a_to_z", "adhoc_filters": [], "row_limit": 1000, "rowTotals": False,
                        "colTotals": False, "transposePivot": False, "combineMetric": False}), 12, 95)],
             [(raw_table("Snapshot fact partitions in the serving layer (one per month)", "inv_partitions",
                         ["partition_name", "bounds", "est_rows", "bytes"], "partition_name", limit=6), 6, 45),
              (raw_table("Inventory refresh log (one row per data refresh)", "inv_refresh_history",
                         ["refresh_tag", "published_at", "data_as_of", "snapshot_rows", "lots", "rows_published",
                          "publishes"], "published_at", limit=10), 6, 45)],
         ]),
]


def provision_all():
    return provision(Superset(), datasets=DATASETS, dashboards=DASHBOARDS, schema=INV_SCHEMA)


def warm(run_id=None, refresh_tag=None, log=True):
    return _warm(run_id, refresh_tag, log=log, dashboards=DASHBOARDS, caller="inv_dashboard")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "provision"
    if cmd == "provision":
        print(json.dumps(provision_all(), indent=1, default=str))
    elif cmd == "warm":
        print(json.dumps(warm(log="--no-log" not in sys.argv), indent=1))
