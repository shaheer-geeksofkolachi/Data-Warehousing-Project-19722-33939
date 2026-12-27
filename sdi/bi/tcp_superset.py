"""Phase 3 BI dashboards as code (Apache Superset) on the tcp_bi serving schema.
    python -m sdi.bi.tcp_superset provision | warm [--no-log]"""
import sys
import json

from .superset import Superset, provision, warm as _warm, M, F, big, ts, catbar, table, raw_table, NUM, USD
from .inv_superset import heat
from .tcp_publish import TCP_SCHEMA

PCT = ".1%"
MKT = "10000 / -LN(NULLIF(SUM(arrhenius_sum),0) / NULLIF(SUM(valid_readings),0)) - 273.15"
DAILY = {"x_axis": "day_date", "time_grain_sqla": "P1D", "x_axis_time_format": "%Y-%m-%d"}
DATASETS = {
    "tcp_zone_daily": dict(dttm="month_date", desc="Warehouse zone x day thermal profile (from the hourly exposure table)",
        metrics=[M("mkt_c", MKT, ",.2f", "Mean kinetic temperature (C)"),
                 M("avg_temp", "SUM(avg_temp_c*valid_readings)/NULLIF(SUM(valid_readings),0)", ",.2f", "Average temperature (C)"),
                 M("max_temp", "MAX(max_temp_c)", ",.2f", "Max temperature (C)"),
                 M("minutes_out", "SUM(minutes_out_of_range)", NUM, "Minutes out of range"),
                 M("degree_minutes", "SUM(degree_minutes_excess)", ",.0f", "Degree-minutes outside range"),
                 M("breach_readings", "SUM(temp_breach_readings)", NUM, "Temperature breach readings"),
                 M("humidity_breaches", "SUM(humidity_breach_readings)", NUM, "Humidity breach readings"),
                 M("breach_rate", "SUM(temp_breach_readings)*1.0/NULLIF(SUM(valid_readings),0)", ".2%", "Breach rate"),
                 M("max_deviation", "MAX(max_deviation_c)", ",.2f", "Max deviation (C)"),
                 M("readings", "SUM(readings)", NUM, "Readings")]),
    "tcp_zone_hourly_recent": dict(dttm="event_hour_utc", desc="Zone x hour for the last 14 days of data",
        metrics=[M("max_temp", "MAX(max_temp_c)", ",.1f", "Max temperature (C)"),
                 M("max_deviation", "MAX(max_deviation_c)", ",.2f", "Max deviation (C)"),
                 M("minutes_out", "SUM(minutes_out_of_range)", NUM, "Minutes out of range")]),
    "tcp_transit_daily": dict(dttm="month_date", desc="In-transit telemetry per shipment x day",
        metrics=[M("mkt_c", MKT, ",.2f", "Transit MKT (C)"), M("shock_events", "SUM(shock_events)", NUM, "Shock events"),
                 M("max_shock", "MAX(max_shock_g)", ",.2f", "Max shock (G)"),
                 M("breach_readings", "SUM(temp_breach_readings)", NUM, "Temperature breach readings"),
                 M("max_temp", "MAX(max_temp_c)", ",.1f", "Max temperature (C)"),
                 M("shipments", "COUNT(DISTINCT shipment_id)", NUM, "Shipments monitored"),
                 M("readings", "SUM(readings)", NUM, "Readings")]),
    "tcp_excursions": dict(dttm="month_date", desc="Excursion register (temperature / humidity / shock) with exposed lots",
        metrics=[M("excursions", "COUNT(*)", NUM, "Excursions"),
                 M("critical", "SUM(CASE WHEN severity='Critical' THEN 1 ELSE 0 END)", NUM, "Critical excursions"),
                 M("minutes", "SUM(duration_minutes)", NUM, "Excursion minutes"),
                 M("exposed_value", "SUM(affected_value_usd)", USD, "Exposed stock value"),
                 M("exposed_lots", "SUM(affected_lots)", NUM, "Exposed lots"),
                 M("open_alerts", "SUM(CASE WHEN alert_status='Open' AND severity IN ('Critical','Major') THEN 1 ELSE 0 END)",
                   NUM, "Open alerts")]),
    "tcp_carrier_shipments": dict(dttm="month_date", desc="Shipment lines with carrier OTIF, freight cost and transit telemetry",
        metrics=[M("otif_pct", "AVG(otif_flag)", PCT, "OTIF"), M("on_time_pct", "AVG(on_time_flag)", PCT, "On time"),
                 M("in_full_pct", "AVG(in_full_flag)", PCT, "In full"),
                 M("cost_per_pack", "SUM(freight_cost_usd)/NULLIF(SUM(shipped_packs),0)", "$,.3f", "Freight cost per pack"),
                 M("cost_per_mile", "SUM(freight_cost_usd)/NULLIF(SUM(distance_miles),0)", "$,.2f", "Freight cost per mile"),
                 M("freight_cost", "SUM(freight_cost_usd)", USD, "Freight cost"),
                 M("lines", "COUNT(*)", NUM, "Shipment lines"),
                 M("shock_rate", "AVG(shock_shipment)", PCT, "Lines with shock events"),
                 M("damage_rate", "SUM(damaged_packs)*1.0/NULLIF(SUM(shipped_packs),0)", ".2%", "Damage rate"),
                 M("avg_transit_hours", "AVG(transit_hours)", ",.1f", "Avg transit hours"),
                 M("avg_delay", "AVG(delay_days)", ",.2f", "Avg delay (days)")]),
    "tcp_batch_integrity": dict(dttm="month_date", desc="Cold-chain integrity verdict per production batch",
        metrics=[M("batches", "COUNT(*)", NUM, "Batches"),
                 M("quarantine", "SUM(CASE WHEN release_decision='Quarantine' THEN 1 ELSE 0 END)", NUM, "To quarantine"),
                 M("investigate", "SUM(CASE WHEN release_decision='Investigate' THEN 1 ELSE 0 END)", NUM, "To investigate"),
                 M("compliant_pct", "AVG(CASE WHEN integrity_status='Compliant' THEN 1.0 ELSE 0 END)", PCT, "Compliant batches"),
                 M("avg_score", "AVG(integrity_score)", ",.1f", "Avg integrity score"),
                 M("value_on_hand", "SUM(value_on_hand_usd)", USD, "Value on hand"),
                 M("exposed_value", "SUM(exposed_value_usd)", USD, "Exposed value")]),
    "tcp_trace": dict(dttm=None, desc="Genealogy: production batch -> shipment -> warehouse lot",
        metrics=[M("lots", "COUNT(*)", NUM, "Lots")]),
    "tcp_latest_readings": dict(dttm=None, desc="Latest reading of every warehouse-zone logger",
        metrics=[M("loggers", "COUNT(*)", NUM, "Loggers"), M("in_breach", "SUM(temp_breach_flag)", NUM, "Loggers in breach")]),
    "tcp_refresh_history": dict(dttm="published_at", desc="One row per data refresh (latest TCP BI publish per tag)",
        metrics=[M("sensor_readings", "MAX(sensor_readings)", NUM, "Sensor readings")]),
    "tcp_kpi_history": dict(dttm=None, desc="Cold-chain KPIs snapshotted after every refresh",
        metrics=[M("kpi_value", "MAX(kpi_value)", ",.2f", "KPI value")]),
    "tcp_microbatch_runs": dict(dttm="finished_at", desc="Every micro-batch DAG run that streamed sensor events",
        metrics=[M("events", "SUM(events_sent)", NUM, "Events streamed"), M("runs", "COUNT(*)", NUM, "Micro-batch runs")]),
}

BANNER = raw_table("TCP · Data refresh status", "tcp_refresh_history",
                   ["refresh_tag", "data_as_of", "published_at", "sensor_readings", "reading_partitions", "devices",
                    "excursions", "batches"], "published_at", limit=3)
FILT = lambda ds, extra=(): [("Time range", "time", None), ("Warehouse", "warehouse_name", ds)] + list(extra)

DASHBOARDS = [
    dict(slug="tcp-1-excursions", title="TCP · 1 · Live Temperature & Humidity Excursion Heatmaps",
         story=("### How to read this dashboard\n"
                "**Question:** where and when did storage zones or in-transit vehicles leave the allowed range?\n\n"
                "* Every reading is validated against the limits of the **medicine on the shipment** or the **zone's "
                "storage condition** (2-8 C cold rooms, 15-25 C ambient).\n"
                "* **Minutes out of range** and **degree-minutes** measure the thermal dose; **MKT** (mean kinetic "
                "temperature) is the pharma standard for cumulative heat stress.\n"
                "* Consecutive breaches form an **excursion**: Critical if ≥ 2 C off or ≥ 2 h long; every Critical/"
                "Major excursion raises an alert.\n"
                "* Excursions happen in **every warehouse at a similar rate** (about 7-8 thousand minutes each): a "
                "systemic temperature-control problem, not one bad site. In transit the risk is **shock**, not "
                "temperature.\n\n"
                "**Action:** service the worst cold rooms, and move exposed lots to quarantine review (TCP-3)."),
         filters=FILT("tcp_zone_daily", [("Zone type", "zone_type", "tcp_zone_daily")]),
         rows=[
             [(BANNER, 12, 22)],
             [(big("Open alerts", "tcp_excursions", "open_alerts", "Critical/Major, last 7 days of data"), 2, 26),
              (big("Critical excursions", "tcp_excursions", "critical", "selected period"), 2, 26),
              (big("Minutes out of range", "tcp_zone_daily", "minutes_out", "storage zones, selected period"), 2, 26),
              (big("Cold-room MKT", "tcp_zone_daily", "mkt_c", "2-8 C zones", ",.2f",
                   filters=[F("storage_condition", "==", "2-8 C")]), 2, 26),
              (big("Breach rate", "tcp_zone_daily", "breach_rate", "of valid zone readings", ".2%"), 2, 26),
              (big("Loggers in breach now", "tcp_latest_readings", "in_breach", "latest reading per logger"), 2, 26)],
             [(heat("Excursion heatmap: storage zone x month (minutes out of range)", "tcp_zone_daily", "month_date",
                    "storage_zone_id", "minutes_out", ",.0f", "reds"), 8, 70),
              ("MARKDOWN", 4, 70)],
             [(ts("Live view: hourly max temperature in the cold rooms, last 14 days of data (allowed 2-8 C)",
                  "tcp_zone_hourly_recent", "echarts_timeseries_line", ["max_temp"], ["storage_zone_id"],
                  filters=[F("storage_condition", "==", "2-8 C")], fmt=",.1f",
                  extra={"x_axis": "event_hour_utc", "time_grain_sqla": "PT1H", "x_axis_time_format": "%m-%d %H:00",
                         "markerEnabled": False}), 12, 55)],
             [(ts("Cold-room MKT by month (2-8 C zones)", "tcp_zone_daily", "echarts_timeseries_line", ["mkt_c"],
                  ["storage_zone_id"], filters=[F("storage_condition", "==", "2-8 C")], fmt=",.1f"), 6, 50),
              (ts("Excursions per month by type", "tcp_excursions", "echarts_timeseries_bar", ["excursions"],
                  ["excursion_type"], extra={"stack": "Stack"}), 6, 50)],
             [(heat("In-transit shock events: carrier x month", "tcp_transit_daily", "month_date", "carrier_name",
                    "shock_events", ",.0f", "oranges"), 6, 50),
              (catbar("Excursion minutes by warehouse and severity", "tcp_excursions", "warehouse_name", ["minutes"],
                      ["severity"], stack=True, filters=[F("asset_type", "==", "WarehouseZone")],
                      extra={"legendType": "plain"}), 6, 50)],
             [(raw_table("Alert feed (latest Critical / Major excursions)", "tcp_excursions",
                         ["start_ts_utc", "severity", "excursion_type", "location", "warehouse_name", "duration_minutes",
                          "max_deviation_c", "affected_lots", "affected_value_usd", "alert_status"], "start_ts_utc",
                         limit=20, filters=[F("severity", "IN", ["Critical", "Major"])]), 12, 55)],
         ]),
    dict(slug="tcp-2-carriers", title="TCP · 2 · Carrier OTIF Delivery Performance & Freight Cost Efficiency",
         story=("### How to read this dashboard\n"
                "**Question:** which carriers deliver on time and in full, at what cost, and how gently?\n\n"
                "* **OTIF** = on time AND in full, per shipment line.\n"
                "* **Freight efficiency**: cost per pack and per mile, by carrier and transport mode "
                "(air vs refrigerated road vs road).\n"
                "* **Handling quality** comes from the in-transit loggers: share of shipments with shock events "
                "(> 2.5 G).\n\n"
                "**Action:** route cold-chain lanes to carriers that combine high OTIF with low shock rates; renegotiate "
                "where cost per pack is high and OTIF low."),
         filters=[("Time range", "time", None), ("Carrier", "carrier_name", "tcp_carrier_shipments"),
                  ("Transport mode", "transport_mode", "tcp_carrier_shipments"),
                  ("Warehouse", "warehouse_name", "tcp_carrier_shipments")],
         rows=[
             [(BANNER, 12, 22)],
             [(big("OTIF", "tcp_carrier_shipments", "otif_pct", "on time and in full", ".1%"), 2, 26),
              (big("On time", "tcp_carrier_shipments", "on_time_pct", "share of lines", ".1%"), 2, 26),
              (big("In full", "tcp_carrier_shipments", "in_full_pct", "share of lines", ".1%"), 2, 26),
              (big("Freight cost / pack", "tcp_carrier_shipments", "cost_per_pack", "USD", "$,.3f"), 2, 26),
              (big("Freight cost / mile", "tcp_carrier_shipments", "cost_per_mile", "USD", "$,.2f"), 2, 26),
              (big("Lines with shock events", "tcp_carrier_shipments", "shock_rate", "from in-transit loggers", ".1%"), 2, 26)],
             [(catbar("OTIF, on time and in full by carrier", "tcp_carrier_shipments", "carrier_name",
                      ["otif_pct", "on_time_pct", "in_full_pct"], fmt=".0%", sort_metric="otif_pct", asc=True,
                      extra={"legendType": "plain"}), 8, 55),
              ("MARKDOWN", 4, 55)],
             [(ts("OTIF by carrier (monthly)", "tcp_carrier_shipments", "echarts_timeseries_line", ["otif_pct"],
                  ["carrier_name"], fmt=".0%"), 6, 50),
              (catbar("Freight cost per pack by carrier and mode", "tcp_carrier_shipments", "carrier_name", ["cost_per_pack"],
                      ["transport_mode"], fmt="$,.2f", extra={"legendType": "plain"}), 6, 50)],
             [(heat("Shock rate: carrier x transport mode", "tcp_carrier_shipments", "transport_mode", "carrier_name",
                    "shock_rate", ".0%", "oranges"), 6, 45),
              (heat("OTIF: carrier x destination warehouse", "tcp_carrier_shipments", "warehouse_name", "carrier_name",
                    "otif_pct", ".0%", "blue_white_yellow"), 6, 45)],
             [(table("Carrier scorecard", "tcp_carrier_shipments", ["carrier_name"],
                     ["lines", "otif_pct", "on_time_pct", "in_full_pct", "cost_per_pack", "cost_per_mile", "avg_transit_hours",
                      "avg_delay", "shock_rate", "damage_rate"], limit=10, order="lines"), 12, 45)],
         ]),
    dict(slug="tcp-3-traceability", title="TCP · 3 · Batch Traceability, Cold-Chain Integrity & Refresh Tracker",
         story=("### How to read this dashboard\n"
                "**Question:** can every batch be traced end to end, and which batches must be quarantined?\n\n"
                "* Each production batch is traced **release → shipment(s) → in-transit logger → warehouse lots → "
                "zone loggers**.\n"
                "* **Integrity status**: Excursion in storage / Excursion in transit / Shock in transit / Compliant.\n"
                "* **Release decision**: Quarantine (any Critical exposure or ≥ 4 G shock), Investigate (any other "
                "exposure), Release.\n"
                "* The KPI table and refresh log show the mart and dashboards changing after BASE, R1 and R2; the "
                "micro-batch table shows the sensor stream arriving every 2 minutes.\n\n"
                "**Action:** hold the Quarantine batches' remaining stock and review the Investigate list with QA."),
         filters=[("Time range", "time", None), ("Therapeutic class", "therapeutic_class", "tcp_batch_integrity"),
                  ("Cold chain", "cold_chain_flag", "tcp_batch_integrity"),
                  ("Release decision", "release_decision", "tcp_batch_integrity")],
         rows=[
             [(BANNER, 12, 22)],
             [(big("Batches traced", "tcp_batch_integrity", "batches", "production batches"), 2, 26),
              (big("To quarantine", "tcp_batch_integrity", "quarantine", "critical exposure"), 2, 26),
              (big("To investigate", "tcp_batch_integrity", "investigate", "other exposure"), 2, 26),
              (big("Compliant", "tcp_batch_integrity", "compliant_pct", "share of batches", ".1%"), 2, 26),
              (big("Avg integrity score", "tcp_batch_integrity", "avg_score", "100 = no exposure", ",.1f"), 2, 26),
              (big("Exposed stock value", "tcp_batch_integrity", "exposed_value", "lots in excursion zones", "$,.0f"), 2, 26)],
             [(dict(name="Batches by integrity status", ds="tcp_batch_integrity", viz="pie",
                    fd={"groupby": ["integrity_status"], "metric": "batches", "donut": True, "show_labels": True,
                        "label_type": "key_percent", "labels_outside": True, "innerRadius": 40, "outerRadius": 75,
                        "show_legend": True, "legendOrientation": "top", "adhoc_filters": [], "row_limit": 100,
                        "sort_by_metric": True}), 4, 55),
              (catbar("Release decision by disease category", "tcp_batch_integrity", "disease_category",
                      ["batches"], ["release_decision"], stack=True, limit=60, extra={"legendType": "plain"}), 4, 55),
              ("MARKDOWN", 4, 55)],
             [(ts("Batches released per month by integrity status", "tcp_batch_integrity", "echarts_timeseries_bar",
                  ["batches"], ["integrity_status"], extra={"stack": "Stack"}), 12, 45)],
             [(raw_table("Quarantine / investigate list (lowest integrity score first)", "tcp_batch_integrity",
                         ["production_batch_id", "generic_name", "integrity_status", "release_decision", "integrity_score",
                          "storage_excursions", "transit_shock_events", "transit_mkt_c", "packs_on_hand", "value_on_hand_usd"],
                         "integrity_score", limit=20, asc=True,
                         filters=[F("release_decision", "IN", ["Quarantine", "Investigate"])]), 12, 55)],
             [(raw_table("Genealogy: batch → shipment → warehouse lot", "tcp_trace",
                         ["production_batch_id", "generic_name", "shipment_id", "carrier_name", "transport_mode",
                          "warehouse_lot_id", "warehouse_id", "lot_excursions", "release_decision"], "lot_excursions",
                         limit=20), 12, 50)],
             [(dict(name="Cold-chain KPIs after each refresh (BASE → R1 → R2)", ds="tcp_kpi_history", viz="pivot_table_v2",
                    fd={"groupbyRows": ["dashboard", "kpi_name"], "groupbyColumns": ["refresh_tag"], "metrics": ["kpi_value"],
                        "aggregateFunction": "Sum", "metricsLayout": "COLUMNS", "valueFormat": ",.2f", "rowOrder": "key_a_to_z",
                        "colOrder": "key_a_to_z", "adhoc_filters": [], "row_limit": 1000, "rowTotals": False,
                        "colTotals": False, "transposePivot": False, "combineMetric": False}), 12, 90)],
             [(raw_table("Micro-batch runs (sensor stream, every 2 minutes)", "tcp_microbatch_runs",
                         ["finished_at", "refresh_tag", "offset_from", "offset_to", "events_sent", "events_ingested",
                          "events_malformed", "remaining_events", "events_per_sec"], "finished_at", limit=10), 7, 45),
              (raw_table("TCP refresh log (one row per data refresh)", "tcp_refresh_history",
                         ["refresh_tag", "published_at", "data_as_of", "sensor_readings", "excursions", "batches", "publishes"],
                         "published_at", limit=10), 5, 45)],
         ]),
]


def provision_all():
    return provision(Superset(), datasets=DATASETS, dashboards=DASHBOARDS, schema=TCP_SCHEMA)


def warm(run_id=None, refresh_tag=None, log=True):
    return _warm(run_id, refresh_tag, log=log, dashboards=DASHBOARDS, caller="tcp_dashboard")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "provision"
    if cmd == "provision":
        print(json.dumps(provision_all(), indent=1, default=str))
    elif cmd == "warm":
        print(json.dumps(warm(log="--no-log" not in sys.argv), indent=1))
