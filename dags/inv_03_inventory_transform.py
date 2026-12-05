"""DAG inv_03_inventory_transform - Phase 2: Inventory, Expiry & Replenishment (IER) data mart.
init_inventory_mart -> extract_inventory_delta (IER watermark, lists the snapshot months that changed)
  -> load_inventory_dimensions (plant, carrier, storage zone, lot, inventory-profile junk; enrich conformed dim_warehouse)
  -> load_production_batches / load_shipment_lines (accumulating snapshots, upsert)
  -> load_snapshot_partition.expand(month)  DAILY SNAPSHOT EXTRACTION: dynamic task mapping, one mapped task per
     snapshot-month partition (rebuilt from staging, swapped in one transaction, exported to Parquet)
  -> build_inventory_metrics (days of cover, stockout risk band, FEFO %, 30/60/90-day expiry exposure)
  -> reconcile_inventory (staging vs mart; watermark advances only on success)
  -> trigger inv_04 query layer + inv_06 BI refresh.
Triggered by sdi_03_transform after the conformed dimensions (dim_medicine ...) are refreshed, by sdi_99 and @hourly."""
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from sdi_common import DEFAULT_ARGS, START, run_id_of, refresh_tag_of

TAGS = ["ier", "phase2"]


@dag(dag_id="inv_03_inventory_transform", start_date=START, schedule="@hourly", catchup=False,
     default_args=DEFAULT_ARGS, tags=TAGS + ["transform", "dimensional-model"], max_active_runs=1, doc_md=__doc__)
def inv_03_inventory_transform():

    @task
    def init_inventory_mart():
        from sdi.warehouse.inventory import init_inventory_mart as f
        f()

    @task.short_circuit
    def extract_inventory_delta():
        from sdi.warehouse.inventory import extract_inventory_delta as f
        ctx = get_current_context()
        out = f(run_id_of(ctx), refresh_tag_of(ctx))
        return out if sum(out["rows"].values()) > 0 else None     # nothing new -> skip the rest

    @task
    def load_inventory_dimensions(_):
        from sdi.warehouse.inventory import load_inventory_dimensions as f
        return f(run_id_of(get_current_context()))

    @task
    def load_production_batches():
        from sdi.warehouse.inventory import load_production_batches as f
        return f(run_id_of(get_current_context()))

    @task
    def load_shipment_lines():
        from sdi.warehouse.inventory import load_shipment_lines as f
        return f(run_id_of(get_current_context()))

    @task
    def snapshot_months(delta: dict) -> list:
        return delta["months"]

    @task(max_active_tis_per_dagrun=1)     # DuckDB has one writer: partitions load one after another
    def load_snapshot_partition(month: str):
        from sdi.warehouse.inventory import load_snapshot_partition as f
        return f(run_id_of(get_current_context()), month)

    @task(trigger_rule="none_failed")
    def build_inventory_metrics():
        from sdi.warehouse.inventory import build_inventory_metrics as f
        return f(run_id_of(get_current_context()))

    @task
    def reconcile_inventory():
        from sdi.warehouse.inventory import reconcile_inventory as f
        return f(run_id_of(get_current_context()))

    conf = {"refresh_tag": "{{ dag_run.conf.get('refresh_tag') if dag_run.conf else None }}"}
    trigger_query = TriggerDagRunOperator(task_id="trigger_inv_query_layer", trigger_dag_id="inv_04_query_layer",
                                          conf=conf, wait_for_completion=False)
    trigger_bi = TriggerDagRunOperator(task_id="trigger_inv_bi_refresh", trigger_dag_id="inv_06_bi_refresh",
                                       conf=conf, wait_for_completion=False)

    delta = extract_inventory_delta()
    dims = load_inventory_dimensions(delta)
    months = snapshot_months(delta)
    parts = load_snapshot_partition.expand(month=months)
    init_inventory_mart() >> delta
    dims >> load_production_batches() >> load_shipment_lines() >> months
    parts >> build_inventory_metrics() >> reconcile_inventory() >> [trigger_query, trigger_bi]


inv_03_inventory_transform()
