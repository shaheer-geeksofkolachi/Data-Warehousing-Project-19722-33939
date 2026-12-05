"""DAG inv_04_query_layer - Phase 2 analytical query layer.
benchmark: 7 inventory business questions x 4 tiers (Postgres staging, DuckDB IER star schema, full Parquet scan,
partition-pruned Parquet read on snapshot_month), 3 repeats, result-equivalence check -> ops.query_log
(caller = inv_benchmark), shown on the Grafana query-layer dashboard. Fails if any tier disagrees."""
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from sdi_common import DEFAULT_ARGS, START, run_id_of, refresh_tag_of


@dag(dag_id="inv_04_query_layer", start_date=START, schedule="30 6 * * *", catchup=False, default_args=DEFAULT_ARGS,
     tags=["ier", "phase2", "query", "partitioning"], max_active_runs=1, doc_md=__doc__)
def inv_04_query_layer():

    @task
    def benchmark_inventory_queries():
        from sdi.query.inv_queries import benchmark
        ctx = get_current_context()
        r = benchmark(run_id_of(ctx), refresh_tag_of(ctx))
        bad = [k for k, ok in r.get("equivalence", {}).items() if not ok] + r.get("failed", [])
        if bad:
            raise RuntimeError(f"inventory query tiers disagree / failed: {bad}")
        return {"executions": r["executions"]}

    trigger_storage = TriggerDagRunOperator(task_id="trigger_storage_metrics", trigger_dag_id="sdi_05_storage_metrics",
                                            conf={"refresh_tag": "{{ dag_run.conf.get('refresh_tag') if dag_run.conf else None }}"},
                                            wait_for_completion=False)
    benchmark_inventory_queries() >> trigger_storage


inv_04_query_layer()
