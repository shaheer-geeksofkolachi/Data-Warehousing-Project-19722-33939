"""DAG tcp_04_query_layer - Phase 3 cold-chain query layer.
benchmark: 6 cold-chain questions x 4 tiers (Postgres staging, DuckDB TCP star schema, hourly thermal-exposure aggregate,
partition-pruned Parquet read on event_month), 3 repeats, result-equivalence check -> ops.query_log
(caller = tcp_benchmark), shown on the Grafana Phase 3 dashboard. Fails if any tier disagrees."""
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from sdi_common import DEFAULT_ARGS, START, run_id_of, refresh_tag_of


@dag(dag_id="tcp_04_query_layer", start_date=START, schedule="45 6 * * *", catchup=False, default_args=DEFAULT_ARGS,
     tags=["tcp", "phase3", "query", "partitioning"], max_active_runs=1, doc_md=__doc__)
def tcp_04_query_layer():

    @task
    def benchmark_cold_chain_queries():
        from sdi.query.tcp_queries import benchmark
        ctx = get_current_context()
        r = benchmark(run_id_of(ctx), refresh_tag_of(ctx))
        bad = [k for k, ok in r.get("equivalence", {}).items() if not ok] + r.get("failed", [])
        if bad:
            raise RuntimeError(f"cold-chain query tiers disagree / failed: {bad}")
        return {"executions": r["executions"]}

    trigger_storage = TriggerDagRunOperator(task_id="trigger_storage_metrics", trigger_dag_id="sdi_05_storage_metrics",
                                            conf={"refresh_tag": "{{ dag_run.conf.get('refresh_tag') if dag_run.conf else None }}"},
                                            wait_for_completion=False)
    benchmark_cold_chain_queries() >> trigger_storage


tcp_04_query_layer()
