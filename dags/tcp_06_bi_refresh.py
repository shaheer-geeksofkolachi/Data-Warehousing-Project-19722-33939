"""DAG tcp_06_bi_refresh - Phase 3 BI refresh (Apache Superset, schema tcp_bi).
publish_tcp_bi_mart   DuckDB TCP mart -> Postgres tcp_bi (built aside, swapped atomically); fact_sensor_reading is a
                      Postgres table PARTITIONED BY RANGE (event_ts_utc), one partition per month
snapshot_tcp_kpis     headline KPIs of the 3 cold-chain dashboards -> ops.tcp_kpi_snapshot (evidence per refresh)
sync_superset         dashboards as code (sdi/bi/tcp_superset.py): datasets, saved metrics, 40 charts, 3 dashboards
warm_tcp_dashboards   fetch every chart through Superset (live, no cache), timed -> ops.query_log (caller tcp_dashboard)
Triggered by tcp_03_telemetry_microbatch once a queued refresh is fully streamed, and by sdi_99_refresh_cycle."""
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.sensors.python import PythonSensor
from sdi_common import DEFAULT_ARGS, START, run_id_of, refresh_tag_of


def _superset_up():
    import requests
    from sdi.bi.superset import SUPERSET_URL
    try:
        return requests.get(f"{SUPERSET_URL}/health", timeout=5).status_code == 200
    except Exception:
        return False


@dag(dag_id="tcp_06_bi_refresh", start_date=START, schedule="@hourly", catchup=False, default_args=DEFAULT_ARGS,
     tags=["tcp", "phase3", "bi", "superset"], max_active_runs=1, doc_md=__doc__)
def tcp_06_bi_refresh():

    @task.short_circuit
    def publish_tcp_bi_mart():
        import duckdb
        from sdi.config import DUCKDB_PATH
        from sdi.db import mart_lock
        from sdi.bi.tcp_publish import publish
        if not DUCKDB_PATH.exists():
            return None
        with mart_lock():
            con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
            n = con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = 'fact_sensor_reading'").fetchone()[0]
            rows = con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0] if n else 0
            con.close()
        if not rows:
            return None                      # telemetry mart not built yet -> skip (no failure)
        ctx = get_current_context()
        return publish(run_id_of(ctx), refresh_tag_of(ctx))

    @task
    def snapshot_tcp_kpis(pub: dict):
        from sdi.bi.tcp_publish import snapshot_kpis
        return snapshot_kpis(run_id_of(get_current_context()), pub["refresh_tag"])

    wait_for_superset = PythonSensor(task_id="wait_for_superset", python_callable=_superset_up, poke_interval=15,
                                     timeout=600, mode="reschedule")

    @task
    def sync_superset():
        from sdi.bi.tcp_superset import provision_all
        return provision_all()

    @task
    def warm_tcp_dashboards(pub: dict):
        from sdi.bi.tcp_superset import warm
        r = warm(run_id_of(get_current_context()), pub["refresh_tag"])
        if r["failed"]:
            raise RuntimeError(f"cold-chain BI charts failed: {r['failed']}")
        return r

    pub = publish_tcp_bi_mart()
    kpis = snapshot_tcp_kpis(pub)
    synced = sync_superset()
    kpis >> wait_for_superset >> synced >> warm_tcp_dashboards(pub)


tcp_06_bi_refresh()
