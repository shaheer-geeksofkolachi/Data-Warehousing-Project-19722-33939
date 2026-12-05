"""DAG inv_06_bi_refresh - Phase 2 BI refresh (Apache Superset, schema inv_bi).
publish_inv_bi_mart   DuckDB IER mart -> Postgres inv_bi (built aside, swapped atomically); fact_inventory_snapshot is a
                      Postgres table PARTITIONED BY RANGE (snapshot_date), one partition per snapshot month
snapshot_inv_kpis     headline KPIs of the 4 inventory dashboards -> ops.inv_kpi_snapshot (evidence per refresh)
sync_superset         dashboards as code (sdi/bi/inv_superset.py): datasets, saved metrics, 46 charts, 4 dashboards
warm_inv_dashboards   fetch every chart through Superset (live, no cache), timed -> ops.query_log (caller inv_dashboard)
Triggered by inv_03_inventory_transform after every successful reconcile, and by sdi_99_refresh_cycle."""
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


@dag(dag_id="inv_06_bi_refresh", start_date=START, schedule="@hourly", catchup=False, default_args=DEFAULT_ARGS,
     tags=["ier", "phase2", "bi", "superset"], max_active_runs=1, doc_md=__doc__)
def inv_06_bi_refresh():

    @task.short_circuit
    def publish_inv_bi_mart():
        import duckdb
        from sdi.config import DUCKDB_PATH
        from sdi.db import mart_lock
        from sdi.bi.inv_publish import publish
        if not DUCKDB_PATH.exists():
            return None
        with mart_lock():
            con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
            n = con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = 'fact_inventory_snapshot'").fetchone()[0]
            rows = con.execute("SELECT count(*) FROM fact_inventory_snapshot").fetchone()[0] if n else 0
            con.close()
        if not rows:
            return None                      # inventory mart not built yet -> skip (no failure)
        ctx = get_current_context()
        return publish(run_id_of(ctx), refresh_tag_of(ctx))

    @task
    def snapshot_inv_kpis(pub: dict):
        from sdi.bi.inv_publish import snapshot_kpis
        return snapshot_kpis(run_id_of(get_current_context()), pub["refresh_tag"])

    wait_for_superset = PythonSensor(task_id="wait_for_superset", python_callable=_superset_up, poke_interval=15,
                                     timeout=600, mode="reschedule")

    @task
    def sync_superset():
        from sdi.bi.inv_superset import provision_all
        return provision_all()

    @task
    def warm_inv_dashboards(pub: dict):
        from sdi.bi.inv_superset import warm
        r = warm(run_id_of(get_current_context()), pub["refresh_tag"])
        if r["failed"]:
            raise RuntimeError(f"inventory BI charts failed: {r['failed']}")
        return r

    pub = publish_inv_bi_mart()
    kpis = snapshot_inv_kpis(pub)
    synced = sync_superset()
    kpis >> wait_for_superset >> synced >> warm_inv_dashboards(pub)


inv_06_bi_refresh()
