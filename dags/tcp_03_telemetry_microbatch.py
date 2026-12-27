"""DAG tcp_03_telemetry_microbatch - Phase 3: End-to-End Traceability & Cold Chain Performance (TCP) mart.

High-frequency micro-batch DAG (every 2 minutes):
  stream_sensor_microbatch   next slice of queued IoT sensor logs (stream_queue/iot/) -> ingestion API -> staging
                             (micro-batches of 250 events, up to 4,000 per run; conf {"drain": true} sends everything)
  extract_telemetry_delta    staging readings above the TCP watermark (skips the rest of the run when nothing is new)
  load_telemetry_dimensions  dim_device, dim_vehicle (+ IoT-only zones into the conformed dim_storage_zone)
  validate_sensor_ranges     dynamic range validation against the medicine's / zone's allowed limits
  load_sensor_readings       fact_sensor_reading + Parquet partition per event month touched
  build_thermal_exposure     hourly thermal exposure (minutes out of range, degree-minutes, MKT) for touched hours
  detect_excursions          excursion episodes + exposed lots; Critical / Major excursions raise alerts (ops.tcp_alerts)
  build_batch_integrity      end-to-end trace per production batch with a release decision
  reconcile_telemetry        staging vs mart; watermark advances only on success
  queue_drained -> trigger tcp_04 query layer + tcp_06 BI refresh (only once the queued refresh is fully streamed)
Runs after sdi_03 / inv_03 (conformed dims, shipments, lots); triggered by sdi_99 with drain=true."""
from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from sdi_common import DEFAULT_ARGS, START, run_id_of, refresh_tag_of

ARGS = {**DEFAULT_ARGS, "retries": 1}


@dag(dag_id="tcp_03_telemetry_microbatch", start_date=START, schedule="*/2 * * * *", catchup=False,
     default_args=ARGS, tags=["tcp", "phase3", "streaming", "micro-batch"], max_active_runs=1, doc_md=__doc__)
def tcp_03_telemetry_microbatch():

    @task
    def stream_sensor_microbatch():
        from sdi.ingestion.iot_microbatch import stream_microbatch, queued_events
        ctx = get_current_context()
        drain = bool((ctx["dag_run"].conf or {}).get("drain"))
        if queued_events() == 0:
            return {"events_sent": 0, "remaining": 0}
        return stream_microbatch(run_id_of(ctx), drain=drain)

    @task
    def init_telemetry_mart():
        from sdi.warehouse.telemetry import init_telemetry_mart as f
        f()

    @task.short_circuit
    def extract_telemetry_delta():
        from sdi.warehouse.telemetry import extract_telemetry_delta as f
        ctx = get_current_context()
        out = f(run_id_of(ctx), refresh_tag_of(ctx))
        return out if out["rows"] > 0 else None

    def step(name):
        @task(task_id=name)
        def _t():
            import importlib
            fn = getattr(importlib.import_module("sdi.warehouse.telemetry"), name)
            return fn(run_id_of(get_current_context()))
        return _t()

    @task.short_circuit
    def queue_drained(stream: dict):
        return stream.get("remaining", 0) == 0

    conf = {"refresh_tag": "{{ dag_run.conf.get('refresh_tag') if dag_run.conf else None }}"}
    trigger_query = TriggerDagRunOperator(task_id="trigger_tcp_query_layer", trigger_dag_id="tcp_04_query_layer",
                                          conf=conf, wait_for_completion=False)
    trigger_bi = TriggerDagRunOperator(task_id="trigger_tcp_bi_refresh", trigger_dag_id="tcp_06_bi_refresh",
                                       conf=conf, wait_for_completion=False)

    stream = stream_sensor_microbatch()
    init = init_telemetry_mart()
    delta = extract_telemetry_delta()
    dims, val, load, hourly, exc, batch, rec = (step("load_telemetry_dimensions"), step("validate_sensor_ranges"),
                                                step("load_sensor_readings"), step("build_thermal_exposure"),
                                                step("detect_excursions"), step("build_batch_integrity"),
                                                step("reconcile_telemetry"))
    stream >> init >> delta >> dims >> val >> load >> hourly >> exc >> batch >> rec
    rec >> queue_drained(stream) >> [trigger_query, trigger_bi]


tcp_03_telemetry_microbatch()
