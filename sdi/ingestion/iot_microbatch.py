"""Phase 3 - high-frequency micro-batch streaming of IoT sensor logs.

The generator drops each refresh's sensor file into stream_queue/iot/. Every run of tcp_03_telemetry_microbatch
(scheduled every 2 minutes) sends the next slice of that queue to the ingestion API in event-time order, in
micro-batches of MICROBATCH events, up to MAX_EVENTS_PER_RUN per DAG run (or everything with drain=True).
A cursor in ops.iot_queue_cursor makes runs resumable; every run is logged to ops.iot_microbatch_log."""
import time
import shutil
import datetime as dt
from pathlib import Path

import pandas as pd
import requests

from ..config import INGEST_API_URL, STREAM_QUEUE_DIR, ARCHIVE_DIR, WORK_DIR
from ..db import pg_conn, pg_query

SOURCE = "07_iot_streaming_data"
IOT_QUEUE = STREAM_QUEUE_DIR / "iot"
MICROBATCH = 250
MAX_EVENTS_PER_RUN = 4000
DDL = """
CREATE TABLE IF NOT EXISTS ops.iot_queue_cursor (file_name TEXT PRIMARY KEY, total_events INT, sent_events INT DEFAULT 0,
                                                 first_seen TIMESTAMPTZ DEFAULT now(), completed_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS ops.iot_microbatch_log (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, refresh_tag TEXT, file_name TEXT, session_id TEXT, started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ, offset_from INT, offset_to INT, events_sent INT, events_ingested INT, events_malformed INT,
    events_duplicate INT, microbatches INT, remaining_events INT, event_ts_from TIMESTAMPTZ, event_ts_to TIMESTAMPTZ,
    seconds NUMERIC, events_per_sec NUMERIC);
"""


def ensure_ops():
    IOT_QUEUE.mkdir(parents=True, exist_ok=True)
    with pg_conn() as c, c.cursor() as cur:
        cur.execute(DDL)


def _events(path: Path) -> pd.DataFrame:
    cache = WORK_DIR / "iot_queue_cache" / (path.stem + ".parquet")
    if not cache.exists():
        cache.parent.mkdir(parents=True, exist_ok=True)
        df = pd.read_excel(path, dtype=str, engine="calamine")
        df = df.sort_values(["EventTimestampUTC", "SensorReadingID"], kind="stable").reset_index(drop=True)
        df.to_parquet(cache, index=False)
    return pd.read_parquet(cache)


def queued_events() -> int:
    ensure_ops()
    total = 0
    for p in sorted(IOT_QUEUE.glob("*.xlsx")):
        sent = pg_query("SELECT sent_events FROM ops.iot_queue_cursor WHERE file_name=%s", (p.name,))
        total += len(_events(p)) - (sent[0][0] if sent else 0)
    return total


def stream_microbatch(run_id: str, max_events: int = MAX_EVENTS_PER_RUN, drain: bool = False,
                      api: str = INGEST_API_URL) -> dict:
    """Send the next slice of queued sensor events. Returns what was sent and what is left."""
    ensure_ops()
    budget = None if drain else max_events
    http = requests.Session()
    out = {"events_sent": 0, "ingested": 0, "malformed": 0, "files": []}
    for p in sorted(IOT_QUEUE.glob("*.xlsx")):
        if budget is not None and budget <= 0:
            break
        df = _events(p)
        tag = p.name.split("_")[0]
        with pg_conn() as c, c.cursor() as cur:
            cur.execute("INSERT INTO ops.iot_queue_cursor (file_name, total_events) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                        (p.name, len(df)))
        off = pg_query("SELECT sent_events FROM ops.iot_queue_cursor WHERE file_name=%s", (p.name,))[0][0]
        end = len(df) if budget is None else min(len(df), off + budget)
        session = f"S-IOT-{tag}-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S%f}"
        started = dt.datetime.now(dt.timezone.utc)
        t0 = time.perf_counter()
        ing = bad = dup = nb = 0
        recs = df.iloc[off:end].astype(object).where(df.iloc[off:end].notna(), None).to_dict("records")
        for i in range(0, len(recs), MICROBATCH):
            chunk = recs[i:i + MICROBATCH]
            now = dt.datetime.now(dt.timezone.utc).isoformat()
            for r in chunk:
                r["_event_created_at"] = now
            resp = http.post(f"{api}/stream/{SOURCE}/events", json={"session_id": session, "refresh_tag": tag,
                                                                      "events": chunk}, timeout=120)
            resp.raise_for_status()
            o = resp.json()
            ing += o["ingested"]; bad += o["malformed"]; dup += o["duplicates"]; nb += 1
        secs = time.perf_counter() - t0
        sent = end - off
        if sent:
            http.post(f"{api}/stream/sessions/{session}/close",
                      json={"refresh_tag": tag, "source": SOURCE, "target_eps": 0, "start_ts": started.isoformat(),
                            "end_ts": dt.datetime.now(dt.timezone.utc).isoformat(), "events_sent": sent}, timeout=60)
        with pg_conn() as c, c.cursor() as cur:
            cur.execute("UPDATE ops.iot_queue_cursor SET sent_events=%s, completed_at = CASE WHEN %s >= total_events "
                        "THEN now() END WHERE file_name=%s", (end, end, p.name))
            cur.execute("""INSERT INTO ops.iot_microbatch_log (run_id, refresh_tag, file_name, session_id, started_at, finished_at,
                           offset_from, offset_to, events_sent, events_ingested, events_malformed, events_duplicate,
                           microbatches, remaining_events, event_ts_from, event_ts_to, seconds, events_per_sec)
                           VALUES (%s,%s,%s,%s,%s,now(),%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (run_id, tag, p.name, session, started, off, end, sent, ing, bad, dup, nb, len(df) - end,
                         df.EventTimestampUTC.iloc[off] if sent else None, df.EventTimestampUTC.iloc[end - 1] if sent else None,
                         round(secs, 3), round(sent / secs, 1) if secs > 0 and sent else 0))
        out["events_sent"] += sent; out["ingested"] += ing; out["malformed"] += bad
        out["files"].append({"file": p.name, "from": off, "to": end, "remaining": len(df) - end})
        if budget is not None:
            budget -= sent
        if end >= len(df):                                  # fully streamed -> archive the queue file
            target = ARCHIVE_DIR / tag / p.name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(p), target)
    out["remaining"] = queued_events()
    return out
