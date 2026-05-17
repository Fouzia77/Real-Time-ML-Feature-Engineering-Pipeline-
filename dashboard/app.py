"""
Observability dashboard: consumes feature-store + pipeline-metrics Kafka topics,
streams updates over SSE, polls Flink REST for watermark-oriented metrics.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

UTC = timezone.utc

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_FEATURES = os.environ.get("TOPIC_FEATURE_STORE", "feature-store")
TOPIC_METRICS = os.environ.get("TOPIC_PIPELINE_METRICS", "pipeline-metrics")
FLINK_HOST = os.environ.get("FLINK_JOBMANAGER_HOST", "flink-jobmanager")
FLINK_PORT = os.environ.get("FLINK_JOBMANAGER_PORT", "8082")
HOST = os.environ.get("DASHBOARD_HOST", "0.0.0.0")
PORT = int(os.environ.get("DASHBOARD_PORT", "8050"))

FEATURE_TABLE: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
LAST_FEATURE_SEEN_WALL: dict[str, float] = {}
LATE_EVENTS_TOTAL = 0
MAX_EVENT_TIME_FROM_FEATURES_MS = 0
WATERMARK_LAG_MS_FLINK: int | None = None
STATE_LOCK = asyncio.Lock()
SUBSCRIBERS: list[asyncio.Queue[str]] = []


def utc_iso() -> str:
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def push_event(payload: dict[str, Any]) -> None:
    line = json.dumps(payload)
    for q in SUBSCRIBERS:
        try:
            q.put_nowait(line)
        except asyncio.QueueFull:
            pass


async def kafka_consumer_loop() -> None:
    global LATE_EVENTS_TOTAL, MAX_EVENT_TIME_FROM_FEATURES_MS
    consumer = AIOKafkaConsumer(
        TOPIC_FEATURES,
        TOPIC_METRICS,
        bootstrap_servers=BOOTSTRAP,
        group_id="dashboard-observability",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    await consumer.start()
    try:
        async for msg in consumer:
            try:
                payload = json.loads(msg.value.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            topic = msg.topic
            async with STATE_LOCK:
                if topic == TOPIC_METRICS:
                    if payload.get("metric") == "late_events_dropped":
                        LATE_EVENTS_TOTAL += int(payload.get("value", 0))
                    push_event(
                        {
                            "type": "metric",
                            "late_events_total": LATE_EVENTS_TOTAL,
                            "raw": payload,
                        }
                    )
                    continue
                if topic == TOPIC_FEATURES:
                    entity = str(payload.get("entity_id", ""))
                    fname = str(payload.get("feature_name", ""))
                    if not entity or not fname:
                        continue
                    FEATURE_TABLE[entity][fname] = payload
                    LAST_FEATURE_SEEN_WALL[fname] = time.time()
                    ca = payload.get("computed_at")
                    if isinstance(ca, str):
                        try:
                            ts = datetime.fromisoformat(ca.replace("Z", "+00:00"))
                            MAX_EVENT_TIME_FROM_FEATURES_MS = max(
                                MAX_EVENT_TIME_FROM_FEATURES_MS,
                                int(ts.timestamp() * 1000),
                            )
                        except ValueError:
                            pass
                    push_event({"type": "feature", "entity_id": entity, "record": payload})
    finally:
        await consumer.stop()


async def flink_metrics_poll_loop() -> None:
    global WATERMARK_LAG_MS_FLINK
    base = f"http://{FLINK_HOST}:{FLINK_PORT}"
    async with httpx.AsyncClient(timeout=5.0) as client:
        while True:
            wm_ms = await discover_watermark_ms(client, base)
            now_ms = int(time.time() * 1000)
            if wm_ms is None:
                WATERMARK_LAG_MS_FLINK = None
                lag_ms = None
            else:
                lag_ms = max(0, now_ms - wm_ms)
                WATERMARK_LAG_MS_FLINK = lag_ms
            approx_lag = None
            if MAX_EVENT_TIME_FROM_FEATURES_MS > 0:
                approx_lag = max(0, now_ms - MAX_EVENT_TIME_FROM_FEATURES_MS)
            push_event(
                {
                    "type": "flink",
                    "watermark_ms": wm_ms,
                    "watermark_lag_ms": lag_ms,
                    "watermark_lag_ms_approx": approx_lag,
                }
            )
            await asyncio.sleep(2.0)


async def discover_watermark_ms(client: httpx.AsyncClient, base: str) -> int | None:
    """Best-effort Flink REST discovery for event-time watermark (ms since epoch)."""
    try:
        r = await client.get(f"{base}/jobs/overview")
        r.raise_for_status()
        jobs = r.json().get("jobs") or []
        jid = None
        for j in jobs:
            if j.get("state") == "RUNNING" and j.get("name") == "FeatureEngineeringJob":
                jid = j.get("jid")
                break
        if not jid:
            for j in jobs:
                if j.get("state") == "RUNNING":
                    jid = j.get("jid")
                    break
        if not jid:
            return None
        v = await client.get(f"{base}/jobs/{jid}/vertices")
        v.raise_for_status()
        verts = v.json().get("vertices") or []
        candidates = (
            "0.currentEmitEventTimeWatermark",
            "1.currentEmitEventTimeWatermark",
            "currentEmitEventTimeWatermark",
            "0.currentWatermark",
        )
        best: list[int] = []
        for vert in verts:
            vid = vert.get("id")
            if not vid:
                continue
            for metric in candidates:
                url = f"{base}/jobs/{jid}/vertices/{vid}/subtasks/metrics"
                try:
                    mr = await client.get(url, params={"get": metric})
                    if mr.status_code != 200:
                        continue
                    for row in mr.json() or []:
                        try:
                            val = float(row.get("value"))
                            if val <= 0:
                                continue
                            ms = int(val)
                            if ms < 1_000_000_000_000:
                                ms *= 1000
                            best.append(ms)
                        except (TypeError, ValueError):
                            continue
                except httpx.HTTPError:
                    continue
        return max(best) if best else None
    except httpx.HTTPError:
        return None


@asynccontextmanager
async def lifespan(app: FastAPI):
    task_kafka = asyncio.create_task(kafka_consumer_loop())
    task_flink = asyncio.create_task(flink_metrics_poll_loop())
    yield
    task_kafka.cancel()
    task_flink.cancel()
    try:
        await task_kafka
    except asyncio.CancelledError:
        pass
    try:
        await task_flink
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Feature Pipeline Dashboard", lifespan=lifespan)


@app.get("/health")
async def health():
    return JSONResponse({"status": "ok", "time": utc_iso()})


@app.get("/api/state")
async def api_state():
    async with STATE_LOCK:
        freshness = {}
        now = time.time()
        for fname in ("click_rate", "engagement_rate"):
            last = LAST_FEATURE_SEEN_WALL.get(fname)
            freshness[fname] = None if last is None else round(now - last, 3)
        now_ms = int(time.time() * 1000)
        approx = None
        if MAX_EVENT_TIME_FROM_FEATURES_MS > 0:
            approx = max(0, now_ms - MAX_EVENT_TIME_FROM_FEATURES_MS)
        return {
            "feature_freshness_sec": freshness,
            "late_events_dropped": LATE_EVENTS_TOTAL,
            "entities_cached": len(FEATURE_TABLE),
            "watermark_lag_ms": WATERMARK_LAG_MS_FLINK,
            "watermark_lag_ms_approx": approx,
        }


@app.get("/api/entity/{entity_id}")
async def api_entity(entity_id: str):
    async with STATE_LOCK:
        rows = FEATURE_TABLE.get(entity_id, {})
        return {"entity_id": entity_id, "features": rows}


@app.get("/stream")
async def sse_stream():
    async def gen():
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=256)
        SUBSCRIBERS.append(q)
        try:
            snap = await snapshot_payload()
            yield f"data: {json.dumps({'type': 'snapshot', 'payload': snap})}\n\n"
            while True:
                try:
                    line = await asyncio.wait_for(q.get(), timeout=15.0)
                    yield f"data: {line}\n\n"
                except asyncio.TimeoutError:
                    yield f": keepalive {time.time()}\n\n"
        finally:
            if q in SUBSCRIBERS:
                SUBSCRIBERS.remove(q)

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    return StreamingResponse(gen(), media_type="text/event-stream", headers=headers)


async def snapshot_payload() -> dict[str, Any]:
    async with STATE_LOCK:
        now = time.time()
        now_ms = int(time.time() * 1000)
        freshness = {}
        for fname in ("click_rate", "engagement_rate"):
            last = LAST_FEATURE_SEEN_WALL.get(fname)
            freshness[fname] = None if last is None else round(now - last, 3)
        approx = None
        if MAX_EVENT_TIME_FROM_FEATURES_MS > 0:
            approx = max(0, now_ms - MAX_EVENT_TIME_FROM_FEATURES_MS)
        return {
            "feature_freshness_sec": freshness,
            "late_events_dropped": LATE_EVENTS_TOTAL,
            "watermark_lag_ms": WATERMARK_LAG_MS_FLINK,
            "watermark_lag_ms_approx": approx,
        }


PAGE_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>Real-Time Feature Pipeline</title>
  <style>
    body { font-family: system-ui, sans-serif; margin: 24px; background: #0f1419; color: #e6edf3; }
    h1 { font-weight: 600; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin: 16px 0; }
    .card { background: #161b22; border: 1px solid #30363d; border-radius: 8px; padding: 12px 14px; }
    .label { font-size: 12px; color: #8b949e; text-transform: uppercase; letter-spacing: .04em; }
    .value { font-size: 22px; margin-top: 4px; font-variant-numeric: tabular-nums; }
    input, button { padding: 8px 12px; border-radius: 6px; border: 1px solid #30363d; background: #21262d; color: #e6edf3; }
    button { cursor: pointer; background: #238636; border-color: #238636; font-weight: 600; }
    table { width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 14px; }
    th, td { border-bottom: 1px solid #30363d; padding: 8px; text-align: left; }
    th { color: #8b949e; font-weight: 500; }
    #log { font-family: ui-monospace, monospace; font-size: 12px; color: #7ee787; white-space: pre-wrap; max-height: 160px; overflow: auto; }
  </style>
</head>
<body>
  <h1>Real-Time Feature Engineering Pipeline</h1>
  <p>Kafka feature-store consumer + Flink REST metrics (watermark lag).</p>

  <div class="grid">
    <div class="card"><div class="label">Feature freshness — click_rate</div><div class="value" id="fresh_click">—</div></div>
    <div class="card"><div class="label">Feature freshness — engagement_rate</div><div class="value" id="fresh_eng">—</div></div>
    <div class="card"><div class="label">Late events dropped (cumulative)</div><div class="value" id="late_cnt">0</div></div>
    <div class="card"><div class="label">Watermark lag (ms), Flink REST / approx.</div><div class="value" id="wm_lag">—</div></div>
  </div>

  <div class="card">
    <div class="label">Entity viewer</div>
    <p style="margin:12px 0 8px">Enter <code>user_id</code> (see <code>submission.json</code>):</p>
    <div style="display:flex; gap:8px; flex-wrap:wrap;">
      <input type="text" id="uid" placeholder="user_id" style="flex:1; min-width:220px;" />
      <button type="button" id="loadBtn">Load features</button>
    </div>
    <table><thead><tr><th>feature_name</th><th>feature_value</th><th>computed_at</th></tr></thead><tbody id="tbl"></tbody></table>
  </div>

  <div class="card" style="margin-top:16px;">
    <div class="label">Event stream (SSE)</div>
    <div id="log"></div>
  </div>

  <script>
    const fmtFresh = (v) => v === null || v === undefined ? "—" : (v + " s");
    const es = new EventSource("/stream");
    es.onmessage = (ev) => {
      let d;
      try { d = JSON.parse(ev.data); } catch { return; }
      if (d.type === "snapshot") {
        const p = d.payload || {};
        document.getElementById("fresh_click").textContent = fmtFresh(p.feature_freshness_sec?.click_rate);
        document.getElementById("fresh_eng").textContent = fmtFresh(p.feature_freshness_sec?.engagement_rate);
        document.getElementById("late_cnt").textContent = String(p.late_events_dropped ?? 0);
      }
      if (d.type === "feature") {
        document.getElementById("log").textContent =
          (new Date()).toISOString() + " feature " + d.entity_id + "\\n" + document.getElementById("log").textContent;
      }
      if (d.type === "metric") {
        document.getElementById("late_cnt").textContent = String(d.late_events_total ?? 0);
      }
      if (d.type === "flink") {
        const lag = d.watermark_lag_ms ?? d.watermark_lag_ms_approx;
        document.getElementById("wm_lag").textContent = lag === null || lag === undefined ? "n/a" : String(lag);
      }
    };

    async function loadEntity() {
      const uid = document.getElementById("uid").value.trim();
      if (!uid) { alert("Enter user_id"); return; }
      const r = await fetch("/api/entity/" + encodeURIComponent(uid));
      const j = await r.json();
      const tbody = document.getElementById("tbl");
      tbody.innerHTML = "";
      const feats = j.features || {};
      for (const k of Object.keys(feats).sort()) {
        const row = feats[k];
        const tr = document.createElement("tr");
        tr.innerHTML = "<td>" + k + "</td><td>" + JSON.stringify(row.feature_value) + "</td><td>" + (row.computed_at||"") + "</td>";
        tbody.appendChild(tr);
      }
    }
    document.getElementById("loadBtn").onclick = loadEntity;

    setInterval(async () => {
      const r = await fetch("/api/state");
      const s = await r.json();
      document.getElementById("fresh_click").textContent = fmtFresh(s.feature_freshness_sec?.click_rate);
      document.getElementById("fresh_eng").textContent = fmtFresh(s.feature_freshness_sec?.engagement_rate);
      document.getElementById("late_cnt").textContent = String(s.late_events_dropped ?? 0);
      const wlag = s.watermark_lag_ms ?? s.watermark_lag_ms_approx;
      document.getElementById("wm_lag").textContent = wlag === null || wlag === undefined ? "n/a" : String(wlag);
    }, 1500);
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def index():
    return HTMLResponse(PAGE_HTML)


def main():
    import uvicorn

    uvicorn.run(app, host=HOST, port=PORT, log_level="info")


if __name__ == "__main__":
    main()
