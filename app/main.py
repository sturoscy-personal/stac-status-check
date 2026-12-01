import asyncio
import json
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.responses import HTMLResponse, PlainTextResponse
from sse_starlette.sse import EventSourceResponse

from . import config as cfg
from .collector import Collector

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
collector = Collector()
STATIC = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    collector.start(asyncio.get_running_loop())
    yield
    collector.stop()


app = FastAPI(title="STAC topic healthcheck", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    """Liveness: process is up."""
    return {"status": "alive"}


@app.get("/readyz")
def readyz(response: Response):
    """Readiness: broker reachable and at least one check cycle completed."""
    s = collector.status
    ready = s["checked_at"] is not None and s["broker_connected"]  # see /diagnostics if false
    if not ready:
        response.status_code = 503
    return {"ready": ready}


@app.get("/status")
def status(response: Response, strict: bool = False):
    """Full health report. With ?strict=true, returns 503 on warn/crit (for external monitors)."""
    s = collector.status
    if s["overall"] == "crit" or (strict and s["overall"] == "warn"):
        response.status_code = 503
    return s


@app.get("/diagnostics")
def diagnostics():
    """Connection/auth details: sanitized config, DNS/TCP/TLS probe, captured Kafka client errors."""
    return collector.diagnostics()


@app.get("/snapshot/{topic}")
def snapshot(topic: str, n: int = Query(50, ge=1, le=cfg.BUFFER_SIZE)):
    if topic not in cfg.TOPICS:
        raise HTTPException(404, "unknown topic")
    return {"topic": topic, "messages": collector.snapshot(topic, n)}


@app.get("/recent/{topic}")
def recent(topic: str, n: int = Query(10, ge=1, le=100)):
    """Last N messages of a topic (metadata only, no payload), read from the broker, newest first."""
    if topic not in cfg.TOPICS:
        raise HTTPException(404, "unknown topic")
    try:
        return {"topic": topic, "messages": collector.recent(topic, n)}
    except Exception as e:
        raise HTTPException(502, f"could not read from broker: {type(e).__name__}")


@app.get("/transactions")
def transactions(state: str | None = Query(None, pattern="^(attention|pending|stuck|succeeded|failed|mixed)$"),
                 key: str | None = None, node: str | None = None, limit: int = Query(20, ge=1, le=500),
                 offset: int = Query(0, ge=0), max_age: int | None = Query(None, ge=0),
                 min_age: int | None = Query(None, ge=0)):
    """Transaction -> outcome correlation: summary counts plus a filterable list (newest first).
    Filter with ?state=stuck|failed|pending|succeeded|mixed, or ?state=attention (everything except
    succeeded, most severe first), ?key=<item id>, ?max_age=<seconds> (transactions newer than) / ?min_age=<seconds> (older than), ?node=east|west|dkrz. No state = all. Paginate with ?limit=&offset= (response includes `total`).
    With ?node, only transactions that have an outcome from that node are counted (pending/stuck
    transactions have no node yet, so they appear only in the unfiltered view)."""
    node = node or None
    return {**collector.transactions(node), **collector.correlator.list_page(state, key, limit, offset, node=node,
                                                                    max_age=max_age, min_age=min_age)}


@app.get("/stream")
async def stream():
    q: asyncio.Queue = asyncio.Queue(maxsize=1000)
    collector.subscribers.add(q)

    async def gen():
        try:
            yield {"event": "status", "data": json.dumps(collector.status)}
            while True:
                ev = await q.get()
                yield {"event": ev["type"], "data": json.dumps(ev["data"])}
        finally:
            collector.subscribers.discard(q)

    return EventSourceResponse(gen(), ping=15)


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    lv = {"ok": 0, "warn": 1, "crit": 2}
    lines = ["# TYPE stac_topic_status gauge"]
    for t in collector.status["topics"]:
        lines.append(f'stac_topic_status{{topic="{t["topic"]}"}} {lv[t["status"]]}')
        lines.append(f'stac_topic_msgs_per_sec{{topic="{t["topic"]}"}} {t["msgs_per_sec_1m"]}')
        for g, lag in t["lag"].items():
            lines.append(f'stac_topic_lag{{topic="{t["topic"]}",group="{g}"}} {lag}')
    lines.append(f'stac_overall_status {lv[collector.status["overall"]]}')
    if collector.correlator.enabled:
        s = collector.correlator.summary()
        lines.append("# TYPE stac_transactions gauge")
        for st, n in s["counts"].items():
            lines.append(f'stac_transactions{{state="{st}"}} {n}')
        lines.append(f'stac_transactions_unmatched_outcomes {s["unmatched_outcomes"]}')
    return "\n".join(lines) + "\n"


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse((STATIC / "index.html").read_text(), headers={"Cache-Control": "no-store"})
