"""Correlate transactions with their outcomes (success / error topics).

Matching, in order of preference:
  1. outcome.original_event.event_id == transaction.metadata.event_id  (exact)
  2. message key (the item/dataset id) -> oldest transaction with that key that has no outcome yet,
     else the most recent transaction with that key (e.g. a second site reporting on the same event)

Only small metadata is kept (no payloads, no requester data). Everything is in memory and bounded.
"""
import json
import statistics
import threading
import time
from collections import OrderedDict, deque

PENDING, STUCK, SUCCEEDED, FAILED, MIXED = "pending", "stuck", "succeeded", "failed", "mixed"
STATES = (PENDING, STUCK, SUCCEEDED, FAILED, MIXED)
# list(state="attention"): everything except succeeded, most severe first
ATTENTION = "attention"
ATTENTION_ORDER = {STUCK: 0, FAILED: 1, MIXED: 2, PENDING: 3}


def _dur(seconds: float) -> str:
    seconds = max(0, seconds)
    if seconds < 90:
        return f"{int(seconds)}s"
    if seconds < 5400:
        return f"{round(seconds / 60)}m"
    return f"{seconds / 3600:.1f}h"


def _reason(err) -> str | None:
    """Short, single-line reason from an error message's `error` block, e.g.
    '409 ItemAlreadyExists: Item X in collection Y already exists'. Only status/type/description are kept."""
    if not isinstance(err, dict):
        return None
    desc, detail = None, err.get("detail")
    if isinstance(detail, str):
        try:
            d = json.loads(detail)
            desc = d.get("description") if isinstance(d, dict) else None
        except Exception:
            desc = detail
    elif isinstance(detail, dict):
        desc = detail.get("description")
    desc = desc or err.get("title")
    head = " ".join(str(x) for x in (err.get("status"), err.get("type")) if x)
    text = f"{head}: {desc}" if head and desc else (head or desc)
    if not text:
        return None
    text = " ".join(str(text).split())
    return text[:240] + ("…" if len(text) > 240 else "")


def _site(topic: str) -> str:
    """'esgf2.integration-environment.west.success' -> 'west'."""
    parts = topic.split(".")
    return parts[-2] if len(parts) >= 2 else topic


class Correlator:
    def __init__(self, tx_topics, success_topics, error_topics, stuck_after: int = 900,
                 retention: int = 86400, max_tracked: int = 50000):
        self.tx_topics, self.success_topics, self.error_topics = set(tx_topics), set(success_topics), set(error_topics)
        self.stuck_after, self.retention, self.max_tracked = stuck_after, retention, max_tracked
        self._lock = threading.Lock()
        self._seq = 0
        self._records: OrderedDict[int, dict] = OrderedDict()
        self._by_event: dict[str, dict] = {}
        self._pending_by_key: dict[str, deque] = {}
        self._latest_by_key: dict[str, dict] = {}
        self._seen: set = set()
        self._seen_q: deque = deque()
        self.orphans: deque = deque(maxlen=50)   # outcomes with no known transaction
        self.orphan_count = 0
        self.orphans_by_topic: dict[str, int] = {}
        self.parse_errors = 0

    @property
    def enabled(self) -> bool:
        return bool(self.tx_topics) and bool(self.success_topics or self.error_topics)

    def handles(self, topic: str) -> bool:
        return topic in self.tx_topics or topic in self.success_topics or topic in self.error_topics

    # ---------- ingest ----------
    def ingest(self, topic: str, partition: int, offset: int, ts: float, key, raw, now: float | None = None):
        if not self.handles(topic):
            return
        now = now or time.time()
        with self._lock:
            ident = (topic, partition, offset)
            if ident in self._seen:
                return
            self._seen.add(ident)
            self._seen_q.append(ident)
            while len(self._seen_q) > 300000:
                self._seen.discard(self._seen_q.popleft())

            try:
                value = json.loads(raw) if raw else {}
                if not isinstance(value, dict):
                    value = {}
            except Exception:
                value, self.parse_errors = {}, self.parse_errors + 1
            data_payload = ((value.get("data") or {}).get("payload") or {}) if isinstance(value.get("data"), dict) else {}
            key = key or data_payload.get("item_id")

            if topic in self.tx_topics:
                self._add_tx(topic, partition, offset, ts, key, value, data_payload)
            else:
                self._add_outcome(topic, ts, key, value)
            self._prune(now)

    def _add_tx(self, topic, partition, offset, ts, key, value, data_payload):
        meta = value.get("metadata") if isinstance(value.get("metadata"), dict) else {}
        self._seq += 1
        rec = {"seq": self._seq, "key": key, "event_id": meta.get("event_id"), "tx_ts": ts,
               "topic": topic, "partition": partition, "offset": offset,
               "method": data_payload.get("method"), "collection_id": data_payload.get("collection_id"),
               "outcomes": []}
        self._records[rec["seq"]] = rec
        if rec["event_id"]:
            self._by_event[rec["event_id"]] = rec
        if key:
            self._pending_by_key.setdefault(key, deque()).append(rec)
            self._latest_by_key[key] = rec

    def _add_outcome(self, topic, ts, key, value):
        kind = "success" if topic in self.success_topics else "error"
        orig = value.get("original_event") if isinstance(value.get("original_event"), dict) else {}
        rec = self._by_event.get(orig.get("event_id")) if orig.get("event_id") else None
        if rec is None and key:
            q = self._pending_by_key.get(key)
            rec = q[0] if q else self._latest_by_key.get(key)
        if rec is None:
            self.orphan_count += 1
            self.orphans_by_topic[topic] = self.orphans_by_topic.get(topic, 0) + 1
            self.orphans.append({"key": key, "kind": kind, "site": _site(topic), "topic": topic, "ts": ts})
            return
        outcome = {"kind": kind, "topic": topic, "site": _site(topic), "ts": ts}
        if kind == "error":
            outcome["reason"] = _reason(value.get("error"))
        rec["outcomes"].append(outcome)
        q = self._pending_by_key.get(rec["key"])
        if q:
            try:
                q.remove(rec)
            except ValueError:
                pass
            if not q:
                del self._pending_by_key[rec["key"]]

    def _prune(self, now):
        cutoff = now - self.retention
        while self._records:
            seq, rec = next(iter(self._records.items()))
            if len(self._records) <= self.max_tracked and rec["tx_ts"] >= cutoff:
                break
            del self._records[seq]
            if rec["event_id"] and self._by_event.get(rec["event_id"]) is rec:
                del self._by_event[rec["event_id"]]
            k = rec["key"]
            q = self._pending_by_key.get(k)
            if q:
                try:
                    q.remove(rec)
                except ValueError:
                    pass
                if not q:
                    del self._pending_by_key[k]
            if self._latest_by_key.get(k) is rec:
                del self._latest_by_key[k]

    # ---------- views ----------
    # `node` (east/west/dkrz...) narrows a view to outcomes reported by that node. A transaction with no
    # outcome yet has no node, so pending/stuck transactions only appear in the unfiltered ("all") view.
    @property
    def nodes(self) -> list[str]:
        return sorted({_site(t) for t in self.success_topics | self.error_topics})

    @staticmethod
    def _outs(rec, node):
        return [o for o in rec["outcomes"] if not node or o["site"] == node]

    def _state(self, rec, outs, now) -> str:
        kinds = {o["kind"] for o in outs}
        if not kinds:
            return STUCK if now - rec["tx_ts"] >= self.stuck_after else PENDING
        if kinds == {"success"}:
            return SUCCEEDED
        if kinds == {"error"}:
            return FAILED
        return MIXED

    def _problem(self, rec, outs, state, now) -> str | None:
        """Plain-text summary of what's wrong (for a tooltip). None when the transaction is healthy."""
        if state == SUCCEEDED:
            return None
        age, thr = _dur(now - rec["tx_ts"]), _dur(self.stuck_after)
        where = f"Transaction: partition {rec['partition']}, offset {rec['offset']}."
        if state == PENDING:
            return (f"Pending: no outcome yet ({age} old).\n"
                    f"Becomes stuck after {thr} (in {_dur(self.stuck_after - (now - rec['tx_ts']))}).\n{where}")
        if state == STUCK:
            return (f"Stuck: no success or error outcome from any node after {age} (threshold {thr}).\n"
                    f"The consumers may be down or lagging, or the event was dropped.\n{where}")
        ok = sorted({o["site"] for o in outs if o["kind"] == "success"})
        err = sorted({o["site"] for o in outs if o["kind"] == "error"})
        silent = [n for n in self.nodes if n not in {o["site"] for o in rec["outcomes"]}]
        first = min(o["ts"] for o in outs) - rec["tx_ts"]
        lines = ([f"Failed: error from {', '.join(err)} and no success; first outcome {_dur(max(first, 0))} after the transaction."]
                 if state == FAILED else
                 [f"Mixed: success from {', '.join(ok)} but error from {', '.join(err)}; the nodes disagree on this event."])
        for o in outs:
            if o["kind"] == "error" and o.get("reason"):
                lines.append(f"Reason ({o['site']}): {o['reason']}")
        if silent:
            lines.append(f"No outcome yet from: {', '.join(silent)}.")
        return "\n".join(lines + [where])

    def _view(self, rec, outs, now) -> dict:
        first = min((o["ts"] for o in outs), default=None)
        state = self._state(rec, outs, now)
        return {"key": rec["key"], "event_id": rec["event_id"], "state": state,
                "problem": self._problem(rec, outs, state, now),
                "method": rec["method"], "collection_id": rec["collection_id"],
                "transaction_ts": rec["tx_ts"], "age_seconds": int(now - rec["tx_ts"]),
                "latency_seconds": round(first - rec["tx_ts"], 1) if first else None,
                "transaction": {"partition": rec["partition"], "offset": rec["offset"]},
                "outcomes": [{k: o[k] for k in ("kind", "site", "ts", "reason") if k in o} for o in outs]}

    def summary(self, now: float | None = None, node: str | None = None) -> dict:
        now = now or time.time()
        with self._lock:
            counts = {s: 0 for s in STATES}
            lat, sites, tracked = [], {}, 0
            for rec in self._records.values():
                outs = self._outs(rec, node)
                if node and not outs:
                    continue
                tracked += 1
                counts[self._state(rec, outs, now)] += 1
                if outs:
                    lat.append(min(o["ts"] for o in outs) - rec["tx_ts"])
                for o in outs:
                    s = sites.setdefault(o["site"], {"success": 0, "error": 0})
                    s[o["kind"]] += 1
            lat = sorted(x for x in lat if x >= 0)
            by_topic = {t: n for t, n in self.orphans_by_topic.items() if not node or _site(t) == node}
            return {
                "enabled": self.enabled,
                "node": node,
                "nodes": self.nodes,
                "tracked": tracked,
                "window_seconds": self.retention,
                "stuck_after_seconds": self.stuck_after,
                "counts": counts,
                "outcomes_by_site": sites,
                "latency_seconds": {
                    "median": round(statistics.median(lat), 1) if lat else None,
                    "p95": round(lat[int(0.95 * (len(lat) - 1))], 1) if lat else None,
                },
                "oldest_transaction_ts": next(iter(self._records.values()))["tx_ts"] if self._records else None,
                "unmatched_outcomes": sum(by_topic.values()),
                "unmatched_by_topic": by_topic,
                "unmatched_samples": [o for o in self.orphans if not node or o["site"] == node][-20:],
                "parse_errors": self.parse_errors,
            }

    def list_page(self, state: str | None = None, key: str | None = None, limit: int = 20,
                  offset: int = 0, now: float | None = None, node: str | None = None,
                  max_age: float | None = None, min_age: float | None = None) -> dict:
        """Matching transactions, newest first ("attention": most severe state first), one page at a time.
        Returns {"items": [...], "total": <all matches>, "offset": n, "limit": n}."""
        now = now or time.time()
        with self._lock:
            matches = []
            for rec in reversed(self._records.values()):   # newest first
                if key and rec["key"] != key:
                    continue
                age = now - rec["tx_ts"]
                if (max_age is not None and age > max_age) or (min_age is not None and age < min_age):
                    continue
                outs = self._outs(rec, node)
                if node and not outs:
                    continue
                st = self._state(rec, outs, now)
                if state == ATTENTION:
                    if st not in ATTENTION_ORDER:
                        continue
                elif state and st != state:
                    continue
                matches.append((st, rec, outs))
            if state == ATTENTION:
                matches.sort(key=lambda m: ATTENTION_ORDER[m[0]])   # stable: newest first within a state
            page = matches[offset:offset + limit]
            return {"items": [self._view(r, o, now) for _, r, o in page],
                    "total": len(matches), "offset": offset, "limit": limit}

    def list(self, state: str | None = None, key: str | None = None, limit: int = 50,
             now: float | None = None, node: str | None = None) -> list[dict]:
        return self.list_page(state, key, limit, 0, now, node)["items"]
