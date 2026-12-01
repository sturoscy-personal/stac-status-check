"""Kafka collector: read-only tail of each topic + periodic metadata/lag checks."""
import asyncio
import json
import logging
import threading
import time
from collections import deque

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

try:  # location differs across confluent-kafka versions
    from confluent_kafka import ConsumerGroupTopicPartitions
except ImportError:
    from confluent_kafka.admin import ConsumerGroupTopicPartitions

import os
import re
import traceback

from . import config as cfg
from .diagnostics import config_warnings, hint_for, probe_bootstrap, safe_config
from .correlator import Correlator
from .health import Thresholds, TopicSnapshot, evaluate_topic, worst

log = logging.getLogger("collector")


def _kafka_conf(error_cb=None) -> dict:
    conf = {"bootstrap.servers": cfg.BOOTSTRAP, "security.protocol": cfg.SECURITY_PROTOCOL}
    if error_cb:
        conf["error_cb"] = error_cb
    # e.g. KAFKA_DEBUG=security,broker,protocol  (verbose librdkafka logging)
    if os.getenv("KAFKA_DEBUG"):
        conf["debug"] = os.environ["KAFKA_DEBUG"]
    if cfg.SECURITY_PROTOCOL.startswith("SASL"):
        conf.update({
            "sasl.mechanism": cfg.SASL_MECHANISM,
            "sasl.username": cfg.SASL_USERNAME,
            "sasl.password": cfg.SASL_PASSWORD,
        })
    if cfg.SSL_CA_LOCATION:
        conf["ssl.ca.location"] = cfg.SSL_CA_LOCATION
    return conf


def _redact(obj):
    if isinstance(obj, dict):
        return {k: ("***" if k.lower() in cfg.REDACT_FIELDS else _redact(v)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_redact(v) for v in obj]
    return obj


def render_payload(raw: bytes | None) -> str:
    if raw is None:
        return ""
    try:
        text = json.dumps(_redact(json.loads(raw)), separators=(",", ":"))
    except Exception:
        text = raw.decode("utf-8", errors="replace")
    if len(text) > cfg.PAYLOAD_MAX_CHARS:
        text = text[: cfg.PAYLOAD_MAX_CHARS] + "…"
    return text


class Collector:
    def __init__(self):
        self.started = time.time()
        self.buffers: dict[str, deque] = {t: deque(maxlen=cfg.BUFFER_SIZE) for t in cfg.TOPICS}
        self.last_msg_ts: dict[str, float | None] = {t: None for t in cfg.TOPICS}
        self.error_times: dict[str, deque] = {t: deque() for t in cfg.TOPICS}
        self.rate_times: dict[str, deque] = {t: deque() for t in cfg.TOPICS}
        self._status: dict = {"overall": "crit", "checked_at": None, "broker_connected": False,
                              "state": "starting (first check pending)", "topics": []}
        self.client_errors: dict[tuple, dict] = {}   # (source,name,reason) -> entry
        self.metadata_error: str | None = None
        self.network: list[dict] = []
        self.network_checked_at: float | None = None
        self.tail_info: dict = {"assigned_partitions": 0, "last_error": None}
        self.check_info: dict = {"step": "not started", "step_started_at": None, "cycles_completed": 0,
                                 "last_duration_s": None, "last_exception": None}
        self._meta_consumer: Consumer | None = None  # used only by the check thread (watermarks, probes)
        self._discovered: set[str] = set()
        self._discovered_at: float = 0.0
        self.group_states: dict[str, str] = {}
        self.discovery_info: dict = {"enabled": self.AUTO_DISCOVER, "last_run": None, "groups_in_cluster": None,
                                     "groups_scanned": 0, "groups_found": [], "error": None}
        self._ts_cache: dict[str, dict] = {}
        self._cfg_cache: dict[str, dict] = {}
        self._offset_hist: dict[str, deque] = {t: deque() for t in cfg.TOPICS}
        self._sizes: dict[str, deque] = {t: deque(maxlen=200) for t in cfg.TOPICS}
        self.correlator = Correlator(cfg.TRANSACTION_TOPICS, cfg.SUCCESS_TOPICS, cfg.OUTCOME_ERROR_TOPICS,
                                     cfg.STUCK_AFTER_SECONDS, cfg.CORRELATION_WINDOW_SECONDS,
                                     cfg.CORRELATION_MAX_TRACKED)
        self.backfill_info: dict = {"state": "disabled" if not self.correlator.enabled else "pending",
                                    "messages": 0, "error": None, "finished_at": None}
        self._backfill_done = threading.Event()
        self._bf_lock = threading.Lock()
        self._live_buffer: list = []   # live messages held back until the backfill finishes
        self.subscribers: set[asyncio.Queue] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop = threading.Event()
        self._consumer: Consumer | None = None
        self._admin: AdminClient | None = None
        self._lock = threading.Lock()

    # ---------- lifecycle ----------
    def start(self, loop: asyncio.AbstractEventLoop):
        self._loop = loop
        self._admin = AdminClient(_kafka_conf(self._error_cb("admin")))
        self._consumer = Consumer({
            **_kafka_conf(self._error_cb("consumer")),
            "group.id": cfg.GROUP_ID,
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",
        })
        self._meta_consumer = Consumer({
            **_kafka_conf(self._error_cb("meta")),
            "group.id": cfg.GROUP_ID + "-meta",
            "enable.auto.commit": False,
        })
        threading.Thread(target=self._tail_loop, name="tail", daemon=True).start()
        threading.Thread(target=self._check_loop, name="checks", daemon=True).start()
        threading.Thread(target=self._backfill, name="backfill", daemon=True).start()

    # ---------- diagnostics ----------
    def _record_error(self, source: str, name: str, reason: str, fatal: bool = False):
        # Normalise volatile parts ("after 3ms in state CONNECT") so repeats are grouped.
        reason = re.sub(r"\s*\(after \d+ms[^)]*\)", "", reason)
        key = (source, name, reason)
        now = time.time()
        with self._lock:
            e = self.client_errors.get(key)
            if e:
                e["count"] += 1
                e["last_seen"] = now
            else:
                if len(self.client_errors) >= 30:  # drop oldest
                    oldest = min(self.client_errors, key=lambda k: self.client_errors[k]["last_seen"])
                    del self.client_errors[oldest]
                self.client_errors[key] = {
                    "source": source, "error": name, "reason": reason, "fatal": fatal,
                    "hint": hint_for(name, reason), "count": 1, "first_seen": now, "last_seen": now,
                }
        log.warning("kafka %s error: %s: %s", source, name, reason)

    def _error_cb(self, source: str):
        def cb(err):
            self._record_error(source, err.name(), err.str(), err.fatal())
        return cb

    def diagnostics(self) -> dict:
        """Public view: categories and hints only, no addresses, paths, or raw error text."""
        with self._lock:
            errs = sorted(self.client_errors.values(), key=lambda e: e["last_seen"], reverse=True)
        failed = [n for n in self.network if n.get("error")]
        return {
            "config": safe_config(),
            "config_warnings": config_warnings(),
            "broker_reachable": (not failed) if self.network else None,
            "broker_hint": next((n["hint"] for n in failed if n.get("hint")), None),
            "tail": {"assigned_partitions": self.tail_info.get("assigned_partitions"),
                     "ok": not self.tail_info.get("last_error")},
            "group_discovery": {k: v for k, v in self.discovery_info.items() if k != "error"}
            | {"ok": not self.discovery_info.get("error")},
            "check_loop": {
                "step": self.check_info["step"],
                "cycles_completed": self.check_info["cycles_completed"],
                "last_duration_s": self.check_info.get("last_duration_s"),
                "ok": not self.check_info.get("last_exception"),
            },
            "client_errors": [
                {k: e[k] for k in ("source", "error", "hint", "count", "last_seen")} for e in errs],
        }

    def _step(self, name: str):
        self.check_info["step"] = name
        self.check_info["step_started_at"] = time.time()

    @property
    def status(self) -> dict:
        s = dict(self._status)
        s["diagnostics_summary"] = {
            "config_warnings": config_warnings(),
            "latest_client_error": next(iter(
                {"error": e["error"], "hint": e["hint"]} for e in sorted(
                    self.client_errors.values(), key=lambda e: e["last_seen"], reverse=True)), None),
            "see": "/diagnostics",
        }
        return s

    def stop(self):
        self._stop.set()
        if self._consumer:
            try:
                self._consumer.close()
            except Exception:
                pass

    # ---------- tailing ----------
    def _assign(self) -> bool:
        """Manually assign all partitions at the latest offset (no group rebalancing, no commits)."""
        try:
            md = self._consumer.list_topics(timeout=10)
            tps = []
            for t in cfg.TOPICS:
                tm = md.topics.get(t)
                if tm is None or tm.error is not None:
                    continue
                for p in tm.partitions:
                    _, high = self._consumer.get_watermark_offsets(TopicPartition(t, p), timeout=10)
                    tps.append(TopicPartition(t, p, high))
            if tps:
                self._consumer.assign(tps)
            self.tail_info = {
                "assigned_partitions": len(tps),
                "last_error": None if tps else "no readable topics/partitions found in metadata",
            }
            return bool(tps)
        except Exception as e:
            log.warning("tail assignment failed: %s", e)
            self.tail_info = {"assigned_partitions": 0, "last_error": str(e)}
            return False

    def _tail_loop(self):
        assigned = False
        while not self._stop.is_set():
            if not assigned:
                assigned = self._assign()
                if not assigned:
                    self._consumer.poll(0)   # delivers queued error callbacks
                    time.sleep(5)
                    continue
            try:
                msg = self._consumer.poll(1.0)
            except Exception as e:
                log.warning("poll error: %s", e)
                time.sleep(2)
                continue
            if msg is None:
                continue
            if msg.error():
                err = msg.error()
                self._record_error("consume", err.name(), err.str(), err.fatal())
                continue
            self._on_message(msg)

    def _on_message(self, msg):
        topic = msg.topic()
        now = time.time()
        ts_type, ts_ms = msg.timestamp()
        key = msg.key().decode("utf-8", "replace") if msg.key() else None
        raw = msg.value()
        record = {
            "topic": topic,
            "partition": msg.partition(),
            "offset": msg.offset(),
            "timestamp": ts_ms / 1000 if ts_ms and ts_ms > 0 else now,
            "received_at": now,
            "key": key,
            "size": len(raw) if raw else 0,
            "payload": render_payload(raw),
        }
        with self._lock:
            self.buffers[topic].append(record)
            self.last_msg_ts[topic] = now
            self.rate_times[topic].append((now, record["size"]))
            if topic in cfg.ERROR_TOPICS:
                self.error_times[topic].append(now)
        self._correlate(topic, msg.partition(), msg.offset(), record["timestamp"], key, raw)
        self._publish({"type": "message", "data": record})

    def _correlate(self, topic, partition, offset, ts, key, raw):
        if not self.correlator.handles(topic):
            return
        with self._bf_lock:
            if not self._backfill_done.is_set():   # hold live messages until history is loaded
                if len(self._live_buffer) < 100000:
                    self._live_buffer.append((topic, partition, offset, ts, key, raw))
                return
        self.correlator.ingest(topic, partition, offset, ts, key, raw)

    def _backfill(self):
        """Load the last CORRELATION_WINDOW_SECONDS of the transaction and outcome topics (transactions
        first, so outcomes can attach to them). Read-only; separate consumer; no commits."""
        corr = self.correlator
        if not corr.enabled:
            self._backfill_done.set()
            return
        self.backfill_info["state"] = "running"
        consumer = None
        try:
            consumer = Consumer({**_kafka_conf(self._error_cb("backfill")),
                                 "group.id": cfg.GROUP_ID + "-backfill", "enable.auto.commit": False})
            start_ms = int((time.time() - cfg.CORRELATION_WINDOW_SECONDS) * 1000)
            topics = sorted(corr.tx_topics) + sorted(corr.success_topics | corr.error_topics)
            for t in topics:
                if self._stop.is_set():
                    return
                tm = consumer.list_topics(t, timeout=15).topics.get(t)
                if tm is None or tm.error is not None:
                    continue
                found = consumer.offsets_for_times([TopicPartition(t, p, start_ms) for p in tm.partitions], timeout=15)
                starts, ends = [], {}
                for tp in found:
                    low, high = consumer.get_watermark_offsets(TopicPartition(t, tp.partition), timeout=10)
                    first = high if tp.offset < 0 else max(tp.offset, low)   # -1: nothing newer than start_ms
                    if first < high:
                        starts.append(TopicPartition(t, tp.partition, first))
                        ends[tp.partition] = high - 1
                if not starts:
                    continue
                consumer.assign(starts)
                pending, n, deadline = set(ends), 0, time.time() + 180
                while pending and time.time() < deadline and n < cfg.BACKFILL_MAX_MESSAGES and not self._stop.is_set():
                    m = consumer.poll(1.0)
                    if m is None:
                        continue
                    if m.error():
                        self._record_error("backfill", m.error().name(), m.error().str())
                        continue
                    _, ts_ms = m.timestamp()
                    corr.ingest(t, m.partition(), m.offset(), ts_ms / 1000 if ts_ms and ts_ms > 0 else time.time(),
                                m.key().decode("utf-8", "replace") if m.key() else None, m.value())
                    n += 1
                    self.backfill_info["messages"] += 1
                    if m.offset() >= ends[m.partition()]:
                        pending.discard(m.partition())
                consumer.unassign()
            self.backfill_info["state"] = "done"
        except Exception as e:
            log.exception("backfill failed")
            self.backfill_info.update(state="failed", error=f"{type(e).__name__}: {e}")
        finally:
            self.backfill_info["finished_at"] = time.time()
            with self._bf_lock:
                buffered, self._live_buffer = self._live_buffer, []
                self._backfill_done.set()
            for item in buffered:   # dedup in the correlator handles any overlap with the backfill
                corr.ingest(*item)
            if consumer:
                try:
                    consumer.close()
                except Exception:
                    pass

    def transactions(self, node: str | None = None) -> dict:
        return {**self.correlator.summary(node=node), "backfill": dict(self.backfill_info)}

    # ---------- periodic checks ----------
    def _check_loop(self):
        while not self._stop.is_set():
            t0 = time.time()
            try:
                self._run_checks()
                self.check_info["last_exception"] = None
                self.check_info["cycles_completed"] += 1
                self._step("idle (waiting for next cycle)")
            except Exception:
                log.exception("check cycle failed")
                self.check_info["last_exception"] = (
                    f"during step '{self.check_info['step']}': {traceback.format_exc()[-800:]}")
                self._status = {**self._status, "overall": "crit", "state": "check cycle failed (see /diagnostics)"}
            self.check_info["last_duration_s"] = round(time.time() - t0, 2)
            self._stop.wait(cfg.CHECK_INTERVAL)

    def _group_lags(self, md_topics: dict) -> dict[str, dict[str, int]]:
        """Return {topic: {group: lag}} for WATCH_GROUPS plus (optionally) auto-discovered groups."""
        out: dict[str, dict[str, int]] = {t: {} for t in cfg.TOPICS}
        now = time.time()
        own = {cfg.GROUP_ID, cfg.GROUP_ID + "-meta"}
        watch = [g for g in cfg.WATCH_GROUPS if g not in own]
        scan = self.AUTO_DISCOVER and now - self._discovered_at >= self.DISCOVERY_INTERVAL
        info = self.discovery_info
        info["enabled"] = self.AUTO_DISCOVER
        if scan:
            try:
                res = self._admin.list_consumer_groups(request_timeout=15).result(timeout=20)
                for e in (res.errors or []):
                    self._record_error("list_consumer_groups", type(e).__name__, str(e))
                listed = [g for g in res.valid if g.group_id not in own]
                info["groups_in_cluster"] = len(listed)
                listed = listed[: self.MAX_GROUPS]
                self.group_states = {g.group_id: getattr(g.state, "name", str(g.state)) for g in listed}
                candidates = list(dict.fromkeys(watch + [g.group_id for g in listed]))
                info["error"] = None
            except Exception as e:
                self._record_error("list_consumer_groups", type(e).__name__, str(e))
                info["error"] = f"{type(e).__name__}: {e}"
                scan = False
                self._discovered_at = now - self.DISCOVERY_INTERVAL + 60  # retry in ~1 min
                candidates = list(dict.fromkeys(watch + sorted(self._discovered)))
        else:
            candidates = list(dict.fromkeys(watch + sorted(self._discovered)))

        offsets = self._fetch_offsets(candidates)
        found: set[str] = set()
        for group, tps in offsets.items():
            per_topic: dict[str, int] = {}
            for tp in tps:
                if tp.error is not None:
                    self._record_error(f"group:{group}", tp.error.name(), tp.error.str())
                    continue
                if tp.topic not in out or tp.offset < 0:
                    continue
                try:
                    _, high = self._meta_consumer.get_watermark_offsets(
                        TopicPartition(tp.topic, tp.partition), timeout=10)
                except Exception as e:
                    self._record_error("watermarks", type(e).__name__, str(e))
                    continue
                per_topic[tp.topic] = per_topic.get(tp.topic, 0) + max(0, high - tp.offset)
            if per_topic:
                found.add(group)
            for t, lag in per_topic.items():
                out[t][group] = lag
        if scan:
            self._discovered = found
            self._discovered_at = now
            info.update({"last_run": now, "groups_scanned": len(candidates), "groups_found": sorted(found)})
        return out

    def _fetch_offsets(self, groups: list[str]) -> dict[str, list]:
        """Committed offsets for many groups (one admin request per group, issued concurrently)."""
        if not groups:
            return {}
        out: dict[str, list] = {}
        futs = {}
        # The client supports only ONE group per call; issue them all, then collect (they run in parallel).
        for g in groups:
            try:
                futs.update(self._admin.list_consumer_group_offsets(
                    [ConsumerGroupTopicPartitions(g)], request_timeout=30))
            except Exception as e:
                self._record_error(f"group:{g}", type(e).__name__, str(e))
        for g, f in futs.items():
            try:
                out[g] = f.result(timeout=35).topic_partitions
            except Exception as e:
                self._record_error(f"group:{g}", type(e).__name__, str(e))
        return out

    def _run_checks(self):
        now = time.time()
        connected = True
        self.metadata_error = None
        self._step("fetching cluster metadata")
        try:
            md = self._admin.list_topics(timeout=10)
            md_topics = md.topics
        except Exception as e:
            log.warning("broker unreachable: %s", e)
            connected, md_topics = False, {}
            self.metadata_error = str(e)
        self._admin.poll(0)  # delivers queued error callbacks
        self._meta_consumer.poll(0)
        # Independent DNS/TCP/TLS probe: always at first, then whenever broker is unreachable.
        if not connected or self.network_checked_at is None:
            self._step("network probe")
            self.network = probe_bootstrap()
            self.network_checked_at = time.time()
        self._step("consumer group lag")

        lags = self._group_lags(md_topics) if connected else {t: {} for t in cfg.TOPICS}
        th = Thresholds(cfg.EXPECTED_PARTITIONS, cfg.STALE_WARN_SECONDS, cfg.STALE_CRIT_SECONDS,
                        cfg.LAG_WARN, cfg.LAG_CRIT)
        results = []
        for t in cfg.TOPICS:
            tm = md_topics.get(t)
            parts = len(tm.partitions) if tm is not None and tm.error is None else None
            md_err, md_hint = None, None
            if parts is None:
                if not connected:
                    md_err = "broker unreachable"
                    md_hint = next((n["hint"] for n in self.network if n.get("hint")), None) or next(
                        (e["hint"] for e in self.diagnostics()["client_errors"] if e["hint"]), None)
                elif tm is None:
                    md_err = "UNKNOWN_TOPIC_OR_PART: topic absent from metadata"
                    md_hint = hint_for("UNKNOWN_TOPIC", "")
                else:
                    md_err = f"{tm.error.name()}: {tm.error.str()}"
                    md_hint = hint_for(tm.error.name(), tm.error.str())
            end_offset, stats = None, {}
            if parts:
                try:
                    self._step(f"topic stats for {t}")
                    stats = self._topic_stats(t, tm, now)
                    end_offset = stats.get("end_offset")
                except Exception as e:
                    self._record_error("topic_stats", type(e).__name__, f"{t}: {e}")
            with self._lock:
                et = self.error_times[t]
                while et and et[0] < now - cfg.ERROR_WINDOW_SECONDS:
                    et.popleft()
                rt = self.rate_times[t]
                while rt and rt[0][0] < now - 60:
                    rt.popleft()
                msgs_60 = len(rt)
                bytes_60 = sum(b for _, b in rt)
                tail_ts = self.last_msg_ts[t]
                probe_ts = stats.get("newest_message_ts")
                last_ts = max([x for x in (tail_ts, probe_ts) if x], default=None)
                snap = TopicSnapshot(
                    name=t, partitions=parts, last_message_ts=last_ts,
                    under_replicated=stats.get("under_replicated_partitions", 0),
                    offline_partitions=stats.get("offline_partitions", 0),
                    first_seen_ts=self.started, recent_error_msgs=len(et),
                    total_end_offset=end_offset, lag_by_group=lags.get(t, {}),
                    metadata_error=md_err, hint=md_hint,
                )
            r = evaluate_topic(snap, th, now, t in cfg.ERROR_TOPICS, t in cfg.ACTIVE_TOPICS)
            r.update(stats)
            r["lag_group_states"] = {g: self.group_states.get(g) for g in r["lag"]}
            r["msgs_per_sec_1m"] = round(msgs_60 / 60, 3)
            r["bytes_per_sec_1m"] = round(bytes_60 / 60, 1)
            results.append(r)

        overall = worst(*[r["status"] for r in results]) if connected else "crit"
        self._status = {
            "overall": overall, "checked_at": now, "broker_connected": connected,
            "state": "ok" if connected else "broker unreachable",
            "uptime_seconds": int(now - self.started), "topics": results,
        }
        self._publish({"type": "status", "data": self.status})

    # ---------- per-topic stats ----------
    AUTO_DISCOVER = os.getenv("AUTO_DISCOVER_GROUPS", "true").lower() in ("1", "true", "yes")
    DISCOVERY_INTERVAL = int(os.getenv("GROUP_DISCOVERY_INTERVAL_SECONDS", "300"))
    MAX_GROUPS = int(os.getenv("MAX_DISCOVERED_GROUPS", "200"))
    PROBE_INTERVAL = int(os.getenv("PROBE_INTERVAL_SECONDS", "60"))
    CONFIG_INTERVAL = 600
    CONFIG_KEYS = ("retention.ms", "retention.bytes", "cleanup.policy", "min.insync.replicas", "max.message.bytes")

    def _probe_ts(self, topic: str, starts: dict[int, int], last_offsets: dict[int, int] | None,
                  timeout: float = 5.0) -> dict[int, float]:
        """Read messages from `starts`; return {partition: message timestamp (s)}.
        If last_offsets is given, keep reading until that offset (so we get the newest message);
        otherwise take the first message per partition (the oldest)."""
        c = self._meta_consumer
        c.assign([TopicPartition(topic, p, o) for p, o in starts.items()])
        got: dict[int, float] = {}
        pending = set(starts)
        deadline = time.time() + timeout
        try:
            while pending and time.time() < deadline:
                m = c.poll(0.5)
                if m is None:
                    continue
                if m.error():
                    self._record_error("probe", m.error().name(), m.error().str())
                    continue
                p = m.partition()
                _, ts = m.timestamp()
                if ts and ts > 0:
                    got[p] = ts / 1000
                if m.value() is not None:
                    self._sizes[topic].append(len(m.value()))
                if last_offsets is None or m.offset() >= last_offsets[p]:
                    pending.discard(p)
        finally:
            c.unassign()
        return got

    def _topic_configs(self, topic: str) -> dict:
        cached = self._cfg_cache.get(topic)
        if cached and time.time() - cached["at"] < self.CONFIG_INTERVAL:
            return cached["values"]
        from confluent_kafka.admin import ConfigResource
        res = ConfigResource(ConfigResource.Type.TOPIC, topic)
        values: dict = {}
        try:
            entries = self._admin.describe_configs([res])[res].result(timeout=10)
            values = {k: entries[k].value for k in self.CONFIG_KEYS if k in entries}
        except Exception as e:
            self._record_error("describe_configs", type(e).__name__, f"{topic}: {e}")
        self._cfg_cache[topic] = {"at": time.time(), "values": values}
        return values

    def _topic_stats(self, t: str, tm, now: float) -> dict:
        parts, offline, urp = [], 0, 0
        for pid, pm in sorted(tm.partitions.items()):
            low, high = self._meta_consumer.get_watermark_offsets(TopicPartition(t, pid), timeout=5)
            if pm.leader is None or pm.leader < 0:
                offline += 1
            if len(pm.isrs) < len(pm.replicas):
                urp += 1
            parts.append({"partition": pid, "leader": pm.leader, "replicas": len(pm.replicas),
                          "in_sync": len(pm.isrs), "low": low, "high": high, "messages": high - low})

        # Newest / oldest message timestamps (cached; refreshed when offsets move and PROBE_INTERVAL elapsed).
        cache = self._ts_cache.setdefault(t, {"at": 0.0, "parts": {}})
        if now - cache["at"] >= self.PROBE_INTERVAL or not cache["parts"]:
            self._step(f"probing message timestamps for {t}")
            live = [p for p in parts if p["high"] > p["low"]]
            newest = self._probe_ts(
                t, {p["partition"]: max(p["low"], p["high"] - 3) for p in live},
                {p["partition"]: p["high"] - 1 for p in live}) if live else {}
            old_needed = [p for p in live
                          if cache["parts"].get(p["partition"], {}).get("low") != p["low"]]
            oldest = self._probe_ts(t, {p["partition"]: p["low"] for p in old_needed}, None) if old_needed else {}
            for p in live:
                e = cache["parts"].setdefault(p["partition"], {})
                if p["partition"] in newest:
                    e["newest"] = newest[p["partition"]]
                if p["partition"] in oldest:
                    e["oldest"], e["low"] = oldest[p["partition"]], p["low"]
            cache["at"] = now
        for p in parts:
            e = cache["parts"].get(p["partition"], {})
            p["newest_message_ts"], p["oldest_message_ts"] = e.get("newest"), e.get("oldest")

        end_offset = sum(p["high"] for p in parts)
        total = sum(p["messages"] for p in parts)
        newest_ts = max((p["newest_message_ts"] for p in parts if p["newest_message_ts"]), default=None)
        oldest_ts = min((p["oldest_message_ts"] for p in parts if p["oldest_message_ts"]), default=None)

        hist = self._offset_hist[t]
        hist.append((now, end_offset))
        while hist and hist[0][0] < now - 300:
            hist.popleft()
        rate = None
        if len(hist) >= 2 and hist[-1][0] > hist[0][0] and hist[-1][1] >= hist[0][1]:
            rate = round((hist[-1][1] - hist[0][1]) / (hist[-1][0] - hist[0][0]), 3)

        with self._lock:
            pool = list(self._sizes[t]) + [r["size"] for r in self.buffers[t]]
        avg = sum(pool) / len(pool) if pool else None
        return {
            "end_offset": end_offset,
            "total_messages": total,
            "newest_message_ts": newest_ts,
            "oldest_message_ts": oldest_ts,
            "data_span_seconds": int(newest_ts - oldest_ts) if newest_ts and oldest_ts else None,
            "produced_msgs_per_sec_5m": rate,
            "avg_message_bytes": round(avg, 1) if avg else None,
            "est_size_bytes": int(avg * total) if avg else None,
            "est_size_note": f"estimate: avg message size ({len(pool)} samples) x message count; "
                             "exact retained bytes need the Confluent Cloud Metrics API" if avg else None,
            "under_replicated_partitions": urp,
            "offline_partitions": offline,
            "config": self._topic_configs(t),
            "partition_details": parts,
        }

    # ---------- pub/sub for SSE ----------
    def _publish(self, event: dict):
        if not self._loop:
            return
        def _put():
            for q in list(self.subscribers):
                try:
                    q.put_nowait(event)
                except asyncio.QueueFull:
                    pass  # slow client; drop
        self._loop.call_soon_threadsafe(_put)

    def recent(self, topic: str, n: int = 10, timeout: float = 8.0) -> list[dict]:
        """Last `n` messages of a topic across all partitions, metadata only (no payload), newest first.
        Uses a short-lived consumer with manual assignment: no group membership, no commits."""
        c = Consumer({**_kafka_conf(self._error_cb("recent")), "group.id": cfg.GROUP_ID + "-recent",
                      "enable.auto.commit": False})
        out: list[dict] = []
        try:
            md = c.list_topics(topic, timeout=10)
            tm = md.topics.get(topic)
            if tm is None or tm.error is not None:
                return []
            starts, ends = [], {}
            for p in tm.partitions:
                low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
                if high > low:
                    starts.append(TopicPartition(topic, p, max(low, high - n)))
                    ends[p] = high - 1
            if not starts:
                return []
            c.assign(starts)
            pending = set(ends)
            deadline = time.time() + timeout
            while pending and time.time() < deadline:
                m = c.poll(0.5)
                if m is None:
                    continue
                if m.error():
                    self._record_error("recent", m.error().name(), m.error().str())
                    continue
                ts_type, ts_ms = m.timestamp()
                out.append({
                    "topic": topic, "partition": m.partition(), "offset": m.offset(),
                    "timestamp": ts_ms / 1000 if ts_ms and ts_ms > 0 else None,
                    "timestamp_type": {1: "CreateTime", 2: "LogAppendTime"}.get(ts_type),
                    "size": len(m.value()) if m.value() else 0,
                    "key": (m.key().decode("utf-8", "replace")[:100] if m.key() else None),
                })
                if m.offset() >= ends[m.partition()]:
                    pending.discard(m.partition())
        finally:
            try:
                c.close()
            except Exception:
                pass
        out.sort(key=lambda r: (r["timestamp"] or 0, r["offset"]), reverse=True)
        return out[:n]

    def snapshot(self, topic: str, n: int) -> list[dict]:
        with self._lock:
            return list(self.buffers[topic])[-n:]
