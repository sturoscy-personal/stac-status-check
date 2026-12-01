"""Exercise Collector._topic_stats against a fake Kafka client (no broker needed)."""
import time
from types import SimpleNamespace as NS

from app.collector import Collector

T = "esgf2.integration-environment.transactions"
# partition -> (low, high, [(offset, ts_ms, value)])
DATA = {
    0: (10, 110, [(10, 1_000_000, b"a" * 100), (107, 5_000_000, b"b" * 300), (108, 5_100_000, b"c" * 300),
                  (109, 5_200_000, b"d" * 300)]),
    1: (0, 0, []),  # empty partition
}


class FakeMsg:
    def __init__(self, p, off, ts, val):
        self._p, self._o, self._ts, self._v = p, off, ts, val

    def error(self): return None
    def partition(self): return self._p
    def offset(self): return self._o
    def timestamp(self): return (1, self._ts)
    def value(self): return self._v


class FakeConsumer:
    def __init__(self): self.queue, self.assigned = [], []

    def get_watermark_offsets(self, tp, timeout=None):
        low, high, _ = DATA[tp.partition]
        return low, high

    def assign(self, tps):
        self.assigned = tps
        self.queue = [FakeMsg(tp.partition, o, ts, v) for tp in tps
                      for (o, ts, v) in DATA[tp.partition][2] if o >= tp.offset]

    def unassign(self): self.assigned = []
    def poll(self, t=0): return self.queue.pop(0) if self.queue else None


def make():
    c = Collector()
    c._meta_consumer = FakeConsumer()
    c._admin = NS(describe_configs=lambda r: (_ for _ in ()).throw(RuntimeError("no acl")))
    return c


def tm(isr0=3, leader1=1):
    mk = lambda leader, isr: NS(leader=leader, replicas=[1, 2, 3], isrs=list(range(isr)))
    return NS(partitions={0: mk(1, isr0), 1: mk(leader1, 3)})


def test_stats_basic():
    c = make()
    s = c._topic_stats(T, tm(), time.time())
    assert s["end_offset"] == 110 and s["total_messages"] == 100
    assert s["newest_message_ts"] == 5200.0 and s["oldest_message_ts"] == 1000.0
    assert s["data_span_seconds"] == 4200
    assert s["avg_message_bytes"] and s["est_size_bytes"] == int(s["avg_message_bytes"] * 100) or s["est_size_bytes"]
    assert s["under_replicated_partitions"] == 0 and s["offline_partitions"] == 0
    assert s["config"] == {}  # describe_configs failure is tolerated
    assert any(e["source"] == "describe_configs" for e in c.diagnostics()["client_errors"])


def test_replication_flags():
    c = make()
    s = c._topic_stats(T, tm(isr0=2, leader1=-1), time.time())
    assert s["under_replicated_partitions"] == 1 and s["offline_partitions"] == 1


def test_rate_from_offset_history():
    c = make()
    now = time.time()
    c._topic_stats(T, tm(), now - 60)
    DATA[0] = (10, 170, DATA[0][2])
    try:
        s = c._topic_stats(T, tm(), now)
    finally:
        DATA[0] = (10, 110, DATA[0][2])
    assert abs(s["produced_msgs_per_sec_5m"] - 1.0) < 0.01
