"""Auto-discovery of consumer groups against a fake admin client."""
from types import SimpleNamespace as NS

from confluent_kafka import TopicPartition

from app import config as cfg
from app.collector import Collector

T = cfg.TOPICS[0]


class Fut:
    def __init__(self, v=None, exc=None): self.v, self.exc = v, exc
    def result(self, timeout=None):
        if self.exc:
            raise self.exc
        return self.v


class FakeAdmin:
    def __init__(self):
        self.listed = 0
        self.offset_calls = []

    def list_consumer_groups(self, **kw):
        self.listed += 1
        valid = [NS(group_id=g, state=NS(name="STABLE")) for g in ("ingest", "other", "stac-healthcheck")]
        return Fut(NS(valid=valid, errors=[]))

    def list_consumer_group_offsets(self, reqs, **kw):
        if len(reqs) != 1:  # mirrors confluent-kafka's real restriction
            raise ValueError("Currently we support listing offsets for a single consumer group only")
        groups = [r.group_id for r in reqs]
        self.offset_calls.append(groups)
        data = {
            "ingest": [TopicPartition(T, 0, 40), TopicPartition(T, 1, 60)],
            "other": [TopicPartition("unrelated.topic", 0, 5)],
            "pinned": [TopicPartition(T, 0, 100)],
        }
        return {g: Fut(NS(topic_partitions=data.get(g, []))) for g in groups}


class FakeMeta:
    def get_watermark_offsets(self, tp, timeout=None): return 0, 100


def make(watch=()):
    c = Collector()
    c._admin, c._meta_consumer = FakeAdmin(), FakeMeta()
    cfg.WATCH_GROUPS[:] = list(watch)
    return c


def test_discovers_only_groups_on_our_topics_and_skips_own():
    c = make()
    lags = c._group_lags({})
    assert lags[T] == {"ingest": (100 - 40) + (100 - 60)}
    assert c.discovery_info["groups_found"] == ["ingest"]
    assert ["stac-healthcheck"] not in c._admin.offset_calls
    assert sorted(g for call in c._admin.offset_calls for g in call) == ["ingest", "other"]
    assert c.group_states["ingest"] == "STABLE"
    assert not c.client_errors


def test_discovery_is_cached_between_cycles():
    c = make()
    c._group_lags({})
    c._group_lags({})
    assert c._admin.listed == 1
    assert c._admin.offset_calls[2:] == [["ingest"]]  # only known groups re-queried (first scan made 2 calls)


def test_watch_groups_always_included_and_disable_flag():
    c = make(watch=["pinned"])
    assert c._group_lags({})[T]["pinned"] == 0
    c2 = make()
    c2.AUTO_DISCOVER = False
    assert c2._group_lags({})[T] == {}
    assert c2._admin.listed == 0
    cfg.WATCH_GROUPS[:] = []
