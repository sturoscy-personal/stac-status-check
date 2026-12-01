from app.health import Thresholds, TopicSnapshot, evaluate_topic

TH = Thresholds(expected_partitions=6, stale_warn=600, stale_crit=3600, lag_warn=1000, lag_crit=10000)
NOW = 100_000.0


def ev(snap, error=False, active=True):
    return evaluate_topic(snap, TH, NOW, error, active)


def test_healthy_active_topic():
    r = ev(TopicSnapshot("t", partitions=6, last_message_ts=NOW - 5, first_seen_ts=NOW - 9999))
    assert r["status"] == "ok"


def test_stale_warn_and_crit():
    base = dict(partitions=6, first_seen_ts=NOW - 99999)
    assert ev(TopicSnapshot("t", last_message_ts=NOW - 700, **base))["status"] == "warn"
    assert ev(TopicSnapshot("t", last_message_ts=NOW - 4000, **base))["status"] == "crit"


def test_no_messages_yet_uses_start_time():
    r = ev(TopicSnapshot("t", partitions=6, last_message_ts=None, first_seen_ts=NOW - 30))
    assert r["status"] == "ok"
    r = ev(TopicSnapshot("t", partitions=6, last_message_ts=None, first_seen_ts=NOW - 5000))
    assert r["status"] == "crit"


def test_error_topic_quiet_vs_noisy():
    quiet = ev(TopicSnapshot("e", partitions=6, first_seen_ts=0), error=True, active=False)
    assert quiet["status"] == "ok"
    noisy = ev(TopicSnapshot("e", partitions=6, first_seen_ts=0, recent_error_msgs=3), error=True, active=False)
    assert noisy["status"] == "warn"


def test_missing_topic_is_crit():
    assert ev(TopicSnapshot("t", partitions=None, last_message_ts=NOW, first_seen_ts=0))["status"] == "crit"


def test_partition_mismatch_warns():
    assert ev(TopicSnapshot("t", partitions=3, last_message_ts=NOW, first_seen_ts=0))["status"] == "warn"


def test_replication_health():
    base = dict(partitions=6, last_message_ts=NOW, first_seen_ts=0)
    assert ev(TopicSnapshot("t", under_replicated=1, **base))["status"] == "warn"
    assert ev(TopicSnapshot("t", offline_partitions=1, **base))["status"] == "crit"


def test_lag_thresholds():
    s = TopicSnapshot("t", partitions=6, last_message_ts=NOW, first_seen_ts=0, lag_by_group={"g": 5000})
    assert ev(s)["status"] == "warn"
    s.lag_by_group = {"g": 20000}
    assert ev(s)["status"] == "crit"
