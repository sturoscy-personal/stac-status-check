"""Transaction -> outcome correlation (pure logic, no Kafka)."""
import json

from app.correlator import Correlator

TX, OK, ERR = "env.transactions", "env.west.success", "env.east.errors"
K = "CMIP6.DCPP.IPSL.IPSL-CM6A-LR.x.v1"
NOW = 10_000.0


def corr(**kw):
    return Correlator([TX], [OK], [ERR], stuck_after=kw.pop("stuck_after", 900), **kw)


def tx(event_id="e1", method="POST"):
    return json.dumps({"data": {"payload": {"item_id": K, "method": method, "collection_id": "CMIP6"}},
                       "metadata": {"event_id": event_id, "auth": {"requester_data": {"sub": "secret"}}}}).encode()


def outcome(orig_event_id=None):
    v = {"data": {"payload": {"item_id": K}}, "metadata": {"event_id": "o1"}}
    if orig_event_id:
        v["original_event"] = {"event_id": orig_event_id, "offset": 1, "partition": 0}
    return json.dumps(v).encode()


def state(c, now=NOW):
    return {i["event_id"]: i["state"] for i in c.list(now=now)}


def test_success_by_event_id_and_latency():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    c.ingest(OK, 0, 1, 9004.5, K, outcome("e1"), now=NOW)
    assert state(c) == {"e1": "succeeded"}
    assert c.list(now=NOW)[0]["latency_seconds"] == 4.5
    assert c.summary(NOW)["latency_seconds"]["median"] == 4.5


def test_pending_then_stuck():
    c = corr(stuck_after=600)
    c.ingest(TX, 0, 1, 9800, K, tx("e1"), now=NOW)
    assert state(c, NOW) == {"e1": "pending"}
    assert state(c, NOW + 700) == {"e1": "stuck"}


def test_failed_and_mixed():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    c.ingest(ERR, 0, 1, 9010, K, outcome("e1"), now=NOW)
    assert state(c) == {"e1": "failed"}
    c.ingest(OK, 0, 2, 9020, K, outcome("e1"), now=NOW)
    assert state(c) == {"e1": "mixed"}


def test_key_fallback_matches_oldest_pending_first():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    c.ingest(TX, 0, 2, 9100, K, tx("e2", "PATCH"), now=NOW)
    c.ingest(OK, 0, 1, 9110, K, outcome(), now=NOW)       # no original_event -> by key, oldest pending
    assert state(c, 9200) == {"e1": "succeeded", "e2": "pending"}
    c.ingest(OK, 0, 2, 9120, K, outcome(), now=NOW)
    assert state(c) == {"e1": "succeeded", "e2": "succeeded"}


def test_second_site_attaches_to_latest_when_none_pending():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    c.ingest(OK, 0, 1, 9010, K, outcome(), now=NOW)
    c.ingest(ERR, 0, 1, 9020, K, outcome(), now=NOW)
    assert state(c) == {"e1": "mixed"}
    assert c.summary(NOW)["unmatched_outcomes"] == 0


def test_orphan_outcome_counted():
    c = corr()
    c.ingest(OK, 0, 1, 9000, "unknown.key", outcome("nope"), now=NOW)
    s = c.summary(NOW)
    assert s["unmatched_outcomes"] == 1 and s["tracked"] == 0
    assert s["unmatched_by_topic"] == {OK: 1} and s["unmatched_samples"][0]["site"] == "west"


def test_duplicates_ignored_and_bad_json_tolerated():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)            # same topic/partition/offset
    c.ingest(TX, 0, 2, 9001, "badkey", b"not json", now=NOW)
    s = c.summary(NOW)
    assert s["tracked"] == 2 and s["parse_errors"] == 1


def test_retention_and_cap_evict_oldest():
    c = corr(retention=1000)
    c.ingest(TX, 0, 1, 8000, K, tx("old"), now=NOW)            # older than retention
    c.ingest(TX, 0, 2, 9500, K, tx("new"), now=NOW)
    assert state(c) == {"new": "pending"}
    c2 = corr(max_tracked=2)
    for i in range(4):
        c2.ingest(TX, 0, i, 9000 + i, f"k{i}", tx(f"e{i}"), now=NOW)
    assert c2.summary(NOW)["tracked"] == 2


def test_no_pii_kept_and_filters():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    assert "secret" not in json.dumps(c.list(now=NOW))
    assert c.list(state="succeeded", now=NOW) == [] and len(c.list(state="stuck", now=NOW)) == 1
    assert len(c.list(key=K, now=NOW)) == 1 and c.list(key="other", now=NOW) == []


def test_node_filter():
    c = Correlator([TX], [OK, "env.east.success"], [ERR], stuck_after=900)
    c.ingest(TX, 0, 1, 9000, "a", tx("e1"), now=NOW)
    c.ingest(TX, 0, 2, 9001, "b", tx("e2"), now=NOW)
    c.ingest(TX, 0, 3, 9990, "c", tx("e3"), now=NOW)                 # pending, no node yet
    c.ingest(OK, 0, 1, 9005, "a", outcome("e1"), now=NOW)            # west success
    c.ingest(ERR, 0, 1, 9006, "b", outcome("e2"), now=NOW)           # east error
    c.ingest("env.east.success", 0, 1, 9007, "zz", outcome("nope"), now=NOW)   # east orphan
    assert c.nodes == ["east", "west"]
    west, east, allv = c.summary(NOW, "west"), c.summary(NOW, "east"), c.summary(NOW)
    assert west["counts"]["succeeded"] == 1 and west["tracked"] == 1 and west["counts"]["pending"] == 0
    assert east["counts"]["failed"] == 1 and east["tracked"] == 1
    assert east["unmatched_outcomes"] == 1 and west["unmatched_outcomes"] == 0 and allv["unmatched_outcomes"] == 1
    assert allv["tracked"] == 3 and allv["counts"]["pending"] == 1
    assert [i["event_id"] for i in c.list(node="west", now=NOW)] == ["e1"]
    assert c.summary(NOW, "nowhere")["tracked"] == 0


def test_attention_hides_succeeded_and_ranks_by_severity():
    c = corr()
    c.ingest(TX, 0, 1, 9000, "ok", tx("e_ok"), now=NOW)
    c.ingest(TX, 0, 2, 9001, "bad", tx("e_bad"), now=NOW)
    c.ingest(TX, 0, 3, 9002, "mix", tx("e_mix"), now=NOW)
    c.ingest(TX, 0, 4, 9990, "new", tx("e_pend"), now=NOW)       # pending
    c.ingest(TX, 0, 5, 9003, "stk", tx("e_stuck"), now=NOW)      # stuck (no outcome, old)
    c.ingest(OK, 0, 1, 9005, "ok", outcome("e_ok"), now=NOW)
    c.ingest(ERR, 0, 1, 9006, "bad", outcome("e_bad"), now=NOW)
    c.ingest(OK, 0, 2, 9007, "mix", outcome("e_mix"), now=NOW)
    c.ingest(ERR, 0, 2, 9008, "mix", outcome("e_mix"), now=NOW)
    got = [(i["event_id"], i["state"]) for i in c.list(state="attention", now=NOW)]
    assert got == [("e_stuck", "stuck"), ("e_bad", "failed"), ("e_mix", "mixed"), ("e_pend", "pending")]
    assert len(c.list(state="attention", limit=2, now=NOW)) == 2
    assert len(c.list(now=NOW)) == 5                              # no state = everything


def test_pagination():
    c = corr()
    for i in range(45):
        c.ingest(TX, 0, i, 9000 + i, f"k{i}", tx(f"e{i}"), now=NOW)       # all stuck (old, no outcome)
    p1 = c.list_page(state="attention", limit=20, offset=0, now=NOW)
    p3 = c.list_page(state="attention", limit=20, offset=40, now=NOW)
    assert p1["total"] == 45 and len(p1["items"]) == 20 and len(p3["items"]) == 5
    assert p1["items"][0]["event_id"] == "e44"                            # newest first
    ids = [i["event_id"] for off in (0, 20, 40) for i in c.list_page("attention", limit=20, offset=off, now=NOW)["items"]]
    assert len(set(ids)) == 45
    assert c.list_page(state="attention", limit=20, offset=100, now=NOW)["items"] == []


def test_problem_summaries():
    c = Correlator([TX], [OK, "env.east.success"], [ERR], stuck_after=900)   # nodes: east, west
    c.ingest(TX, 0, 1, 9000, "ok", tx("e_ok"), now=NOW)
    c.ingest(TX, 0, 2, 9001, "bad", tx("e_bad"), now=NOW)
    c.ingest(TX, 0, 3, 9002, "mix", tx("e_mix"), now=NOW)
    c.ingest(TX, 0, 4, 9990, "new", tx("e_pend"), now=NOW)
    c.ingest(TX, 0, 5, 9003, "stk", tx("e_stuck"), now=NOW)
    c.ingest(OK, 0, 1, 9005, "ok", outcome("e_ok"), now=NOW)
    c.ingest(ERR, 0, 1, 9006, "bad", outcome("e_bad"), now=NOW)                  # east error
    c.ingest(OK, 0, 2, 9007, "mix", outcome("e_mix"), now=NOW)                   # west success
    c.ingest(ERR, 0, 2, 9008, "mix", outcome("e_mix"), now=NOW)                  # east error
    p = {i["event_id"]: i["problem"] for i in c.list(now=NOW)}
    assert p["e_ok"] is None
    assert "Stuck" in p["e_stuck"] and "after 17m" in p["e_stuck"] and "threshold 15m" in p["e_stuck"]
    assert p["e_pend"].startswith("Pending") and "in 15m" in p["e_pend"]
    assert "error from east" in p["e_bad"] and "No outcome yet from: west" in p["e_bad"]
    assert "success from west" in p["e_mix"] and "error from east" in p["e_mix"]
    assert "partition 0, offset 5" in p["e_stuck"]


def test_error_reason_captured_and_shown():
    c = corr()
    c.ingest(TX, 0, 1, 9000, K, tx("e1"), now=NOW)
    err = {"original_event": {"event_id": "e1"}, "error": {
        "status": 409, "type": "ItemAlreadyExists", "title": "x already exists",
        "detail": json.dumps({"code": "ItemAlreadyExistsError", "description": "Item X in collection C already exists"})}}
    c.ingest(ERR, 0, 1, 9001, K, json.dumps(err).encode(), now=NOW)
    item = c.list(now=NOW)[0]
    assert item["outcomes"][0]["reason"] == "409 ItemAlreadyExists: Item X in collection C already exists"
    assert "Reason (east): 409 ItemAlreadyExists" in item["problem"]


def test_error_reason_tolerates_odd_shapes():
    from app.correlator import _reason
    assert _reason(None) is None and _reason("str") is None and _reason({}) is None
    assert _reason({"status": 500, "detail": "plain text"}) == "500: plain text"
    assert _reason({"title": "t"}) == "t"
    assert len(_reason({"detail": "x" * 1000})) == 241
