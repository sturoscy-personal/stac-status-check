"""Pure health-evaluation logic (no Kafka dependency, easy to test)."""
from dataclasses import dataclass, field

OK, WARN, CRIT = "ok", "warn", "crit"
_RANK = {OK: 0, WARN: 1, CRIT: 2}


def worst(*levels: str) -> str:
    return max(levels, key=lambda l: _RANK[l]) if levels else OK


@dataclass
class TopicSnapshot:
    name: str
    partitions: int | None = None          # None => metadata unavailable
    last_message_ts: float | None = None   # epoch seconds of newest message seen
    first_seen_ts: float = 0.0             # when collector started watching
    recent_error_msgs: int = 0             # messages seen within error window
    total_end_offset: int | None = None
    lag_by_group: dict[str, int] = field(default_factory=dict)
    under_replicated: int = 0
    offline_partitions: int = 0
    metadata_error: str | None = None      # reason metadata is unavailable (error name/text)
    hint: str | None = None


@dataclass
class Thresholds:
    expected_partitions: int
    stale_warn: int
    stale_crit: int
    lag_warn: int
    lag_crit: int


def evaluate_topic(s: TopicSnapshot, th: Thresholds, now: float,
                   is_error_topic: bool, is_active_topic: bool) -> dict:
    checks: list[dict] = []

    def add(name: str, status: str, detail: str):
        checks.append({"check": name, "status": status, "detail": detail})

    # Partitions / metadata
    if s.partitions is None:
        detail = s.metadata_error or "topic not found or metadata unavailable"
        add("metadata", CRIT, detail + (f" -> {s.hint}" if s.hint else ""))
    elif s.partitions != th.expected_partitions:
        add("partitions", WARN, f"{s.partitions} partitions, expected {th.expected_partitions}")
    else:
        add("partitions", OK, f"{s.partitions} partitions")

    # Replication health
    if s.offline_partitions:
        add("replication", CRIT, f"{s.offline_partitions} partition(s) without a leader")
    elif s.under_replicated:
        add("replication", WARN, f"{s.under_replicated} under-replicated partition(s)")

    # Freshness (active topics only)
    if is_active_topic:
        ref = s.last_message_ts if s.last_message_ts else s.first_seen_ts
        age = max(0.0, now - ref)
        never = s.last_message_ts is None
        suffix = " (none since healthcheck started)" if never else ""
        if age >= th.stale_crit:
            add("freshness", CRIT, f"no messages for {int(age)}s{suffix}")
        elif age >= th.stale_warn:
            add("freshness", WARN, f"no messages for {int(age)}s{suffix}")
        else:
            add("freshness", OK, f"last message {int(age)}s ago" if not never else f"waiting{suffix}")

    # Error topics
    if is_error_topic:
        if s.recent_error_msgs > 0:
            add("errors", WARN, f"{s.recent_error_msgs} error message(s) in window")
        else:
            add("errors", OK, "no recent errors")

    # Consumer lag
    for group, lag in s.lag_by_group.items():
        if lag >= th.lag_crit:
            add(f"lag[{group}]", CRIT, f"lag {lag}")
        elif lag >= th.lag_warn:
            add(f"lag[{group}]", WARN, f"lag {lag}")
        else:
            add(f"lag[{group}]", OK, f"lag {lag}")

    return {
        "topic": s.name,
        "status": worst(*[c["status"] for c in checks]),
        "checks": checks,
        "partitions": s.partitions,
        "last_message_ts": s.last_message_ts,
        "end_offset": s.total_end_offset,
        "lag": s.lag_by_group,
    }
