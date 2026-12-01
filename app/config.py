import os


def _list(name: str, default: str) -> list[str]:
    return [s.strip() for s in os.getenv(name, default).split(",") if s.strip()]


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256")
SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "")
SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "")
SSL_CA_LOCATION = os.getenv("KAFKA_SSL_CA_LOCATION", "")

GROUP_ID = os.getenv("HEALTHCHECK_GROUP_ID", "stac-healthcheck")

TOPICS = _list("TOPICS", "")
# Optional: topics expected to be quiet; any new message => warn. Empty by default,
# so every topic (including *.errors) is treated the same.
ERROR_TOPICS = _list("ERROR_TOPICS", "")
# Topics whose freshness is checked. Default: all topics. Set empty to disable freshness checks.
ACTIVE_TOPICS = _list("ACTIVE_TOPICS", ",".join(t for t in TOPICS if t not in ERROR_TOPICS))
# Consumer groups whose lag we report (comma-separated). Empty = skip lag checks.
WATCH_GROUPS = _list("WATCH_GROUPS", "")

EXPECTED_PARTITIONS = int(os.getenv("EXPECTED_PARTITIONS", "6"))
STALE_WARN_SECONDS = int(os.getenv("STALE_WARN_SECONDS", "600"))
STALE_CRIT_SECONDS = int(os.getenv("STALE_CRIT_SECONDS", "3600"))
LAG_WARN = int(os.getenv("LAG_WARN", "1000"))
LAG_CRIT = int(os.getenv("LAG_CRIT", "10000"))
ERROR_WINDOW_SECONDS = int(os.getenv("ERROR_WINDOW_SECONDS", "900"))

CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL_SECONDS", "20"))
BUFFER_SIZE = int(os.getenv("BUFFER_SIZE", "200"))
PAYLOAD_MAX_CHARS = int(os.getenv("PAYLOAD_MAX_CHARS", "500"))
REDACT_FIELDS = [f.lower() for f in _list("REDACT_FIELDS", "password,secret,token,authorization,api_key")]

# --- Transaction -> outcome correlation (defaults derive from topic name suffixes) ---
TRANSACTION_TOPICS = _list("TRANSACTION_TOPICS", ",".join(t for t in TOPICS if t.endswith(".transactions")))
SUCCESS_TOPICS = _list("SUCCESS_TOPICS", ",".join(t for t in TOPICS if t.endswith(".success")))
OUTCOME_ERROR_TOPICS = _list("OUTCOME_ERROR_TOPICS", ",".join(t for t in TOPICS if t.endswith(".errors")))
STUCK_AFTER_SECONDS = int(os.getenv("STUCK_AFTER_SECONDS", "900"))
CORRELATION_WINDOW_SECONDS = int(os.getenv("CORRELATION_WINDOW_SECONDS", "86400"))  # also the startup backfill depth
CORRELATION_MAX_TRACKED = int(os.getenv("CORRELATION_MAX_TRACKED", "50000"))
BACKFILL_MAX_MESSAGES = int(os.getenv("BACKFILL_MAX_MESSAGES", "200000"))  # per topic
