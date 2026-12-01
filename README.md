# STAC topic healthcheck

Read-only healthcheck and live view for STAC Kafka topics on Confluent Cloud. It reports per-topic
health (freshness, errors, replication, consumer lag), message counts and timestamps, and a live
message tail.

See [HOW_IT_WORKS.md](HOW_IT_WORKS.md) for the architecture and the full configuration reference.

## Run

```
cp .env.example .env     # then set the broker, API key/secret, and TOPICS
docker compose up --build
```

`.env.example` lists every setting with its default; the full reference is in
[HOW_IT_WORKS.md](HOW_IT_WORKS.md). Confluent Cloud API keys need `KAFKA_SASL_MECHANISM=PLAIN`.

Open http://localhost:8080. Rebuild after changing code or the UI; restart after changing `.env`.

## Endpoints

| Path | Purpose |
|---|---|
| `/` | Web UI: status grid, partition details, live tail |
| `/healthz` | Liveness |
| `/readyz` | Readiness (broker reachable, first check done); 503 otherwise |
| `/status` | Per-topic JSON report; 503 if `crit` (`?strict=true` also 503 on `warn`) |
| `/snapshot/{topic}?n=50` | Last N messages seen since startup (truncated, redacted) |
| `/stream` | Server-Sent Events (`status`, `message`) |

## What is checked

- **metadata / partitions**: topic exists, partition count equals `EXPECTED_PARTITIONS`.
- **replication**: under-replicated or leaderless partitions.
- **freshness** (all topics by default): newest message age against `STALE_WARN_SECONDS` / `STALE_CRIT_SECONDS`.
- **errors** (only topics listed in `ERROR_TOPICS`, empty by default): warn if any message arrived within `ERROR_WINDOW_SECONDS`.
- **lag**: for `WATCH_GROUPS` plus automatically discovered consumer groups, against `LAG_WARN` / `LAG_CRIT`.

## Required Kafka ACLs

`Describe` and `Read` on the topics, `Describe` on consumer groups, and optionally `DescribeConfigs`
on the topics (for retention and cleanup policy display).

## Development

```
pip install -r requirements.txt pytest httpx
python -m pytest tests
```

Tests use fake Kafka clients and need no broker.
