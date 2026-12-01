# How the STAC topic healthcheck works

A single read-only Python service (FastAPI + `confluent-kafka`) that watches a set of Kafka topics on Confluent Cloud, evaluates their health, and serves the result as JSON,  and a live web page.

Files:

| File | Role |
|---|---|
| `app/collector.py` | Both background threads, per-topic stats, group discovery, error capture |
| `app/health.py` | Pure evaluation logic (thresholds to ok/warn/crit); unit-tested without Kafka |
| `app/config.py` | All settings, read from environment variables |
| `app/main.py` | HTTP API and SSE stream |
| `app/static/index.html` | Single-page UI |

## What each thread does

**Tail thread (real-time view).** Assigns every partition of every watched topic directly at the latest
offset, with no consumer-group membership and no offset commits, so it never affects real consumers. Each
message is stored as metadata plus a payload truncated to `PAYLOAD_MAX_CHARS`, with `REDACT_FIELDS`
masked in JSON. It lands in a ring buffer (`BUFFER_SIZE`) and is pushed to browsers over SSE. This only
sees messages that arrive after startup.

**Check thread (health).** Every `CHECK_INTERVAL_SECONDS` (default 20) it runs one cycle:

1. Fetch cluster metadata (topics, partitions, leaders, replicas, in-sync replicas).
2. If the broker is unreachable (or on the first cycle), run a DNS to TCP to TLS probe of each bootstrap server.
3. Compute consumer-group lag (see below).
4. For each topic, gather stats (see below) and evaluate the checks.
5. Publish the new status.

The check thread has its own consumer so its blocking calls can never stall the tail thread.

## Per-topic data

| Field | Source |
|---|---|
| Partitions, leader, replicas, in-sync | Cluster metadata |
| Low / high offset, message count | Watermark offsets. Count = sum of (high - low); end offset = sum of high |
| Newest / oldest message time | Reads the last few messages and the first message of each partition. Refreshed at most every `PROBE_INTERVAL_SECONDS` (60) and cached. These are the producer's message timestamps |
| Data span | Newest minus oldest message time (about the retention in effect) |
| Produced/s (5m) | Change in end offset over the last 5 minutes |
| Avg message size, **est. size** | Mean of sampled message sizes times message count. This is an **estimate** |
| Retention, cleanup policy, min ISR | `describe_configs`, cached 10 minutes. Needs the DescribeConfigs ACL; shows blank if denied |
| Last message (health) | Newer of the tail's last message and the probed newest message, so it is correct right after startup |

Exact retained bytes are not available over the Kafka protocol (Confluent's console gets them from the
Metrics API, which this service does not use).

## Health checks

Each topic gets a status of `ok`, `warn`, or `crit`. The worst check wins, and the overall status is the worst topic.

| Check | Applies to | warn | crit |
|---|---|---|---|
| metadata | all | partition count differs from `EXPECTED_PARTITIONS` | topic missing or metadata error (reason and hint shown) |
| replication | all | under-replicated partitions | partition without a leader |
| freshness | all topics by default (`ACTIVE_TOPICS`) | no message for `STALE_WARN_SECONDS` (600) | no message for `STALE_CRIT_SECONDS` (3600) |
| errors | only topics in `ERROR_TOPICS` (empty by default) | any message within `ERROR_WINDOW_SECONDS` (900) | n/a |
| lag | each consumer group with offsets on the topic | lag >= `LAG_WARN` (1000) | lag >= `LAG_CRIT` (10000) |

Broker unreachable forces overall `crit`. Quiet-by-design topics (for example a low-traffic integration
topic) will read `crit` on freshness; raise the stale thresholds or leave it out of `ACTIVE_TOPICS`.
Error topics get no special treatment unless you list them in `ERROR_TOPICS`.

## Consumer groups and lag

Lag = topic end offset minus the group's committed offset, summed over partitions.

- **`WATCH_GROUPS`**: groups you name explicitly; always checked.
- **Auto-discovery** (`AUTO_DISCOVER_GROUPS=true`): every `GROUP_DISCOVERY_INTERVAL_SECONDS` (300) it lists all
  groups in the cluster (capped at `MAX_DISCOVERED_GROUPS`, 200), fetches each one's committed offsets (one
  request per group, issued concurrently, because the client allows one group per call), and keeps groups
  with offsets on your topics. Between scans only those groups plus `WATCH_GROUPS` are re-queried.
- The healthcheck's own groups are excluded. The UI shows `group (state): lag`; an `Empty` group with
  growing lag usually means a consumer stopped.

## Endpoints

| Path | Purpose |
|---|---|
| `/healthz` | Liveness: process is up |
| `/readyz` | Readiness: broker reachable and first cycle complete (else 503) |
| `/status` | Full per-topic report. 503 if `crit`; `?strict=true` also 503 on `warn` |
| `/snapshot/{topic}?n=50` | Last N messages seen since startup |
| `/stream` | Server-Sent Events (`status`, `message`) |
| `/metrics` | `stac_topic_status`, `stac_topic_msgs_per_sec`, `stac_topic_lag`, `stac_overall_status` |
| `/` | Web UI; click a topic row for partition table, config, and filtered live tail |

## Required permissions (Kafka ACLs)

- Topics: `Describe`, `Read`
- Consumer groups: `Describe`
- Topic configs: `DescribeConfigs` (optional)

## Configuration reference

All via environment variables. Copy `.env.example` to `.env` (git-ignore it; it holds credentials) and edit.
Defaults below apply when a variable is unset.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker list |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` | Set `PLAIN` for Confluent Cloud API keys (`.env.example` does) |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | empty | Credentials |
| `KAFKA_SSL_CA_LOCATION` | empty | CA bundle path inside the container |
| `KAFKA_DEBUG` | empty | librdkafka debug contexts, e.g. `security,broker` |
| `TOPICS` | see `config.py` | Comma-separated topic names |
| `ERROR_TOPICS` | empty | Optional: expected quiet; any message warns, freshness skipped |
| `ACTIVE_TOPICS` | all topics except `ERROR_TOPICS` | Freshness is checked on these (set empty to disable) |
| `WATCH_GROUPS` | empty | Consumer groups always checked for lag |
| `AUTO_DISCOVER_GROUPS` | `true` | Discover groups with offsets on the topics |
| `GROUP_DISCOVERY_INTERVAL_SECONDS` | `300` | |
| `MAX_DISCOVERED_GROUPS` | `200` | |
| `EXPECTED_PARTITIONS` | `6` | |
| `STALE_WARN_SECONDS` / `STALE_CRIT_SECONDS` | `600` / `3600` | Freshness thresholds |
| `LAG_WARN` / `LAG_CRIT` | `1000` / `10000` | Lag thresholds |
| `ERROR_WINDOW_SECONDS` | `900` | |
| `CHECK_INTERVAL_SECONDS` | `20` | |
| `PROBE_INTERVAL_SECONDS` | `60` | Newest-message timestamp refresh |
| `BUFFER_SIZE` | `200` | Messages kept per topic for the live view |
| `PAYLOAD_MAX_CHARS` | `500` | Payload truncation |
| `REDACT_FIELDS` | `password,secret,token,authorization,api_key` | JSON keys masked |
| `HEALTHCHECK_GROUP_ID` | `stac-healthcheck` | Group id used by the service's own consumers |