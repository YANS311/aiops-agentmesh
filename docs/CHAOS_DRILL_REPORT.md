# Chaos SIGKILL Drill Report

- **Drill ID**: `79fe5ff5`
- **Timestamp**: `2026-12-02 03:08:01 UTC`
- **Compose File**: `docker-compose.prod.yml`
- **Result**: **PASS**

## Load Storm Metrics
| Metric | Value |
| :--- | :---: |
| Total Concurrent Webhooks | 35 (20 dedup + 15 unique) |
| HTTP 200 Success | 35 / 35 |
| HTTP 5xx / Network Errors | 0 |
| P95 Webhook Latency | 3413.1 ms |
| Throughput | 7.3 req/s |
| SIGKILL Container Restart Time | 3.75 s |
| Full Distributed Convergence Time | 36.40 s |

## 4 Production Invariants
| Invariant | Observed | Status |
| :--- | :---: | :---: |
| Duplicate fingerprint maps to 1 Incident | `dedup_incidents=1`, `http_500=0` | PASS |
| Zero stuck / zombie tasks | `running=0`, `queued=0` | PASS |
| Transactional Outbox drained | `outbox_pending=0` | PASS |
| Redis Streams zero PEL lag | `XPENDING=0` | PASS |
