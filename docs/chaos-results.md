# Chaos test results

Run on 2026-12-29 01:02 UTC against live MBTA feeds with `scripts/chaos.sh`.
Normal consumer lag before the run: 0 records. Recovered means back to
twice the normal lag, or 1,000 records, whichever is larger.

| Failure | Outage | Recovered in (s) | Peak lag (records) | Checks |
|---|---|---|---|---|
| Processor killed (SIGKILL) | 30s | 0 | 0 | 0 new dead letters; resumed from its last commit |
| Postgres frozen | 30s | 5 | 10225 | processor restarts during outage: 0 (retried instead) |
| Kafka stopped | 30s | 9 | 1406 | all services still running; 0 alerts still unpublished after 20s |
| Alerter killed (SIGKILL) | 30s | n/a | n/a | 0 duplicate alert versions; 0 unpublished 45s after restart |

While Kafka is down the ingester cannot publish, so the snapshots MBTA
published during that window reach Kafka only as the next successful
poll's latest state; the raw snapshots are still saved in recordings/.
