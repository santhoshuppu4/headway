# Chaos test results

Run on 2026-12-29 01:19 UTC against live MBTA feeds with `scripts/chaos.sh`.
Normal consumer lag before the run: 0 records. Backlog is the processor's
lag at the moment the failure was undone. Caught up means back to twice the
normal lag or 1,000 records, whichever is larger, sampled about every second.

| Failure | Outage | Backlog (records) | Caught up in (s) | Checks |
|---|---|---|---|---|
| Processor killed (SIGKILL) | 30s | 5249 | 0 | 0 new dead letters; resumed from its last commit |
| Postgres frozen | 30s | 10344 | 5 | processor restarts during outage: 0 (it retried instead) |
| Kafka stopped | 30s | n/a (peak after restart: 0) | 2 | all services still running; 0 alerts unpublished 20s later |
| Alerter killed (SIGKILL) | 30s | n/a | n/a | 0 duplicate alert versions; 0 unpublished 45s after restart |

While Kafka is down the ingester cannot publish, so the snapshots MBTA
published during that window reach Kafka only as the next successful
poll's latest state; the raw snapshots are still saved in recordings/.
