# headway

Real-time transit reliability from live GTFS-Realtime feeds. headway streams
every MBTA vehicle position into Kafka, detects service problems as they happen
(stalled vehicles, bunched buses, late trips, service gaps), writes plain-English
rider alerts with an LLM that falls back to templates when it is slow or wrong,
and shows it all in a live web console.

**Status:** Milestone 7 of 8 (container images, Prometheus and Grafana, alert rules, chaos test).
See [docs/architecture.md](docs/architecture.md) for the design.

## Quickstart

Requirements: Go 1.24+, Node 20+, Docker (with Docker Compose v2).

```bash
make setup   # download dependencies, writes go.sum
make test    # vet + unit tests with the race detector
make probe   # fetch the live MBTA feeds once and print a summary
make up      # start Redpanda (Kafka API) and Postgres, wait until healthy
make migrate # apply the Drizzle migrations to Postgres
make schedule   # download MBTA's static GTFS and load it
make ingest  # stream both feeds into Kafka every 10 s, record raw snapshots
make process # in another terminal: consume vehicle.positions, detect stalls
make incidents  # open stalls, totals by kind
make late       # live delay distribution and the routes with the most late trips
make evaluate SINCE='2026-12-27 23:30'  # replay recordings, score every stall alert
make alert      # run the alert writer (LLM if ANTHROPIC_API_KEY is set)
make alerts     # latest alert per route, and who wrote them
make peek-alerts  # the rider.alerts topic
make api        # JSON + live event stream for the console on :8080
make console    # the console on http://localhost:3000
make observe    # Prometheus (:9090) and Grafana (:3001) for services run with go run
make stack      # everything in containers, with Prometheus and Grafana
make chaos      # break the stack on purpose; results in docs/chaos-results.md
make tracks     # vehicles tracked so far
make offsets # in another terminal: per-partition record counts
make peek    # first 5 vehicle records: partition/offset, key, size
make metrics # ingester and processor counters and latency histograms
make down
```

The ingester publishes protobuf-encoded GTFS-RT entities: `vehicle.positions`
keyed by vehicle id and `trip.updates` keyed by trip id, so each key's history
stays ordered within one partition.

## Milestones

| | Milestone | Done when |
|---|---|---|
| M1 | Design, repo, live feed probe | `make probe` prints live vehicles; `make up` is healthy; CI green |
| M2 | Ingester into Kafka | positions flow into `vehicle.positions`, duplicates dropped, metrics exposed |
| M3 | Schema + stalled/late detection | incidents in Postgres, idempotent under replay |
| M4 | Bunching and gaps with the static schedule | detections checked against hand-labelled cases |
| M5 | LLM rider alerts | structured output, timeout + fallback, eval set with accuracy and latency |
| M6 | API + Next.js console | live incident feed over server-sent events, route reliability pages |
| M7 | Hardening | integration tests, chaos test, Prometheus/Grafana, images built in CI |
| M8 | Results | measured latency, throughput and detection numbers in BENCHMARKS.md |

## Data

MBTA GTFS-Realtime feeds (no API key). Use is governed by the MassDOT Developers
License Agreement. headway polls no faster than every 10 seconds.

## License

MIT
