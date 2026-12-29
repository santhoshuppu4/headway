# Lookout

Real-time transit reliability on live MBTA data. Lookout streams every bus and
train position in Greater Boston through Kafka, catches vehicles that are stuck
and trips running late as it happens, writes plain-English rider alerts with an
LLM whose every sentence is checked against the facts, and shows it all on a
live map.

![The Lookout console: a dark map of Boston with every vehicle, rider alerts and open incidents](docs/console.png)

Live, 14 seconds: hovering vehicles for their delay, a new rider alert
arriving, and a stopped commuter rail train at Salem.

![Demo: the console updating live as a rider alert arrives and the map pans to a stopped train](docs/demo.webp)

## Results

Measured over 25 hours of live MBTA service (Dec 27–29, 2026). Details and
method in [BENCHMARKS.md](BENCHMARKS.md).

- **99.7% fewer false stall alerts** (9,262 to 25), raising precision from
  13.8% to 86.6%, while **98.1% of real mid-route stalls still raised an
  alert**. Scored by replaying the recorded feeds through the production rules.
- **About 2.5 s median, 7.3 s p99** from MBTA publishing a snapshot to its
  vehicles being durable in Postgres.
- **Every failure survived** in a chaos test against the live stack: after a
  30-second Postgres freeze the processor cleared a 10,344-record backlog in
  5 s, and a SIGKILLed processor lost no records. No duplicate alerts
  ([docs/chaos-results.md](docs/chaos-results.md)).
- **All 2,584 rider alert versions reached Kafka** through a transactional
  outbox; LLM text in 1.2 s on average, with a 4-second timeout and template
  fallback.

## How it works

```mermaid
flowchart LR
  MBTA[MBTA GTFS-Realtime<br/>vehicles + trip predictions] --> ING[ingester<br/>Go]
  ING -->|vehicle.positions<br/>trip.updates| K[(Kafka / Redpanda)]
  ING -.->|raw snapshots| REC[recordings/]
  K --> PROC[processor<br/>Go]
  PROC -->|stalls, late trips| PG[(Postgres)]
  GTFS[MBTA static schedule] --> PG
  PG --> AL[alerter<br/>Go + Claude Haiku]
  AL -->|outbox| K2[(rider.alerts)]
  PG --> API[API<br/>Go, server-sent events]
  K2 --> API
  API --> UI[console<br/>Next.js + Leaflet]
  REC --> EVAL[stalleval<br/>accuracy replay]
```

- **No lost or doubled data.** Kafka offsets are committed only after Postgres
  has the batch, and every write is idempotent with deterministic incident ids,
  so a crash or replay changes nothing.
- **Stalls that mean something.** A vehicle that sits still is ignored while it
  lays over near either end of its trip (found from the schedule, or from the
  route's terminal stations for trips missing from it) or holds while on
  schedule. Lateness uses hysteresis, opening at 5 minutes late and clearing
  under 3, so alerts do not flap.
- **The LLM writes words, never facts.** Claude Haiku gets only the route's
  facts. Text that invents a number, states a cause, names the wrong route or
  runs long is thrown away for a template. Repeated API failures pause the LLM
  instead of slowing every alert.
- **Measured, not assumed.** `stalleval` replays a day of recorded feeds through
  the same rule code and labels each stall by whether its trip actually lost
  time. Prometheus and Grafana cover every stage, with nine alert rules.

The full design is in [docs/architecture.md](docs/architecture.md).

## Run it

Requirements: Go 1.24+, Node 20+, Docker with Compose v2.

```bash
make setup      # dependencies
make up         # Redpanda and Postgres
make migrate    # schema
make schedule   # MBTA's static schedule (about 3.3 million stop times)
make stack      # ingester, processor, alerter, API, console, Prometheus, Grafana
```

Then open the console at http://localhost:3000 and Grafana at
http://localhost:3001. Set `ANTHROPIC_API_KEY` in your shell before `make stack`
for LLM-written alerts; without it, every alert uses the template.

To develop, run the services with `go run` instead: `make ingest`,
`make process`, `make alert`, `make api` and `make console`, each in its own
terminal, plus `make observe` for Prometheus and Grafana.

| Command | What it does |
|---|---|
| `make test` / `make test-integration` | unit tests; tests against Postgres |
| `make incidents` / `make late` / `make alerts` | what is open right now |
| `make evaluate SINCE='2026-12-27 23:30'` | replay recordings and score every stall alert |
| `make chaos` | break the running stack on purpose; writes `docs/chaos-results.md` |
| `make stack-down` / `make down` | stop everything |

## Layout

```
cmd/        ingester, processor, alerter, api, stalleval, gtfsload, feedprobe
internal/   gtfsrt, ingest, processor, schedule, alerts, api, topics, testdb
console/    Next.js console
web/        Drizzle schema and migrations (the database's source of truth)
deploy/     Dockerfile, Compose, Prometheus rules, Grafana dashboard
scripts/    chaos test, stall quality report
```

## Not built yet

Bunching and service-gap detection, and spotting MBTA predictions that stop
updating, which accounts for several of the remaining false stall alerts on
commuter rail.

## Data

MBTA GTFS-Realtime and GTFS feeds, no API key needed. Use is governed by the
MassDOT Developers License Agreement. Lookout polls no faster than every 10
seconds.

## License

MIT
