# headway: architecture

## Goal

Detect transit service problems (stalled vehicles, buses bunching, late trips,
service gaps) from live GTFS-Realtime feeds within seconds, turn them into
plain-English rider alerts, and show them in a live web console, with every
step measurable and safe to restart.

## Data source

MBTA (Boston) GTFS-Realtime, open, no API key:

| Feed | URL | Used for |
|---|---|---|
| VehiclePositions | https://cdn.mbta.com/realtime/VehiclePositions.pb | where each vehicle is, which trip it serves |
| TripUpdates | https://cdn.mbta.com/realtime/TripUpdates.pb | predicted arrival at upcoming stops |
| Static GTFS | https://cdn.mbta.com/MBTA_GTFS.zip | routes, stops, scheduled times, shapes |

Use is governed by the MassDOT Developers License Agreement. We poll no faster
than every 10 seconds and identify ourselves with a User-Agent.

## Components

```mermaid
flowchart LR
  F[MBTA GTFS-RT feeds] -->|poll every 10 s| I[ingester · Go]
  I -->|vehicle.positions<br/>key = vehicle_id| K[(Redpanda / Kafka)]
  I -->|trip.updates<br/>key = trip_id| K
  K --> P[processor · Go<br/>consumer group]
  P -->|upsert by incident_id| DB[(PostgreSQL)]
  P -->|incidents| K
  P -.->|undecodable| DLQ[(*.dlq topics)]
  K --> A[alerter · Go]
  A -->|structured JSON, 3 s budget| LLM[LLM API]
  A -->|on timeout / invalid output| T[template fallback]
  A --> DB
  DB --> API[api · Go<br/>REST + server-sent events]
  API --> W[web · Next.js + TypeScript]
  W -. schema and migrations: Drizzle .-> DB
  I & P & A & API -->|/metrics| PR[Prometheus] --> G[Grafana]
```

| Component | Milestone | Responsibility |
|---|---|---|
| feedprobe | M1 | one-shot check that the feeds work and what they contain |
| ingester | M2 | poll feeds, drop duplicate and stale reports, publish keyed events, record raw snapshots |
| schema + migrations | M3 | Drizzle (TypeScript) owns the Postgres schema; Go services use plain SQL |
| processor | M3–M4 | per-vehicle and per-route state, incident detection, idempotent writes |
| alerter | M5 | LLM-written rider alerts with schema validation, timeout and fallback; eval set |
| api + web | M6 | live incident feed and route reliability pages |
| hardening | M7 | integration tests, chaos test, metrics dashboards, container images in CI |

## Delivery guarantees

- **Kafka keys:** positions are keyed by `vehicle_id`, so all reports for one
  vehicle land in one partition, in order. Per-vehicle state needs that order.
- **At-least-once, effectively once:** the processor commits Kafka offsets only
  after its database write succeeds. A crash replays some messages, and replays
  are harmless because every incident has a deterministic `incident_id`
  (hash of type, route, direction and time window) and is written with
  `INSERT ... ON CONFLICT DO UPDATE`.
- **Poison messages** go to a `.dlq` topic with the error attached, instead of
  blocking the partition.
- **Duplicate feed reports:** GTFS-RT feeds repeat a vehicle's last report until
  it sends a new one. The ingester drops a report if `(vehicle_id, timestamp)`
  matches the last one it published. Trip updates have no reliable per-trip
  timestamp, so they are compared by a hash of their deterministic encoding.
- **Stale vehicles:** a vehicle whose report trails the feed header by more than
  5 minutes has stopped reporting (MBTA keeps such vehicles in the feed for hours)
  and is not published.
- **Ingester never loses a poll silently:** dedupe state advances only after Kafka
  acknowledges the batch, so a failed publish is retried in full on the next poll.
  The franz-go producer is idempotent, so its own retries do not create duplicates,
  and a 30 s deadline on each produce keeps a dead broker from hanging the poll
  loop. (franz-go's own delivery timeout counts from the record timestamp, which
  is the vehicle's report time, so it would fail any report older than the timeout.)

## Stall detection (M3)

A vehicle is **stalled** when it is assigned to a trip, is not at the first stop
of that trip, and has stayed within 50 m of where it stopped for 5 minutes or more.

- **Distance is measured from an anchor:** the position where the vehicle last
  moved, stored in `vehicle_tracks`. Comparing each report with the previous one
  would miss a bus creeping 10 m per report.
- **Layovers are excluded using the schedule:** vehicles routinely wait several
  minutes near either end of a trip. Measured on live MBTA data before this rule,
  34 of 38 stall alerts (89%) were within 2 stops of a trip end, at terminals
  such as Medford/Tufts and Riverside or at bus garages. A would-be stall within
  2 stops of either end of its scheduled trip is now suppressed and counted in
  `headway_processor_stalls_suppressed_total`. Stop sequence numbers alone cannot
  do this, because MBTA numbers stops 10, 20, 30..., so a trip can start at
  sequence 310. Trips missing from the schedule fall back to treating only
  sequence 0 or 1 as a trip start. `make stall-report` reruns the measurement.
- **Starting a new trip resets the anchor**, so a bus that finishes one trip and
  waits for its next is not carried over as one long stall.
- **One stall, one incident:** the id is `stalled:<vehicle>:<moved_at>`. Later
  reports of the same stall update `last_seen_at`; moving out of the radius sets
  `resolved_at`.
- **Silent vehicles:** a vehicle that stops reporting cannot be judged. After 10
  minutes without a report its stall is closed with `resolution = 'silent'` at its
  last report. "Now" is the newest report in the feed, not the wall clock, so a
  replay expires exactly what live processing would have, and a feed outage does
  not mass-close every stall. If the vehicle returns still stuck, the same
  incident reopens.
- **Known gaps, measured in M4:** long dwells at major stations, detours, and GPS
  drift near tall buildings can produce false stalls. The thresholds are flags so
  they can be tuned against hand-labelled cases.

## Static schedule (M4a)

`cmd/gtfsload` downloads MBTA's static GTFS and replaces the `gtfs_*` tables in a
single transaction, streaming rows with Postgres `COPY`. Readers see the old
schedule or the new one, never a mix, and a malformed file leaves the previous
schedule untouched. Times are stored as seconds after midnight of the service
day, because GTFS writes a trip that runs past midnight as `25:10:00`. On a
synthetic feed of MBTA's size (2 million stop times) a load takes under 10
seconds.

## Lateness (M4b)

The processor also consumes `trip.updates`. For each trip it takes the next
stop with a predicted time and compares it with that stop's scheduled time:

- **Service-day arithmetic:** GTFS times are seconds after the start of the
  service day, defined as noon minus 12 hours in the agency's timezone, not
  midnight. On the day clocks change, counting from midnight puts every trip an
  hour off. A trip running past midnight is written `25:10:00` and belongs to the
  previous service date, which comes from the trip's `start_date`.
- **Late incidents with hysteresis:** a trip opens a `late` incident at 5 minutes
  late and closes it (`resolution = 'cleared'`) only once it is under 3 minutes,
  so a trip hovering near one threshold does not flap open and closed. The
  incident id is `late:<trip>:<service date>`; a trip that recovers and falls
  behind again reopens the same incident. Trips that leave the feed close as
  `silent`.
- **Skipped on purpose:** canceled, added and unscheduled trips (no schedule to
  compare with), predictions for stops missing from the loaded schedule, and
  delays over 3 hours, which mean the trip was matched to the wrong service date.

Trips missing from the schedule, such as the `ADDED-...` trips MBTA assigns to
Green Line trains outside the timetable, have no stop count to measure. For
those, a vehicle is laying over when its stop belongs to a station where the
route's scheduled trips start or end. Stations are compared rather than
platforms, because a terminal like Boston College has separate arrival and
departure platforms. This was found live: a Green Line B train on an added
trip sat at Boston College for over 4 hours and stayed a stall alert.

A vehicle whose stall is already open and that is now in the layover zone has
its stall closed (`resolution = 'cleared'`). Without this, a stall opened
before the rule existed stayed open for hours while the train sat at its
terminal: live, a Green Line B train at Boston College reached 164 minutes.

### Stalls must also fall behind schedule

After the layover rule, 6 of the next 10 stall alerts were Silver Line SL3 buses
waiting 6 to 10 minutes at Airport. The schedule shows 0 seconds of planned wait
there, so the hold cannot be read from `gtfs_stop_times`. Instead a would-be
stall is ignored when its trip's delay, published within the last two minutes,
is under 2 minutes: a vehicle holding while on schedule is not a problem. When no
recent delay is known the alert stands. Each stall records the trip delay in
`detail.delay_seconds`.

### Measuring stall accuracy

`cmd/stalleval` replays the ingester's recordings (`recordings/vehicles` and
`recordings/trips`, one file per feed snapshot) through the same `rules.apply`
and `inLayoverZone` code the processor runs, and computes every trip's delay
over time from the recorded predictions and the loaded schedule. Each stall
episode is then labelled by what happened to its trip:

- **real**: the trip lost at least 2 minutes between the moment the vehicle
  stopped moving and the moment it moved on, and was at least 2 minutes behind
  schedule by then;
- **false**: the delay is known at both ends and that did not happen;
- **unknown**: the trip had no fresh delay at one end.

It reports alerts, precision and the share of real stalls kept for three rule
sets: none, the layover rule, and layover plus the on-schedule rule.

The on-schedule rule and the label both read trip delays, so they are not
independent. The rule only sees the delay at the moment of the alert, while the
label compares the delay before the vehicle stopped with the delay after it
moved, which the rule cannot know. The layover rule uses only the schedule, so
its numbers carry no such overlap.

The same replay splits late trips by whether a vehicle was driving the trip
when it crossed 5 minutes. The rest were late before departure: MBTA predicts
their first stop late because the vehicle assigned to them is still on an
earlier trip. The processor records the same split live as
`detail.vehicle_on_trip` on each late incident.

### Why replays are safe

The processor commits Kafka offsets only after the Postgres transaction for the
batch commits. A crash in between replays the batch, and every replayed report
has `reported_at <= vehicle_tracks.reported_at`, so it is recognised as outdated
and skipped before touching incidents. The integration test replays a full
stream and asserts that nothing changes.

If Postgres is down, the processor retries the batch with backoff and does not
poll or commit, so no record is skipped. A record that cannot be decoded goes to
`vehicle.positions.dlq` with the error and its source offset in headers.

## Failure modes we will test (M7)

| Failure | Expected behaviour | How we prove it |
|---|---|---|
| processor killed mid-stream | resumes from last committed offset, no missed or duplicate incidents | chaos test: kill -9 during a replay of recorded feeds, compare incident sets |
| feed returns 5xx / garbage / times out | ingester logs, counts the error, retries with backoff, keeps running | unit tests with a fake feed server (started in M1) |
| LLM slow, down, or returns invalid JSON | alert still published from the template within the budget | alerter tests with a fake LLM |
| Postgres down | processor stops committing offsets, catches up when it returns | integration test with containers |

## Decisions

- **Redpanda over Apache Kafka locally:** same Kafka API and client libraries, one
  container, starts in seconds. Nothing in the code is Redpanda-specific.
- **Go for every backend service:** matches the target roles and keeps one
  toolchain for the pipeline.
- **Drizzle owns migrations:** the schema is versioned in one place, and the web
  app gets typed queries. Go services read and write with SQL against that schema.
- **Record and replay:** the ingester can save raw feed snapshots to disk, so tests
  and benchmarks run on real recorded data without hitting the live feed.

## Rider alerts (M5)

`cmd/alerter` turns open incidents into one alert per route, the way an agency
publishes them ("SL1: delays of about 20 minutes"), rather than one message
per late bus.

**Level-triggered, not event-driven.** Every 15 seconds the alerter computes
what each route's alert should say from the open incidents, compares it with
the last version it wrote, and writes a new version only when something
riders would act on changed: the level (clear, minor, major), the typical delay
in 5-minute steps, or the number of stopped vehicles. A missed pass or a
restart loses nothing, because the next pass reads the same state. Changes
within a level wait at least 5 minutes, so an alert does not reword itself
every poll; a worsening level goes out at once. "Back to normal" goes out only
after the route has stayed below the threshold for 5 minutes: on the first
live run, a route hovering at the threshold reached version 15 in about an
hour, one alert every few minutes.

**When a route gets an alert.** Two or more trips that are at least 5 minutes
late right now with a vehicle on them, or any stopped vehicle. A late incident
stays open until its trip is under 3 minutes late, so recovering trips are left
out of the count rather than producing "delays of about 3 minutes". A single late bus is
normal service. Trips predicted to leave late are mentioned in the text but do
not raise an alert on their own. Major means a typical delay of 15 minutes or
two stopped vehicles.

**The LLM writes the words, never the facts.** The model (Claude Haiku by
default) gets a small JSON object with the route's facts and nothing else, and
returns a headline and body. Before the text is used it must:

- start with the route name exactly as given;
- fit 70 characters for the headline and 240 for the body;
- contain no number, in digits or words, that is not in the facts (the main
  guard against invented delays);
- state no cause (traffic, weather, police...), since the facts never include one.

Otherwise, or when the call takes over 4 seconds, fails, or the LLM is turned
off, the alert is written from a template. Every row records which one wrote it
and why (`source`, `fallback_reason`) along with the facts, so any alert can be
checked later. Three API failures in a row pause the LLM for 2 minutes, so an
outage costs one timeout per pause instead of one per alert. Rejected text does
not count toward the pause: it means the model wrote something wrong, not that
the API is down.

**Outbox to Kafka.** `rider_alerts` is both the record of every version and
the outbox. A version is written to Postgres first and published to
`rider.alerts` (keyed by route, so a route's versions stay in order) on the
same pass or a later one, then marked published. A Kafka outage delays alerts
instead of losing them. A crash after Kafka acknowledges but before the row is
marked sends the version again, so consumers drop duplicates by `alert_id`.

**One writer.** The alerter holds a Postgres advisory lock for its lifetime; a
second copy waits until the first stops. If the database connection that holds
the lock drops, the lock goes with it, which is acceptable on one machine and
would need a lease with a heartbeat across several.

## Console (M6)

`cmd/api` serves the console from Postgres, and `console/` (Next.js) shows it:
a map of every vehicle on a trip, colored by status, the active rider alerts,
and the open incidents. Clicking an incident flies the map to it.

**What is live and what is polled.** New rider alerts reach the browser as
server-sent events within a second of being published: the API tails
`rider.alerts` from its end and fans each message out to every open console,
and the console then refreshes its alert list. The header counts are pushed
the same way every 10 seconds. Vehicle positions and incidents are fetched
every 10 seconds, about as often as MBTA's feed changes, which keeps the API
stateless and the browser code small.

**Slow browsers are dropped, not waited on.** Each console has a 32-event
buffer. One that falls behind is disconnected so it cannot hold up the others;
EventSource reconnects by itself and starts again from fresh REST data.

**"In service" is relative to the feed.** Vehicles count as in service if they
reported within 2 minutes of the newest report, not of the wall clock, so a
stalled feed shows its last state and its age (in red past 2 minutes) instead
of an empty map.

**Shutdown.** Event streams never end on their own, so every request shares
the server's context: Ctrl+C closes open streams and `Shutdown` returns at once
instead of waiting out its timeout.

## Running it and watching it (M7)

**Images.** `deploy/Dockerfile` builds every Go service into one image:
static binaries on distroless, no shell, running as a non-root user. The
console has its own image built from Next.js's standalone output. CI builds
both on every push and publishes them to GitHub Container Registry from `main`.

**Three ways to run.** `make up` starts only Redpanda and Postgres, for running
services with `go run` while developing. `make observe` adds Prometheus and
Grafana scraping those processes on the host. `make stack` runs everything in
containers, with restart policies, on the same ports.

**What is measured.** Each service serves Prometheus metrics. The Grafana
dashboard (`deploy/grafana/dashboards/headway.json`, at http://localhost:3001)
shows feed age, consumer lag, latency from MBTA publishing a snapshot to it
being durable in Postgres, Kafka produce time, incidents opened and resolved,
why would-be stalls were suppressed, alerts by who wrote them, LLM response
time and why alerts fell back to the template. The processor reports its own
consumer lag from the high watermarks Kafka returns with each fetch, and the
time of its last committed batch, so a stuck processor is visible even when
nothing errors.

**What pages.** `deploy/prometheus/rules.yml` has nine rules: a stale feed,
failing polls, a processor behind or stuck, a slow pipeline, alerts stuck in
the outbox, a stuck alerter, the LLM falling back for most alerts, and a
service not answering.

**Chaos test.** `scripts/chaos.sh` breaks the containerized stack one piece at
a time (SIGKILL the processor, freeze Postgres, stop Kafka, SIGKILL the
alerter), measures how long the processor takes to return to its normal lag,
and checks the promises above: no new dead letters, no processor crash while
Postgres is frozen, every service still running after Kafka returns, no
duplicate alert versions, and an empty outbox afterwards. Results go to
`docs/chaos-results.md`.
