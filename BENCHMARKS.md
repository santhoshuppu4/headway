# Benchmarks

Everything here was measured on live MBTA data with the code in this repo,
running on one laptop under WSL2. Numbers are not rounded in Lookout's favor;
where a measurement has a known weakness, it is stated next to the number.

## Stall detection accuracy

**Window:** 2026-12-27 23:30 to 2026-12-29 00:37 UTC (25 h 7 min): 8,486
vehicle snapshots and 8,486 trip-prediction snapshots, every bus, subway,
light rail, commuter rail train and ferry MBTA reported.

**Method.** `make evaluate` replays the recordings through the same
`rules.apply` and layover code the processor runs live, and computes each
trip's delay over time from the recorded predictions and the loaded schedule.
Each stall episode (a vehicle within 50 m for 5+ minutes) is labelled:

- **real**: its trip lost at least 2 minutes while the vehicle sat still and was
  at least 2 minutes behind schedule when it moved on;
- **false**: the delay is known at both ends and that did not happen;
- **unknown**: no fresh delay at one end.

| Rules | Alerts | Real | False | Unknown | Precision |
|---|---:|---:|---:|---:|---:|
| None | 11,523 | 1,485 | 9,262 | 776 | 13.8% |
| Layover near trip ends | 331 | 166 | 128 | 37 | 56.5% |
| **+ ignore holds while on schedule (live)** | **212** | **161** | **25** | **26** | **86.6%** |

- False alerts fell **99.7%** (9,262 to 25); alert volume fell 98.2%.
- **Mid-route coverage: 158 of 161 real stalls (98.1%)** away from trip ends
  raised an alert, as a stall or through the trip's late alert.
- **Overall coverage: 1,016 of 1,485 real stalls (68.4%).** Of the 469 without
  an alert, 395 were at the first 2 stops of a trip, 71 at the last 2, and 3
  elsewhere: vehicles leaving a terminal 2 to 5 minutes late, below the
  5-minute bar a late alert needs, by design.

**Known weaknesses.**

- The on-schedule rule and the label both read trip delays. The rule only sees
  the delay when the alert would fire; the label compares the delay before the
  vehicle stopped with the delay after it moved, which the rule cannot know.
  The layover rule uses only the schedule, so its numbers carry no such overlap.
- 12 of the 25 remaining false alerts are commuter rail, and 9 of the 25 show
  the same delay before and after the stop (for example +93.1 and +93.1
  minutes). That fits a prediction that stopped updating while the train sat
  still, which would make those alerts real but unlabellable. They are counted
  as false anyway.

## Lateness

Over the same window, **4,407 trips reached 5 minutes late**: 3,416 (77.5%)
while a vehicle was driving them, and 991 (22.5%) before they started,
predicted late because their vehicle was still finishing an earlier trip. Live
late incidents record which of the two they are (`detail.vehicle_on_trip`), and
only running trips count toward a route alert.

## Pipeline latency and volume

From the processor's `lookout_processor_pipeline_seconds` histogram over the
last 21 hours of the window, MBTA's feed timestamp to the batch being committed
in Postgres:

| | Seconds |
|---|---:|
| p50 | about 2.5 |
| p99 | about 7.3 |

These are Prometheus estimates interpolated within buckets that double from
0.25 s, and they include the wait until the next 10-second poll.

A typical poll cycle (sampled from the containerized stack's logs) read 506
vehicles and 1,780 trip updates and published 333 vehicle and 1,558 trip
records after dropping unchanged ones: about 1,900 records every 10 seconds.

## Rider alerts

Over the window, the alerter wrote **2,584 alert versions; all 2,584 reached
Kafka** (0 left in the outbox).

| Written by | Versions | Mean time | Max time |
|---|---:|---:|---:|
| LLM, passed every check | 1,046 | 1.16 s | 3.07 s |
| Template: API error | 786 | 1.79 s | 3.08 s |
| Template: LLM paused after repeated errors | 637 | 0 | 0 |
| Template: no API key yet | 112 | 0 | 0 |
| Template: 4-second timeout | 3 | 4.00 s | 4.01 s |

Only 3 of 1,835 LLM calls (0.16%) timed out. Most "API errors" were replies cut
off by a 300-token output cap, counted as outages, which then tripped the pause.
The cap is now 1,024 tokens and cut-off replies fall back without pausing, so
the share written by the LLM (42% here) should be re-measured before it is
quoted.

## Chaos test

`scripts/chaos.sh` against the containerized stack on live feeds, one failure
at a time, each held for 30 seconds. Backlog is the processor's consumer lag at
the moment the failure was undone; caught up means back under 1,000 records,
sampled about every second. Run 2026-12-29 01:19 UTC
([docs/chaos-results.md](docs/chaos-results.md)):

| Failure | Backlog | Caught up in | Checks |
|---|---:|---:|---|
| Processor SIGKILL | 5,249 records | about 1 s | 0 new dead letters; resumed from its last commit |
| Postgres frozen | 10,344 records | 5 s | 0 processor restarts; it retried until Postgres returned |
| Kafka stopped | n/a (broker down) | 2 s | every service kept running; 0 alerts left unpublished |
| Alerter SIGKILL | n/a | n/a | 0 duplicate alert versions; outbox empty 45 s after restart |

"About 1 s" for the processor means the backlog was already cleared at the
first sample after restart. While Kafka is down the ingester cannot publish, so
MBTA snapshots from that window reach Kafka only as the next poll's latest
state; the raw snapshots are still saved in `recordings/`.

## Reproduce

```bash
make evaluate SINCE='2026-12-27 23:30'   # needs the recordings and the schedule
make stack && make chaos
```
