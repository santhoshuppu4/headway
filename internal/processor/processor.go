package processor

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/headway/internal/topics"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	DLQTopic         string
	MoveRadiusMeters float64
	StallAfter       time.Duration
	SilentAfter      time.Duration
	LayoverStops     int
	LateAfter        time.Duration
	ClearBelow       time.Duration
	OnScheduleBelow  time.Duration
	Agency           *time.Location
}

// maxBatch bounds one transaction. Catching up after downtime would otherwise
// apply hundreds of thousands of records in a single commit.
const maxBatch = 5000

type Processor struct {
	kafka       *kgo.Client
	store       *store
	dlqTopic    string
	silentAfter time.Duration
	log         *slog.Logger

	// Records not yet consumed, per partition, as of the last fetch that
	// returned records from it.
	lag map[topicPartition]int64
}

type topicPartition struct {
	topic     string
	partition int32
}

// New expects kafka to be a consumer-group client created with
// kgo.DisableAutoCommit and kgo.BlockRebalanceOnPoll: offsets are committed
// here, only after the batch is durable in Postgres.
func New(cfg Config, kafka *kgo.Client, db *pgxpool.Pool, log *slog.Logger) *Processor {
	return &Processor{
		lag:   map[topicPartition]int64{},
		kafka: kafka,
		store: &store{
			db: db,
			rules: rules{
				MoveRadiusMeters: cfg.MoveRadiusMeters,
				StallAfter:       cfg.StallAfter,
				LayoverStops:     cfg.LayoverStops,
			},
			late:            lateRules{LateAfter: cfg.LateAfter, ClearBelow: cfg.ClearBelow},
			onScheduleBelow: cfg.OnScheduleBelow,
			agency:          cfg.Agency,
		},
		dlqTopic:    cfg.DLQTopic,
		silentAfter: cfg.SilentAfter,
		log:         log,
	}
}

func (p *Processor) Run(ctx context.Context) {
	// NOTE: with BlockRebalanceOnPoll, leaving the group in kafka.Close waits
	// for AllowRebalance. Returning without it hangs shutdown forever.
	defer p.kafka.AllowRebalance()
	for {
		fetches := p.kafka.PollRecords(ctx, maxBatch)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			p.log.Warn("fetch error", "topic", topic, "partition", partition, "err", err)
		})
		p.recordLag(fetches)

		var reports []report
		var predictions []observedPrediction
		var poison []*kgo.Record
		feedTimes := make([]time.Time, 0, fetches.NumRecords())
		fetches.EachRecord(func(rec *kgo.Record) {
			published := feedTime(rec)
			if rec.Topic == topics.TripUpdates {
				prediction, err := decodeTripUpdate(rec.Value)
				switch {
				case errors.Is(err, errNotAReport):
					recordsTotal.WithLabelValues("trip_skipped").Inc()
				case err != nil:
					// Trip updates are re-sent every poll, so a bad one is dropped
					// rather than dead-lettered; the next update replaces it.
					recordsTotal.WithLabelValues("trip_undecodable").Inc()
				case published.IsZero():
					recordsTotal.WithLabelValues("trip_skipped").Inc()
				default:
					predictions = append(predictions, observedPrediction{tripPrediction: prediction, ObservedAt: published})
				}
				return
			}

			rep, err := decodeReport(rec.Value)
			switch {
			case errors.Is(err, errNotAReport):
				recordsTotal.WithLabelValues("skipped").Inc()
			case err != nil:
				poison = append(poison, deadLetter(p.dlqTopic, rec, err))
			default:
				reports = append(reports, rep)
				feedTimes = append(feedTimes, published)
			}
		})

		if !p.applyUntilDurable(ctx, reports, predictions) {
			return
		}
		if len(poison) > 0 {
			if err := p.kafka.ProduceSync(ctx, poison...).FirstErr(); err != nil {
				p.log.Error("dead-lettering failed; records will be retried after restart", "count", len(poison), "err", err)
				return
			}
			recordsTotal.WithLabelValues("dead_lettered").Add(float64(len(poison)))
		}

		if len(reports) > 0 || len(predictions) > 0 {
			stalls, lates, err := p.store.expireSilent(ctx, p.silentAfter)
			if err != nil {
				// Not fatal: the next batch runs the same sweep.
				p.log.Warn("expiring silent incidents", "err", err)
			}
			incidentsResolved.WithLabelValues("stalled", "silent").Add(float64(stalls))
			incidentsResolved.WithLabelValues("late", "silent").Add(float64(lates))
		}

		now := time.Now()
		for _, published := range feedTimes {
			if !published.IsZero() {
				pipelineSeconds.Observe(now.Sub(published).Seconds())
			}
		}

		if err := p.kafka.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			// The batch is already durable; a failed commit only means these
			// records are replayed later, which the store treats as outdated.
			p.log.Warn("offset commit failed", "err", err)
		} else if err == nil {
			lastCommit.SetToCurrentTime()
		}
		p.kafka.AllowRebalance()
	}
}

// recordLag updates the consumer lag gauge from the high watermarks a fetch
// reports. A partition missing from this fetch keeps its last value.
func (p *Processor) recordLag(fetches kgo.Fetches) {
	fetches.EachPartition(func(part kgo.FetchTopicPartition) {
		if n := len(part.Records); n > 0 {
			p.lag[topicPartition{part.Topic, part.Partition}] = part.HighWatermark - (part.Records[n-1].Offset + 1)
		}
	})
	byTopic := map[string]int64{}
	for tp, lag := range p.lag {
		byTopic[tp.topic] += lag
	}
	for topic, lag := range byTopic {
		consumerLag.WithLabelValues(topic).Set(float64(lag))
	}
}

// applyUntilDurable retries a failed batch until Postgres accepts it or ctx
// ends. Moving on without the write would commit offsets for records that
// were never applied, so a database outage pauses consumption instead.
func (p *Processor) applyUntilDurable(ctx context.Context, reports []report, predictions []observedPrediction) bool {
	if len(reports) == 0 && len(predictions) == 0 {
		return true
	}
	backoff := time.Second
	for {
		start := time.Now()
		stats, err := p.store.applyBatch(ctx, reports, predictions...)
		if err == nil {
			batchSeconds.Observe(time.Since(start).Seconds())
			recordsTotal.WithLabelValues("applied").Add(float64(stats.Applied))
			recordsTotal.WithLabelValues("outdated").Add(float64(stats.Outdated))
			incidentsOpened.WithLabelValues("stalled").Add(float64(stats.Opened))
			incidentsResolved.WithLabelValues("stalled", "moved").Add(float64(stats.Resolved))
			stallsSuppressed.WithLabelValues("layover").Add(float64(stats.Layover))
			stallsSuppressed.WithLabelValues("on_schedule").Add(float64(stats.OnSchedule))
			recordsTotal.WithLabelValues("trip_applied").Add(float64(stats.TripsApplied))
			recordsTotal.WithLabelValues("trip_outdated").Add(float64(stats.TripsOutdated))
			recordsTotal.WithLabelValues("trip_unscheduled").Add(float64(stats.TripsUnscheduled))
			incidentsOpened.WithLabelValues("late").Add(float64(stats.LateOpened))
			incidentsResolved.WithLabelValues("late", "cleared").Add(float64(stats.LateCleared))
			p.log.Info("applied batch",
				"reports", len(reports), "applied", stats.Applied, "outdated", stats.Outdated,
				"stalls_opened", stats.Opened, "stalls_resolved", stats.Resolved,
				"layover", stats.Layover, "on_schedule", stats.OnSchedule,
				"trips", len(predictions), "trips_applied", stats.TripsApplied,
				"trips_unscheduled", stats.TripsUnscheduled,
				"late_opened", stats.LateOpened, "late_cleared", stats.LateCleared)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		p.log.Error("applying batch failed", "reports", len(reports), "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func deadLetter(topic string, rec *kgo.Record, cause error) *kgo.Record {
	return &kgo.Record{
		Topic: topic,
		Key:   rec.Key,
		Value: rec.Value,
		Headers: append(rec.Headers,
			kgo.RecordHeader{Key: "error", Value: []byte(cause.Error())},
			kgo.RecordHeader{Key: "source", Value: []byte(rec.Topic + "/" + strconv.Itoa(int(rec.Partition)) + "/" + strconv.FormatInt(rec.Offset, 10))},
		),
	}
}

// feedTime reads the feed_ts header the ingester stamps on every record: when
// the agency published the snapshot. Zero if absent.
func feedTime(rec *kgo.Record) time.Time {
	for _, header := range rec.Headers {
		if header.Key != "feed_ts" {
			continue
		}
		seconds, err := strconv.ParseInt(string(header.Value), 10, 64)
		if err != nil {
			return time.Time{}
		}
		return time.Unix(seconds, 0)
	}
	return time.Time{}
}
