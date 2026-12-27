package processor

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	DLQTopic         string
	MoveRadiusMeters float64
	StallAfter       time.Duration
	SilentAfter      time.Duration
	LayoverStops     int
}

type Processor struct {
	kafka       *kgo.Client
	store       *store
	dlqTopic    string
	silentAfter time.Duration
	log         *slog.Logger
}

// New expects kafka to be a consumer-group client created with
// kgo.DisableAutoCommit and kgo.BlockRebalanceOnPoll: offsets are committed
// here, only after the batch is durable in Postgres.
func New(cfg Config, kafka *kgo.Client, db *pgxpool.Pool, log *slog.Logger) *Processor {
	return &Processor{
		kafka: kafka,
		store: &store{db: db, rules: rules{
			MoveRadiusMeters: cfg.MoveRadiusMeters,
			StallAfter:       cfg.StallAfter,
			LayoverStops:     cfg.LayoverStops,
		}},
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
		fetches := p.kafka.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			p.log.Warn("fetch error", "topic", topic, "partition", partition, "err", err)
		})

		var reports []report
		var poison []*kgo.Record
		feedTimes := make([]time.Time, 0, fetches.NumRecords())
		fetches.EachRecord(func(rec *kgo.Record) {
			rep, err := decodeReport(rec.Value)
			switch {
			case errors.Is(err, errNotAReport):
				recordsTotal.WithLabelValues("skipped").Inc()
			case err != nil:
				poison = append(poison, deadLetter(p.dlqTopic, rec, err))
			default:
				reports = append(reports, rep)
				feedTimes = append(feedTimes, feedTime(rec))
			}
		})

		if !p.applyUntilDurable(ctx, reports) {
			return
		}
		if len(poison) > 0 {
			if err := p.kafka.ProduceSync(ctx, poison...).FirstErr(); err != nil {
				p.log.Error("dead-lettering failed; records will be retried after restart", "count", len(poison), "err", err)
				return
			}
			recordsTotal.WithLabelValues("dead_lettered").Add(float64(len(poison)))
		}

		if len(reports) > 0 {
			expired, err := p.store.expireSilent(ctx, p.silentAfter)
			if err != nil {
				// Not fatal: the next batch runs the same sweep.
				p.log.Warn("expiring silent stalls", "err", err)
			}
			incidentsResolved.WithLabelValues("stalled", "silent").Add(float64(expired))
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
		}
		p.kafka.AllowRebalance()
	}
}

// applyUntilDurable retries a failed batch until Postgres accepts it or ctx
// ends. Moving on without the write would commit offsets for records that
// were never applied, so a database outage pauses consumption instead.
func (p *Processor) applyUntilDurable(ctx context.Context, reports []report) bool {
	if len(reports) == 0 {
		return true
	}
	backoff := time.Second
	for {
		start := time.Now()
		stats, err := p.store.applyBatch(ctx, reports)
		if err == nil {
			batchSeconds.Observe(time.Since(start).Seconds())
			recordsTotal.WithLabelValues("applied").Add(float64(stats.Applied))
			recordsTotal.WithLabelValues("outdated").Add(float64(stats.Outdated))
			incidentsOpened.WithLabelValues("stalled").Add(float64(stats.Opened))
			incidentsResolved.WithLabelValues("stalled", "moved").Add(float64(stats.Resolved))
			stallsSuppressed.WithLabelValues("layover").Add(float64(stats.Layover))
			p.log.Info("applied batch",
				"reports", len(reports), "applied", stats.Applied, "outdated", stats.Outdated,
				"opened", stats.Opened, "resolved", stats.Resolved, "layover", stats.Layover)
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
