// Package ingest polls GTFS-Realtime feeds and publishes new vehicle reports
// and trip updates to Kafka.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"github.com/santhoshuppu4/lookout/internal/gtfsrt"
	"github.com/twmb/franz-go/pkg/kgo"
)

const produceTimeout = 30 * time.Second

type Config struct {
	VehiclesURL  string
	TripsURL     string
	VehicleTopic string
	TripTopic    string
	Interval     time.Duration
	MaxBackoff   time.Duration
	StaleAfter   time.Duration
	RecordDir    string // empty disables recording
}

type Ingester struct {
	cfg     Config
	feeds   *gtfsrt.Client
	produce func(context.Context, ...*kgo.Record) error
	log     *slog.Logger

	lastVehicleReport map[string]uint64
	lastTripHash      map[string]uint64
}

func New(cfg Config, feeds *gtfsrt.Client, kafka *kgo.Client, log *slog.Logger) *Ingester {
	return &Ingester{
		cfg:   cfg,
		feeds: feeds,
		log:   log,
		produce: func(ctx context.Context, records ...*kgo.Record) error {
			// NOTE: franz-go's RecordDeliveryTimeout is measured from each record's
			// timestamp, which here is when the vehicle reported, so any report
			// older than the timeout failed instantly. A context deadline bounds
			// the wait on a dead broker without that coupling.
			produceCtx, cancel := context.WithTimeout(ctx, produceTimeout)
			defer cancel()
			return kafka.ProduceSync(produceCtx, records...).FirstErr()
		},
	}
}

// Run polls both feeds until ctx is cancelled. After a failed poll it backs off
// exponentially, capped at MaxBackoff, instead of hammering a struggling feed.
func (in *Ingester) Run(ctx context.Context) {
	failures := 0
	for {
		wait := in.cfg.Interval
		err := in.PollOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			failures++
			wait = min(in.cfg.Interval<<min(failures, 6), in.cfg.MaxBackoff)
			in.log.Warn("poll failed", "err", err, "consecutive_failures", failures, "retry_in", wait)
		} else {
			failures = 0
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// PollOnce fetches both feeds and publishes what changed. A failure in one
// feed does not stop the other.
func (in *Ingester) PollOnce(ctx context.Context) error {
	vehicleErr := in.ingest(ctx, "vehicles", in.cfg.VehiclesURL, in.cfg.VehicleTopic,
		func(feed *gtfs.FeedMessage) ([]*kgo.Record, func(), dropCounts) {
			records, seen, drops := vehicleRecords(feed, in.lastVehicleReport, in.cfg.StaleAfter)
			return records, func() { in.lastVehicleReport = seen }, drops
		})
	tripErr := in.ingest(ctx, "trips", in.cfg.TripsURL, in.cfg.TripTopic,
		func(feed *gtfs.FeedMessage) ([]*kgo.Record, func(), dropCounts) {
			records, seen, drops := tripRecords(feed, in.lastTripHash)
			return records, func() { in.lastTripHash = seen }, drops
		})
	return errors.Join(vehicleErr, tripErr)
}

func (in *Ingester) ingest(ctx context.Context, feedName, url, topic string,
	build func(*gtfs.FeedMessage) ([]*kgo.Record, func(), dropCounts)) error {

	snap, err := in.feeds.Fetch(ctx, url)
	if err != nil {
		pollsTotal.WithLabelValues(feedName, "fetch_error").Inc()
		return fmt.Errorf("%s: %w", feedName, err)
	}
	fetchSeconds.WithLabelValues(feedName).Observe(snap.Latency.Seconds())
	feedTime := time.Unix(int64(snap.Feed.GetHeader().GetTimestamp()), 0)
	feedAgeSeconds.WithLabelValues(feedName).Set(time.Since(feedTime).Seconds())

	if in.cfg.RecordDir != "" {
		if err := recordSnapshot(in.cfg.RecordDir, feedName, feedTime, snap.Raw); err != nil {
			in.log.Warn("recording snapshot failed", "feed", feedName, "err", err)
		}
	}

	records, commit, drops := build(snap.Feed)
	for _, rec := range records {
		rec.Topic = topic
	}

	if len(records) > 0 {
		start := time.Now()
		if err := in.produce(ctx, records...); err != nil {
			pollsTotal.WithLabelValues(feedName, "produce_error").Inc()
			return fmt.Errorf("%s: produce %d records: %w", feedName, len(records), err)
		}
		produceSeconds.WithLabelValues(topic).Observe(time.Since(start).Seconds())
	}
	// NOTE: dedupe state advances only after Kafka acknowledged the batch, so a
	// failed publish is retried in full next poll instead of being treated as sent.
	commit()

	pollsTotal.WithLabelValues(feedName, "ok").Inc()
	publishedTotal.WithLabelValues(topic).Add(float64(len(records)))
	droppedTotal.WithLabelValues(feedName, "duplicate").Add(float64(drops.Duplicate))
	droppedTotal.WithLabelValues(feedName, "stale").Add(float64(drops.Stale))
	droppedTotal.WithLabelValues(feedName, "unkeyed").Add(float64(drops.Unkeyed))

	in.log.Info("polled",
		"feed", feedName,
		"entities", len(snap.Feed.GetEntity()),
		"published", len(records),
		"duplicate", drops.Duplicate,
		"stale", drops.Stale,
		"feed_age", time.Since(feedTime).Round(time.Second),
	)
	return nil
}

// recordSnapshot saves a raw feed download as <dir>/<feed>/<feed time>.pb so
// tests and benchmarks can replay real traffic. The feed only changes every few
// seconds, so a snapshot that already exists is skipped.
func recordSnapshot(dir, feedName string, feedTime time.Time, raw []byte) error {
	feedDir := filepath.Join(dir, feedName)
	if err := os.MkdirAll(feedDir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(feedDir, feedTime.UTC().Format("20060102T150405Z")+".pb")
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	partial := path + ".partial"
	if err := os.WriteFile(partial, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(partial, path)
}
