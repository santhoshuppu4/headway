// Command ingester streams GTFS-Realtime vehicle positions and trip updates
// into Kafka.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/santhoshuppu4/headway/internal/gtfsrt"
	"github.com/santhoshuppu4/headway/internal/ingest"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// minInterval keeps us a polite client of a public feed that only refreshes
// every few seconds anyway.
const minInterval = 10 * time.Second

func main() {
	brokers := flag.String("brokers", "localhost:19092", "comma-separated Kafka brokers")
	interval := flag.Duration("interval", 10*time.Second, "poll interval (minimum 10s)")
	partitions := flag.Int("partitions", 6, "partitions per topic when creating topics")
	metricsAddr := flag.String("metrics", ":9101", "address for the /metrics endpoint")
	recordDir := flag.String("record", "", "directory to save raw feed snapshots for replay (empty = off)")
	vehiclesURL := flag.String("vehicles", gtfsrt.MBTAVehiclePositions, "VehiclePositions feed URL")
	tripsURL := flag.String("trips", gtfsrt.MBTATripUpdates, "TripUpdates feed URL")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if *interval < minInterval {
		log.Error("interval too short", "interval", *interval, "minimum", minInterval)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
	)
	if err != nil {
		log.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer kafka.Close()

	cfg := ingest.Config{
		VehiclesURL:  *vehiclesURL,
		TripsURL:     *tripsURL,
		VehicleTopic: "vehicle.positions",
		TripTopic:    "trip.updates",
		Interval:     *interval,
		MaxBackoff:   2 * time.Minute,
		StaleAfter:   gtfsrt.StaleAfter,
		RecordDir:    *recordDir,
	}
	setupCtx, cancelSetup := context.WithTimeout(ctx, 30*time.Second)
	err = ensureTopics(setupCtx, kafka, int32(*partitions), cfg.VehicleTopic, cfg.TripTopic)
	cancelSetup()
	if err != nil {
		log.Error("creating topics", "err", err)
		os.Exit(1)
	}

	metrics := &http.Server{Addr: *metricsAddr, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metrics.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
			stop()
		}
	}()

	log.Info("ingesting", "brokers", *brokers, "interval", *interval, "metrics", *metricsAddr, "record_dir", *recordDir)
	ingest.New(cfg, gtfsrt.NewClient(10*time.Second), kafka, log).Run(ctx)

	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := kafka.Flush(shutdown); err != nil {
		log.Warn("flushing kafka producer", "err", err)
	}
	metrics.Shutdown(shutdown)
	log.Info("stopped")
}

func ensureTopics(ctx context.Context, kafka *kgo.Client, partitions int32, topics ...string) error {
	created, err := kadm.NewClient(kafka).CreateTopics(ctx, partitions, 1, nil, topics...)
	if err != nil {
		return err
	}
	for _, topic := range created.Sorted() {
		if topic.Err != nil && !errors.Is(topic.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("topic %s: %w", topic.Topic, topic.Err)
		}
	}
	return nil
}
