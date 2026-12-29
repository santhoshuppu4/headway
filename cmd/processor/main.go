// Command processor turns the vehicle.positions stream into vehicle tracks and
// incidents in Postgres.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // the agency timezone must resolve even in minimal containers

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/santhoshuppu4/lookout/internal/processor"
	"github.com/santhoshuppu4/lookout/internal/topics"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092", "comma-separated Kafka brokers")
	group := flag.String("group", "lookout-processor", "Kafka consumer group")
	databaseURL := flag.String("db", envOr("DATABASE_URL", "postgres://lookout:lookout@localhost:5432/lookout"), "Postgres URL")
	stallAfter := flag.Duration("stall-after", 5*time.Minute, "how long a vehicle in service must stay put to count as stalled")
	moveRadius := flag.Float64("move-radius", 50, "meters a vehicle must travel from where it stopped to count as moving")
	layoverStops := flag.Int("layover-stops", 2, "stops at each end of a trip treated as the layover zone")
	lateAfter := flag.Duration("late-after", 5*time.Minute, "open a late incident when a trip is at least this late")
	clearBelow := flag.Duration("clear-below", 3*time.Minute, "close a late incident once the trip is less late than this")
	onScheduleBelow := flag.Duration("on-schedule-below", 2*time.Minute, "ignore a would-be stall when its trip is less late than this")
	agencyZone := flag.String("agency-timezone", "America/New_York", "timezone the schedule's times are written in")
	silentAfter := flag.Duration("silent-after", 10*time.Minute, "close a stall once its vehicle has not reported for this long")
	metricsAddr := flag.String("metrics", ":9102", "address for the /metrics endpoint")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	agency, err := time.LoadLocation(*agencyZone)
	if err != nil {
		log.Error("agency timezone", "err", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	setupCtx, cancelSetup := context.WithTimeout(ctx, 30*time.Second)
	defer cancelSetup()

	db, err := pgxpool.New(ctx, *databaseURL)
	if err != nil {
		log.Error("postgres config", "err", err)
		os.Exit(1)
	}
	defer db.Close()
	if err := db.Ping(setupCtx); err != nil {
		log.Error("postgres unreachable; is `make up` running and `make migrate` applied?", "err", err)
		os.Exit(1)
	}

	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(topics.VehiclePositions, topics.TripUpdates),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		log.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer kafka.Close()
	if err := topics.Ensure(setupCtx, kafka, 1, topics.VehiclePositionsDLQ); err != nil {
		log.Error("creating dead-letter topic", "err", err)
		os.Exit(1)
	}
	cancelSetup()

	metrics := &http.Server{Addr: *metricsAddr, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metrics.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
			stop()
		}
	}()

	log.Info("processing", "group", *group, "stall_after", *stallAfter, "move_radius_m", *moveRadius, "metrics", *metricsAddr)
	processor.New(processor.Config{
		DLQTopic:         topics.VehiclePositionsDLQ,
		MoveRadiusMeters: *moveRadius,
		StallAfter:       *stallAfter,
		SilentAfter:      *silentAfter,
		LayoverStops:     *layoverStops,
		LateAfter:        *lateAfter,
		ClearBelow:       *clearBelow,
		OnScheduleBelow:  *onScheduleBelow,
		Agency:           agency,
	}, kafka, db, log).Run(ctx)
	// Restore default signal handling so a second Ctrl+C exits immediately if
	// shutdown stalls.
	stop()

	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	metrics.Shutdown(shutdown)
	log.Info("stopped")
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
