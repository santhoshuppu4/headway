// Command alerter writes rider alerts from open incidents, one per route, and
// publishes them to the rider.alerts topic.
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

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/santhoshuppu4/lookout/internal/alerts"
	"github.com/santhoshuppu4/lookout/internal/topics"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092", "comma-separated Kafka brokers")
	databaseURL := flag.String("db", envOr("DATABASE_URL", "postgres://lookout:lookout@localhost:5432/lookout"), "Postgres URL")
	interval := flag.Duration("interval", 15*time.Second, "how often to compare routes with their last alert")
	model := flag.String("llm-model", "claude-haiku-5-5", "Anthropic model that writes alert text")
	llmTimeout := flag.Duration("llm-timeout", 4*time.Second, "give up on the LLM and use the template after this long")
	noLLM := flag.Bool("no-llm", false, "write every alert from the template")
	minLateTrips := flag.Int("min-late-trips", 2, "late trips running on a route before it gets an alert")
	minDelay := flag.Duration("min-delay", 5*time.Minute, "how late a trip must be right now to count toward an alert")
	majorDelay := flag.Duration("major-delay", 15*time.Minute, "typical delay that makes an alert major")
	majorStalls := flag.Int("major-stalls", 2, "stopped vehicles on a route that make an alert major")
	minInterval := flag.Duration("min-interval", 5*time.Minute, "least time between versions that only change numbers")
	clearAfter := flag.Duration("clear-after", 5*time.Minute, "how long a route must stay calm before \"back to normal\" goes out")
	metricsAddr := flag.String("metrics", ":9103", "address for the /metrics endpoint")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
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

	kafka, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer kafka.Close()
	if err := topics.Ensure(setupCtx, kafka, 6, topics.RiderAlerts); err != nil {
		log.Error("creating topic", "err", err)
		os.Exit(1)
	}
	cancelSetup()

	// The key is read from the environment only, so it never lands in shell
	// history or the process list.
	var claude *alerts.Claude
	apiKey := os.Getenv("ANTHROPIC_API_KEY")
	switch {
	case *noLLM:
		log.Info("llm off by flag; every alert uses the template")
	case apiKey == "":
		log.Info("ANTHROPIC_API_KEY not set; every alert uses the template")
	default:
		claude = alerts.NewClaude(apiKey, *model)
	}

	metrics := &http.Server{Addr: *metricsAddr, Handler: promhttp.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metrics.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
			stop()
		}
	}()

	produce := func(ctx context.Context, records ...*kgo.Record) error {
		return kafka.ProduceSync(ctx, records...).FirstErr()
	}
	log.Info("alerting", "interval", *interval, "llm", claude != nil, "model", *model, "metrics", *metricsAddr)
	err = alerts.New(alerts.Config{
		Rules: alerts.Rules{
			MinLateTrips: *minLateTrips,
			MinDelay:     *minDelay,
			MajorDelay:   *majorDelay,
			MajorStalls:  *majorStalls,
			MinInterval:  *minInterval,
			ClearAfter:   *clearAfter,
		},
		Interval:   *interval,
		LLMTimeout: *llmTimeout,
		Topic:      topics.RiderAlerts,
	}, db, produce, claude, log).Run(ctx)
	// Restore default signal handling so a second Ctrl+C exits immediately if
	// shutdown stalls.
	stop()
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("alerter", "err", err)
	}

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
