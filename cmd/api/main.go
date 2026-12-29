// Command api serves the console: current state as JSON and new rider alerts
// as server-sent events.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/santhoshuppu4/lookout/internal/api"
	"github.com/santhoshuppu4/lookout/internal/topics"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	addr := flag.String("addr", ":8080", "address to serve on")
	brokers := flag.String("brokers", "localhost:19092", "comma-separated Kafka brokers")
	databaseURL := flag.String("db", envOr("DATABASE_URL", "postgres://lookout:lookout@localhost:5432/lookout"), "Postgres URL")
	lateAfter := flag.Duration("late-after", 5*time.Minute, "how late a trip must be right now to show as late")
	allowOrigin := flag.String("allow-origin", "http://localhost:3000", "console origin allowed to call the API from a browser")
	summaryEvery := flag.Duration("summary-every", 10*time.Second, "how often to push the summary to open consoles")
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

	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumeTopics(topics.RiderAlerts),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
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

	hub := api.NewHub()
	server := api.NewServer(api.Config{LateAfter: *lateAfter, AllowOrigin: *allowOrigin}, db, hub, log)
	go api.TailAlerts(ctx, kafka, hub, log)
	go server.BroadcastSummaries(ctx, *summaryEvery)

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("/", server.Handler())
	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		// No WriteTimeout: event streams stay open. Requests share ctx, so
		// Ctrl+C ends open streams instead of leaving Shutdown waiting on them.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
			stop()
		}
	}()
	log.Info("serving", "addr", *addr, "allow_origin", *allowOrigin)

	<-ctx.Done()
	stop()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	httpServer.Shutdown(shutdown)
	log.Info("stopped")
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
