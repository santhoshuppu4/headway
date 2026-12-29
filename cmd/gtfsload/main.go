// Command gtfsload downloads a static GTFS feed and loads it into Postgres.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/lookout/internal/schedule"
)

const mbtaStatic = "https://cdn.mbta.com/MBTA_GTFS.zip"

func main() {
	url := flag.String("url", mbtaStatic, "GTFS zip to download")
	file := flag.String("file", "", "load this local zip instead of downloading")
	databaseURL := flag.String("db", envOr("DATABASE_URL", "postgres://lookout:lookout@localhost:5432/lookout"), "Postgres URL")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx := context.Background()

	zipPath, source := *file, "file://"+*file
	if zipPath == "" {
		downloaded, err := download(ctx, *url)
		if err != nil {
			log.Error("download", "url", *url, "err", err)
			os.Exit(1)
		}
		defer os.Remove(downloaded)
		zipPath, source = downloaded, *url
	}

	db, err := pgxpool.New(ctx, *databaseURL)
	if err != nil {
		log.Error("postgres config", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	start := time.Now()
	version, counts, err := schedule.Load(ctx, db, zipPath, source)
	if err != nil {
		log.Error("load", "err", err)
		os.Exit(1)
	}
	log.Info("schedule loaded",
		"version", version,
		"routes", counts["gtfs_routes"],
		"stops", counts["gtfs_stops"],
		"trips", counts["gtfs_trips"],
		"stop_times", counts["gtfs_stop_times"],
		"took", time.Since(start).Round(100*time.Millisecond))
}

func download(ctx context.Context, url string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	out, err := os.CreateTemp("", "gtfs-*.zip")
	if err != nil {
		return "", err
	}
	defer out.Close()
	if _, err := io.Copy(out, resp.Body); err != nil {
		os.Remove(out.Name())
		return "", err
	}
	return out.Name(), nil
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
