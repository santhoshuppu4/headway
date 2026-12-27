// Package schedule loads a static GTFS feed into Postgres.
package schedule

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Counts map[string]int64

type tableSpec struct {
	file    string
	table   string
	columns []string
	convert func(field func(string) string) ([]any, error)
}

var tables = []tableSpec{
	{"routes.txt", "gtfs_routes", []string{"route_id", "short_name", "long_name", "route_type"},
		func(field func(string) string) ([]any, error) {
			routeType, err := strconv.ParseInt(field("route_type"), 10, 16)
			if err != nil {
				return nil, fmt.Errorf("route_type: %w", err)
			}
			return []any{field("route_id"), optional(field("route_short_name")), optional(field("route_long_name")), int16(routeType)}, nil
		}},
	{"stops.txt", "gtfs_stops", []string{"stop_id", "name", "lat", "lon", "parent_station"},
		func(field func(string) string) ([]any, error) {
			lat, err := optionalFloat(field("stop_lat"))
			if err != nil {
				return nil, fmt.Errorf("stop_lat: %w", err)
			}
			lon, err := optionalFloat(field("stop_lon"))
			if err != nil {
				return nil, fmt.Errorf("stop_lon: %w", err)
			}
			return []any{field("stop_id"), field("stop_name"), lat, lon, optional(field("parent_station"))}, nil
		}},
	{"trips.txt", "gtfs_trips", []string{"trip_id", "route_id", "service_id", "direction_id", "headsign"},
		func(field func(string) string) ([]any, error) {
			var direction *int16
			if raw := field("direction_id"); raw != "" {
				parsed, err := strconv.ParseInt(raw, 10, 16)
				if err != nil {
					return nil, fmt.Errorf("direction_id: %w", err)
				}
				value := int16(parsed)
				direction = &value
			}
			return []any{field("trip_id"), field("route_id"), field("service_id"), direction, optional(field("trip_headsign"))}, nil
		}},
	{"stop_times.txt", "gtfs_stop_times", []string{"trip_id", "stop_sequence", "stop_id", "arrival_seconds", "departure_seconds"},
		func(field func(string) string) ([]any, error) {
			sequence, err := strconv.ParseInt(field("stop_sequence"), 10, 32)
			if err != nil {
				return nil, fmt.Errorf("stop_sequence: %w", err)
			}
			arrival, err := optionalClock(field("arrival_time"))
			if err != nil {
				return nil, fmt.Errorf("arrival_time: %w", err)
			}
			departure, err := optionalClock(field("departure_time"))
			if err != nil {
				return nil, fmt.Errorf("departure_time: %w", err)
			}
			return []any{field("trip_id"), int32(sequence), field("stop_id"), arrival, departure}, nil
		}},
	{"calendar.txt", "gtfs_calendar",
		[]string{"service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "start_date", "end_date"},
		func(field func(string) string) ([]any, error) {
			start, err := parseDate(field("start_date"))
			if err != nil {
				return nil, fmt.Errorf("start_date: %w", err)
			}
			end, err := parseDate(field("end_date"))
			if err != nil {
				return nil, fmt.Errorf("end_date: %w", err)
			}
			return []any{field("service_id"),
				field("monday") == "1", field("tuesday") == "1", field("wednesday") == "1", field("thursday") == "1",
				field("friday") == "1", field("saturday") == "1", field("sunday") == "1",
				start, end}, nil
		}},
	{"calendar_dates.txt", "gtfs_calendar_dates", []string{"service_id", "service_date", "exception_type"},
		func(field func(string) string) ([]any, error) {
			serviceDate, err := parseDate(field("date"))
			if err != nil {
				return nil, fmt.Errorf("date: %w", err)
			}
			exception, err := strconv.ParseInt(field("exception_type"), 10, 16)
			if err != nil {
				return nil, fmt.Errorf("exception_type: %w", err)
			}
			return []any{field("service_id"), serviceDate, int16(exception)}, nil
		}},
}

// Load replaces every schedule table with the contents of a GTFS zip inside
// one transaction, so readers see either the old schedule or the new one and
// never a half-loaded mix. It returns the feed version and rows per table.
func Load(ctx context.Context, db *pgxpool.Pool, zipPath, sourceURL string) (string, Counts, error) {
	archive, err := zip.OpenReader(zipPath)
	if err != nil {
		return "", nil, fmt.Errorf("open %s: %w", zipPath, err)
	}
	defer archive.Close()

	files := map[string]*zip.File{}
	for _, file := range archive.File {
		files[file.Name] = file
	}
	feedVersion, err := readFeedVersion(files, zipPath)
	if err != nil {
		return "", nil, err
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		return "", nil, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `TRUNCATE gtfs_routes, gtfs_stops, gtfs_trips, gtfs_stop_times,
		gtfs_calendar, gtfs_calendar_dates, gtfs_feed`); err != nil {
		return "", nil, fmt.Errorf("truncate: %w", err)
	}

	counts := Counts{}
	for _, spec := range tables {
		file, ok := files[spec.file]
		if !ok {
			if spec.file == "calendar.txt" || spec.file == "calendar_dates.txt" {
				// GTFS allows a feed to use only one of the two.
				continue
			}
			return "", nil, fmt.Errorf("feed is missing %s", spec.file)
		}
		copied, err := copyTable(ctx, tx, file, spec)
		if err != nil {
			return "", nil, fmt.Errorf("%s: %w", spec.file, err)
		}
		counts[spec.table] = copied
	}

	if _, err := tx.Exec(ctx, `INSERT INTO gtfs_feed (feed_version, source_url, stop_times) VALUES ($1, $2, $3)`,
		feedVersion, sourceURL, counts["gtfs_stop_times"]); err != nil {
		return "", nil, fmt.Errorf("record feed: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", nil, fmt.Errorf("commit: %w", err)
	}
	if _, err := db.Exec(ctx, `ANALYZE gtfs_trips, gtfs_stop_times, gtfs_calendar, gtfs_calendar_dates`); err != nil {
		return "", nil, fmt.Errorf("analyze: %w", err)
	}
	return feedVersion, counts, nil
}

func copyTable(ctx context.Context, tx pgx.Tx, file *zip.File, spec tableSpec) (int64, error) {
	contents, err := file.Open()
	if err != nil {
		return 0, err
	}
	defer contents.Close()

	reader := csv.NewReader(contents)
	reader.FieldsPerRecord = -1
	reader.ReuseRecord = true
	header, err := reader.Read()
	if err != nil {
		return 0, fmt.Errorf("header: %w", err)
	}
	position := map[string]int{}
	for i, name := range header {
		position[strings.TrimSpace(strings.TrimPrefix(name, "\ufeff"))] = i
	}

	var record []string
	field := func(name string) string {
		i, ok := position[name]
		if !ok || i >= len(record) {
			return ""
		}
		return strings.TrimSpace(record[i])
	}

	line := 1
	source := pgx.CopyFromFunc(func() ([]any, error) {
		var err error
		record, err = reader.Read()
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		line++
		row, err := spec.convert(field)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		return row, nil
	})
	return tx.CopyFrom(ctx, pgx.Identifier{spec.table}, spec.columns, source)
}

// readFeedVersion uses feed_info.txt when present and otherwise a hash of the
// zip, so reloading an unchanged feed is recognisable either way.
func readFeedVersion(files map[string]*zip.File, zipPath string) (string, error) {
	if info, ok := files["feed_info.txt"]; ok {
		contents, err := info.Open()
		if err != nil {
			return "", err
		}
		defer contents.Close()
		reader := csv.NewReader(contents)
		reader.FieldsPerRecord = -1
		header, err := reader.Read()
		if err != nil {
			return "", fmt.Errorf("feed_info.txt: %w", err)
		}
		first, err := reader.Read()
		if err == nil {
			for i, name := range header {
				if strings.TrimSpace(strings.TrimPrefix(name, "\ufeff")) == "feed_version" && i < len(first) && first[i] != "" {
					return first[i], nil
				}
			}
		}
	}

	archive, err := os.Open(zipPath)
	if err != nil {
		return "", err
	}
	defer archive.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, archive); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(digest.Sum(nil))[:16], nil
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func optionalFloat(value string) (*float64, error) {
	if value == "" {
		return nil, nil
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return nil, err
	}
	return &parsed, nil
}

func optionalClock(value string) (*int32, error) {
	if value == "" {
		return nil, nil
	}
	seconds, err := ParseClock(value)
	if err != nil {
		return nil, err
	}
	return &seconds, nil
}

// ParseClock converts a GTFS time such as "08:05:00" or "25:10:00" to seconds
// after midnight of the service day. Hours past 23 are valid: they belong to
// trips that started the previous service day.
func ParseClock(value string) (int32, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 {
		return 0, fmt.Errorf("time %q is not HH:MM:SS", value)
	}
	var units [3]int
	for i, part := range parts {
		parsed, err := strconv.Atoi(part)
		if err != nil || parsed < 0 {
			return 0, fmt.Errorf("time %q is not HH:MM:SS", value)
		}
		units[i] = parsed
	}
	if units[1] > 59 || units[2] > 59 {
		return 0, fmt.Errorf("time %q has minutes or seconds out of range", value)
	}
	return int32(units[0]*3600 + units[1]*60 + units[2]), nil
}

func parseDate(value string) (time.Time, error) {
	return time.Parse("20060102", value)
}
