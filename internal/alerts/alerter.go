package alerts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Rules      Rules
	Interval   time.Duration
	LLMTimeout time.Duration
	Topic      string
}

// After breakerFailures LLM calls in a row fail, every alert uses the
// template for breakerCooldown, so an API outage costs one timeout per
// cooldown instead of one per alert.
const (
	breakerFailures = 3
	breakerCooldown = 2 * time.Minute
)

// lockKey is the Postgres advisory lock that keeps a second alerter from
// writing alerts at the same time. The value is arbitrary but fixed.
const lockKey int64 = 0x6865616477617931

// Produce sends records to Kafka and returns once all are acknowledged.
type Produce func(ctx context.Context, records ...*kgo.Record) error

// Alerter is level-triggered: each pass compares the alert every route should
// have now with the last one written, so a missed pass or a restart loses
// nothing; the next pass sees the same state.
type Alerter struct {
	cfg     Config
	db      *pgxpool.Pool
	produce Produce
	claude  *Claude // nil: templates only
	log     *slog.Logger

	llmFailures    int
	llmPausedUntil time.Time

	// When each alerted route first looked clear. Kept in memory: after a
	// restart the wait starts over, which only delays a clear.
	clearSince map[string]time.Time
}

func New(cfg Config, db *pgxpool.Pool, produce Produce, claude *Claude, log *slog.Logger) *Alerter {
	return &Alerter{cfg: cfg, db: db, produce: produce, claude: claude, log: log, clearSince: map[string]time.Time{}}
}

func (a *Alerter) Run(ctx context.Context) error {
	lock, err := a.acquireLock(ctx)
	if err != nil {
		return err
	}
	defer a.releaseLock(lock)

	ticker := time.NewTicker(a.cfg.Interval)
	defer ticker.Stop()
	for {
		a.pass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (a *Alerter) pass(ctx context.Context) {
	started := time.Now()
	written, err := a.reconcile(ctx, started)
	if err != nil && ctx.Err() == nil {
		a.log.Warn("reconcile", "err", err)
	}
	passSeconds.Observe(time.Since(started).Seconds())
	if err == nil {
		lastPass.SetToCurrentTime()
	}

	published, err := a.publishPending(ctx)
	if err != nil && ctx.Err() == nil {
		// The rows stay unpublished and the next pass retries them.
		a.log.Warn("publish", "err", err)
	}
	if written > 0 || published > 0 {
		a.log.Info("alerts", "written", written, "published", published)
	}
}

// acquireLock holds a session advisory lock on one pooled connection for the
// alerter's lifetime, waiting while another alerter holds it.
func (a *Alerter) acquireLock(ctx context.Context) (*pgxpool.Conn, error) {
	waiting := false
	for {
		conn, err := a.db.Acquire(ctx)
		if err != nil {
			return nil, fmt.Errorf("acquire lock connection: %w", err)
		}
		var locked bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockKey).Scan(&locked); err != nil {
			conn.Release()
			return nil, fmt.Errorf("take alerter lock: %w", err)
		}
		if locked {
			return conn, nil
		}
		conn.Release()
		if !waiting {
			a.log.Info("another alerter holds the lock; waiting")
			waiting = true
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func (a *Alerter) releaseLock(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A session lock outlives Release, so it is dropped explicitly before the
	// connection goes back to the pool.
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, lockKey); err != nil {
		conn.Hijack().Close(ctx)
		return
	}
	conn.Release()
}

type pendingAlert struct {
	routeID string
	version int
	facts   routeFacts
}

func (a *Alerter) reconcile(ctx context.Context, now time.Time) (int, error) {
	current, err := loadRouteFacts(ctx, a.db, a.cfg.Rules.MinDelay)
	if err != nil {
		return 0, err
	}
	previous, err := loadLastAlerts(ctx, a.db)
	if err != nil {
		return 0, err
	}

	routeIDs := make([]string, 0, len(current)+len(previous))
	for routeID := range current {
		routeIDs = append(routeIDs, routeID)
	}
	for routeID := range previous {
		if _, open := current[routeID]; !open {
			routeIDs = append(routeIDs, routeID)
		}
	}
	sort.Strings(routeIDs)

	var pending []pendingAlert
	for _, routeID := range routeIDs {
		last := previous[routeID]
		facts, open := current[routeID]
		if open {
			facts.Level = a.cfg.Rules.level(facts)
		}
		if open && facts.Level != LevelClear {
			delete(a.clearSince, routeID)
		} else {
			if last == nil || last.Level == LevelClear {
				delete(a.clearSince, routeID)
				continue
			}
			since, waiting := a.clearSince[routeID]
			if !waiting {
				a.clearSince[routeID] = now
				continue
			}
			if now.Sub(since) < a.cfg.Rules.ClearAfter {
				continue
			}
			facts = routeFacts{Route: last.Route, RouteKind: last.RouteKind, Level: LevelClear, PreviousLevel: last.Level}
		}
		if !a.cfg.Rules.shouldPublish(last, facts, now) {
			continue
		}
		delete(a.clearSince, routeID)
		version := 1
		if last != nil {
			version = last.Version + 1
		}
		pending = append(pending, pendingAlert{routeID: routeID, version: version, facts: facts})
	}

	written := 0
	for _, alert := range pending {
		text := a.write(ctx, alert.facts, now)
		facts, err := json.Marshal(alert.facts)
		if err != nil {
			return written, err
		}
		// The unique (route, version) index makes a pass that runs twice, for
		// example after a crash between writing and logging, a no-op.
		// created_at is the pass time, not the database clock, because
		// MinInterval is measured against it.
		tag, err := a.db.Exec(ctx, `
			INSERT INTO rider_alerts
				(route_id, version, level, signature, headline, body, facts, source, fallback_reason, write_ms, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, ''), $10, $11)
			ON CONFLICT (route_id, version) DO NOTHING`,
			alert.routeID, alert.version, string(alert.facts.Level), signature(alert.facts),
			text.headline, text.body, facts, text.source, text.fallbackReason, text.writeMs, now)
		if err != nil {
			return written, fmt.Errorf("write alert for route %s: %w", alert.routeID, err)
		}
		if tag.RowsAffected() == 1 {
			written++
			alertsWritten.WithLabelValues(string(alert.facts.Level), text.source).Inc()
		}
	}
	return written, nil
}

type alertText struct {
	headline, body string
	source         string
	fallbackReason string
	writeMs        int64
}

// write asks the LLM for the alert text and falls back to the template when
// the LLM is off, paused, slow, failing, or writes something that fails
// validation. It never returns an error: riders get an alert either way.
func (a *Alerter) write(ctx context.Context, f routeFacts, now time.Time) alertText {
	started := time.Now()
	headline, body := templateText(f)
	text := alertText{headline: headline, body: body, source: "template"}

	switch {
	case a.claude == nil:
		text.fallbackReason = "llm_off"
	case now.Before(a.llmPausedUntil):
		text.fallbackReason = "llm_paused"
	default:
		callCtx, cancel := context.WithTimeout(ctx, a.cfg.LLMTimeout)
		llmHeadline, llmBody, err := a.claude.write(callCtx, f)
		cancel()
		llmSeconds.Observe(time.Since(started).Seconds())
		if err == nil {
			err = validate(f, llmHeadline, llmBody)
		}

		var invalid invalidText
		switch {
		case err == nil:
			a.llmFailures = 0
			text = alertText{headline: llmHeadline, body: llmBody, source: "llm"}
		case errors.As(err, &invalid):
			text.fallbackReason = invalid.reason
		default:
			text.fallbackReason = fallbackReason(err)
			a.llmFailures++
			if a.llmFailures >= breakerFailures {
				a.llmFailures = 0
				a.llmPausedUntil = now.Add(breakerCooldown)
				a.log.Warn("pausing the llm after repeated failures", "for", breakerCooldown, "last_err", err)
			}
		}
	}

	if text.source == "template" {
		fallbacks.WithLabelValues(text.fallbackReason).Inc()
	}
	text.writeMs = time.Since(started).Milliseconds()
	return text
}

// loadRouteFacts summarizes open incidents per route. Late trips count only
// when they are at least minDelay late now and a vehicle is driving them;
// trips predicted to leave late are reported separately.
func loadRouteFacts(ctx context.Context, db *pgxpool.Pool, minDelay time.Duration) (map[string]routeFacts, error) {
	// Late incidents opened before the processor recorded vehicle_on_trip lack
	// the flag; they are treated as running, the more cautious reading.
	rows, err := db.Query(ctx, `
		WITH open AS (
			SELECT route_id, kind, (detail->>'delay_seconds')::int AS delay_seconds,
				coalesce((detail->>'vehicle_on_trip')::bool, true) AS running
			FROM incidents
			WHERE resolved_at IS NULL AND route_id IS NOT NULL
				AND (kind = 'stalled' OR (kind = 'late' AND (detail->>'delay_seconds')::int >= $1))
		)
		SELECT o.route_id, coalesce(r.short_name, ''), coalesce(r.long_name, ''), coalesce(r.route_type, -1),
			count(*) FILTER (WHERE o.kind = 'late' AND o.running),
			count(*) FILTER (WHERE o.kind = 'late' AND NOT o.running),
			coalesce(percentile_disc(0.5) WITHIN GROUP (ORDER BY o.delay_seconds)
				FILTER (WHERE o.kind = 'late' AND o.running), 0),
			coalesce(max(o.delay_seconds) FILTER (WHERE o.kind = 'late' AND o.running), 0)
		FROM open o LEFT JOIN gtfs_routes r USING (route_id)
		GROUP BY o.route_id, r.short_name, r.long_name, r.route_type`, int(minDelay/time.Second))
	if err != nil {
		return nil, fmt.Errorf("load route incidents: %w", err)
	}
	facts := map[string]routeFacts{}
	var routeID, shortName, longName string
	var routeType, lateTrips, leavingLate, typicalSeconds, worstSeconds int
	_, err = pgx.ForEachRow(rows, []any{&routeID, &shortName, &longName, &routeType, &lateTrips, &leavingLate, &typicalSeconds, &worstSeconds}, func() error {
		facts[routeID] = routeFacts{
			Route:               RouteName(routeID, shortName, longName, routeType),
			RouteKind:           routeKind(routeType),
			LateTrips:           lateTrips,
			TripsLeavingLate:    leavingLate,
			TypicalDelayMinutes: typicalSeconds / 60,
			WorstDelayMinutes:   worstSeconds / 60,
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load route incidents: %w", err)
	}

	rows, err = db.Query(ctx, `
		SELECT i.route_id, coalesce(s.name, i.stop_id, 'an unknown stop'),
			extract(epoch FROM i.last_seen_at - i.started_at)::int
		FROM incidents i LEFT JOIN gtfs_stops s USING (stop_id)
		WHERE i.resolved_at IS NULL AND i.kind = 'stalled' AND i.route_id IS NOT NULL
		ORDER BY i.last_seen_at - i.started_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("load stopped vehicles: %w", err)
	}
	var stopName string
	var stoppedSeconds int
	_, err = pgx.ForEachRow(rows, []any{&routeID, &stopName, &stoppedSeconds}, func() error {
		route := facts[routeID]
		route.Stopped = append(route.Stopped, stoppedVehicle{NearStop: stopName, Minutes: stoppedSeconds / 60})
		facts[routeID] = route
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load stopped vehicles: %w", err)
	}
	return facts, nil
}

func loadLastAlerts(ctx context.Context, db *pgxpool.Pool) (map[string]*lastAlert, error) {
	rows, err := db.Query(ctx, `
		SELECT DISTINCT ON (route_id) route_id, version, level::text, signature, created_at,
			facts->>'route', facts->>'route_kind'
		FROM rider_alerts ORDER BY route_id, version DESC`)
	if err != nil {
		return nil, fmt.Errorf("load last alerts: %w", err)
	}
	last := map[string]*lastAlert{}
	var routeID string
	var alert lastAlert
	_, err = pgx.ForEachRow(rows, []any{&routeID, &alert.Version, &alert.Level, &alert.Signature, &alert.CreatedAt, &alert.Route, &alert.RouteKind}, func() error {
		copied := alert
		last[routeID] = &copied
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load last alerts: %w", err)
	}
	return last, nil
}

// riderAlert is the rider.alerts message. alert_id is unique per version, so
// consumers can drop the duplicates at-least-once delivery may send.
type riderAlert struct {
	AlertID   int64     `json:"alert_id"`
	RouteID   string    `json:"route_id"`
	Route     string    `json:"route"`
	Version   int       `json:"version"`
	Level     string    `json:"level"`
	Headline  string    `json:"headline"`
	Body      string    `json:"body"`
	Source    string    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

const publishBatch = 200

// publishPending sends unpublished alerts to Kafka in the order they were
// written, keyed by route so each route's versions stay in order on one
// partition, then marks them published. A crash between the two sends them
// again on the next pass.
func (a *Alerter) publishPending(ctx context.Context) (int, error) {
	rows, err := a.db.Query(ctx, `
		SELECT alert_id, route_id, facts->>'route', version, level::text, headline, body, source::text, created_at
		FROM rider_alerts WHERE published_at IS NULL ORDER BY alert_id LIMIT $1`, publishBatch)
	if err != nil {
		return 0, fmt.Errorf("load unpublished alerts: %w", err)
	}
	var records []*kgo.Record
	var ids []int64
	var alert riderAlert
	_, err = pgx.ForEachRow(rows, []any{&alert.AlertID, &alert.RouteID, &alert.Route, &alert.Version, &alert.Level,
		&alert.Headline, &alert.Body, &alert.Source, &alert.CreatedAt}, func() error {
		value, err := json.Marshal(alert)
		if err != nil {
			return err
		}
		records = append(records, &kgo.Record{
			Topic:   a.cfg.Topic,
			Key:     []byte(alert.RouteID),
			Value:   value,
			Headers: []kgo.RecordHeader{{Key: "alert_id", Value: []byte(strconv.FormatInt(alert.AlertID, 10))}},
		})
		ids = append(ids, alert.AlertID)
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("load unpublished alerts: %w", err)
	}
	if len(records) == 0 {
		unpublished.Set(0)
		return 0, nil
	}

	produceCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := a.produce(produceCtx, records...); err != nil {
		unpublished.Set(float64(len(records)))
		return 0, fmt.Errorf("produce %d alerts: %w", len(records), err)
	}
	if _, err := a.db.Exec(ctx, `UPDATE rider_alerts SET published_at = now() WHERE alert_id = ANY($1)`, ids); err != nil {
		return 0, fmt.Errorf("mark alerts published: %w", err)
	}
	alertsPublished.Add(float64(len(records)))
	unpublished.Set(0)
	return len(records), nil
}
