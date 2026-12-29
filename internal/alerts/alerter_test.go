package alerts

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/lookout/internal/testdb"
	"github.com/twmb/franz-go/pkg/kgo"
)

var t0 = time.Date(2026, 12, 28, 17, 0, 0, 0, time.UTC)

func exec(t *testing.T, db *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := db.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func lateTrip(t *testing.T, db *pgxpool.Pool, tripID, routeID string, delaySeconds int, running bool) {
	exec(t, db, `
		INSERT INTO incidents (incident_id, kind, route_id, trip_id, started_at, last_seen_at, detail)
		VALUES ('late:' || $1, 'late', $2, $1, $3, $3,
			jsonb_build_object('delay_seconds', $4::int, 'max_delay_seconds', $4::int, 'vehicle_on_trip', $5::bool))`,
		tripID, routeID, t0, delaySeconds, running)
}

type capturedKafka struct {
	records []*kgo.Record
	fail    error
}

func (c *capturedKafka) produce(_ context.Context, records ...*kgo.Record) error {
	if c.fail != nil {
		return c.fail
	}
	c.records = append(c.records, records...)
	return nil
}

type alertRow struct {
	Version  int
	Level    string
	Headline string
	Source   string
	Reason   *string
}

func alertsFor(t *testing.T, db *pgxpool.Pool, routeID string) []alertRow {
	t.Helper()
	rows, err := db.Query(context.Background(), `
		SELECT version, level::text, headline, source::text, fallback_reason FROM rider_alerts
		WHERE route_id = $1 ORDER BY version`, routeID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var found []alertRow
	for rows.Next() {
		var row alertRow
		if err := rows.Scan(&row.Version, &row.Level, &row.Headline, &row.Source, &row.Reason); err != nil {
			t.Fatal(err)
		}
		found = append(found, row)
	}
	return found
}

func TestAlerterFollowsIncidentsFromOpenToClear(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	exec(t, db, `INSERT INTO gtfs_routes (route_id, short_name, long_name, route_type) VALUES
		('741', 'SL1', NULL, 3), ('Red', NULL, 'Red Line', 1), ('39', '39', 'Forest Hills - Back Bay', 3)`)
	exec(t, db, `INSERT INTO gtfs_stops (stop_id, name) VALUES ('place-jfk', 'JFK/UMass')`)

	lateTrip(t, db, "sl1-a", "741", 1200, true)
	lateTrip(t, db, "sl1-b", "741", 1300, true)
	lateTrip(t, db, "sl1-c", "741", 3000, true)
	lateTrip(t, db, "sl1-d", "741", 900, false)
	lateTrip(t, db, "39-a", "39", 700, true)
	lateTrip(t, db, "39-b", "39", 240, true) // recovering, under 5 minutes: does not count
	exec(t, db, `
		INSERT INTO incidents (incident_id, kind, route_id, vehicle_id, trip_id, stop_id, started_at, last_seen_at)
		VALUES ('stalled:r1', 'stalled', 'Red', 'r1', 'red-1', 'place-jfk', $1, $2)`, t0, t0.Add(9*time.Minute))

	kafka := &capturedKafka{}
	alerter := New(Config{Rules: rules, LLMTimeout: time.Second, Topic: "rider.alerts"}, db, kafka.produce, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)))

	written, err := alerter.reconcile(ctx, t0)
	if err != nil || written != 2 {
		t.Fatalf("written=%d err=%v", written, err)
	}
	if got := alertsFor(t, db, "741"); len(got) != 1 || got[0].Level != "major" || got[0].Headline != "SL1: delays of about 21 minutes" ||
		got[0].Source != "template" || *got[0].Reason != "llm_off" {
		t.Errorf("SL1: %+v", got)
	}
	if got := alertsFor(t, db, "Red"); len(got) != 1 || got[0].Level != "minor" || got[0].Headline != "Red Line: a train is stopped" {
		t.Errorf("Red Line: %+v", got)
	}
	if got := alertsFor(t, db, "39"); len(got) != 0 {
		t.Errorf("one bus 5+ minutes late and one recovering should not alert: %+v", got)
	}

	published, err := alerter.publishPending(ctx)
	if err != nil || published != 2 || len(kafka.records) != 2 {
		t.Fatalf("published=%d records=%d err=%v", published, len(kafka.records), err)
	}
	var message riderAlert
	if err := json.Unmarshal(kafka.records[0].Value, &message); err != nil {
		t.Fatal(err)
	}
	if string(kafka.records[0].Key) != message.RouteID || message.AlertID == 0 || kafka.records[0].Headers[0].Key != "alert_id" {
		t.Errorf("record: key=%s %+v", kafka.records[0].Key, message)
	}
	if again, _ := alerter.publishPending(ctx); again != 0 {
		t.Errorf("published alerts must not be sent twice: %d", again)
	}

	if written, _ := alerter.reconcile(ctx, t0.Add(time.Minute)); written != 0 {
		t.Errorf("nothing changed, so no new version: %d", written)
	}

	exec(t, db, `UPDATE incidents SET resolved_at = $1, resolution = 'moved' WHERE incident_id = 'stalled:r1'`, t0.Add(10*time.Minute))
	exec(t, db, `UPDATE incidents SET detail = detail || '{"delay_seconds": 900}' WHERE trip_id = 'sl1-a'`)
	exec(t, db, `UPDATE incidents SET detail = detail || '{"delay_seconds": 1000}' WHERE trip_id = 'sl1-b'`)
	if written, _ := alerter.reconcile(ctx, t0.Add(2*time.Minute)); written != 0 {
		t.Errorf("Red Line must stay calm before clearing, and SL1's smaller delay waits for the interval: %d", written)
	}
	if written, _ := alerter.reconcile(ctx, t0.Add(6*time.Minute)); written != 1 {
		t.Errorf("SL1 rewords once the interval has passed; Red Line has been calm only 4 minutes: %d", written)
	}
	if written, _ := alerter.reconcile(ctx, t0.Add(7*time.Minute)); written != 1 {
		t.Errorf("Red Line clears after 5 calm minutes: %d", written)
	}
	if got := alertsFor(t, db, "Red"); len(got) != 2 || got[1].Level != "clear" || got[1].Headline != "Red Line: service is back to normal" {
		t.Errorf("Red Line clear: %+v", got)
	}
	if got := alertsFor(t, db, "741"); len(got) != 2 || got[1].Headline != "SL1: delays of about 16 minutes" {
		t.Errorf("SL1 update: %+v", got)
	}

	kafka.fail = errors.New("broker down")
	if _, err := alerter.publishPending(ctx); err == nil {
		t.Fatal("a failed produce must be reported")
	}
	kafka.fail = nil
	if published, err := alerter.publishPending(ctx); err != nil || published != 2 {
		t.Errorf("alerts written during the outage go out afterwards: published=%d err=%v", published, err)
	}
}

func TestOnlyOneAlerterHoldsTheLock(t *testing.T) {
	db := testdb.New(t)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	first := New(Config{}, db, nil, nil, quiet)
	second := New(Config{}, db, nil, nil, quiet)

	lock, err := first.acquireLock(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	waiting, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := second.acquireLock(waiting); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second alerter should wait for the lock: %v", err)
	}

	first.releaseLock(lock)
	lock, err = second.acquireLock(context.Background())
	if err != nil {
		t.Fatalf("lock should be free after release: %v", err)
	}
	second.releaseLock(lock)
}

func TestRouteThatRecoversBrieflyDoesNotFlap(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	exec(t, db, `INSERT INTO gtfs_routes (route_id, short_name, long_name, route_type) VALUES ('109', '109', NULL, 3)`)
	lateTrip(t, db, "109-a", "109", 400, true)
	lateTrip(t, db, "109-b", "109", 420, true)

	kafka := &capturedKafka{}
	alerter := New(Config{Rules: rules, Topic: "rider.alerts"}, db, kafka.produce, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if written, _ := alerter.reconcile(ctx, t0); written != 1 {
		t.Fatalf("first alert: %d", written)
	}

	// One trip dips under 5 minutes for 3 minutes, then is late again.
	exec(t, db, `UPDATE incidents SET detail = detail || '{"delay_seconds": 250}' WHERE trip_id = '109-b'`)
	for minute := 1; minute <= 3; minute++ {
		alerter.reconcile(ctx, t0.Add(time.Duration(minute)*time.Minute))
	}
	exec(t, db, `UPDATE incidents SET detail = detail || '{"delay_seconds": 380}' WHERE trip_id = '109-b'`)
	alerter.reconcile(ctx, t0.Add(4*time.Minute))
	if got := alertsFor(t, db, "109"); len(got) != 1 {
		t.Fatalf("a 3-minute dip should not send clear and minor again: %+v", got)
	}

	// A real recovery clears once, 5 minutes after it began.
	exec(t, db, `UPDATE incidents SET resolved_at = $1, resolution = 'cleared' WHERE route_id = '109'`, t0.Add(5*time.Minute))
	alerter.reconcile(ctx, t0.Add(5*time.Minute))
	alerter.reconcile(ctx, t0.Add(9*time.Minute))
	if got := alertsFor(t, db, "109"); len(got) != 1 {
		t.Fatalf("4 calm minutes is not enough: %+v", got)
	}
	alerter.reconcile(ctx, t0.Add(10*time.Minute))
	if got := alertsFor(t, db, "109"); len(got) != 2 || got[1].Level != "clear" {
		t.Fatalf("clear after 5 calm minutes: %+v", got)
	}
}
