package processor

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/headway/internal/testdb"
)

type incidentRow struct {
	ID         string
	StartedAt  time.Time
	LastSeenAt time.Time
	ResolvedAt *time.Time
}

func incidentRows(t *testing.T, db *pgxpool.Pool) []incidentRow {
	t.Helper()
	rows, err := db.Query(context.Background(),
		`SELECT incident_id, started_at, last_seen_at, resolved_at FROM incidents ORDER BY incident_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var found []incidentRow
	for rows.Next() {
		var row incidentRow
		if err := rows.Scan(&row.ID, &row.StartedAt, &row.LastSeenAt, &row.ResolvedAt); err != nil {
			t.Fatal(err)
		}
		found = append(found, row)
	}
	return found
}

func TestStoreOpensResolvesAndSurvivesReplay(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}

	layover := busAt(0, 0)
	layover.VehicleID, layover.StopSequence = "y2000", 1
	layoverLater := layover
	layoverLater.ReportedAt = start.Add(15 * time.Minute)

	stream := []report{busAt(0, 0), layover, busAt(3, 20), busAt(6, 30), busAt(7, 35), layoverLater}

	stats, err := s.applyBatch(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Opened != 1 || stats.Resolved != 0 {
		t.Fatalf("first batch: %+v", stats)
	}
	open := incidentRows(t, db)
	if len(open) != 1 || open[0].ResolvedAt != nil || !open[0].StartedAt.Equal(start) || !open[0].LastSeenAt.Equal(start.Add(7*time.Minute)) {
		t.Fatalf("after stall: %+v", open)
	}

	var openCount int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM open_incidents WHERE duration_seconds = 420`).Scan(&openCount); err != nil || openCount != 1 {
		t.Fatalf("open_incidents view: count=%d err=%v", openCount, err)
	}

	stats, err = s.applyBatch(ctx, []report{busAt(9, 400)})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Resolved != 1 {
		t.Fatalf("moving away should resolve the stall: %+v", stats)
	}

	// Replay everything, as after a crash between the database commit and the
	// Kafka offset commit. Nothing may change.
	stats, err = s.applyBatch(ctx, append(stream, busAt(9, 400)))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Applied != 0 || stats.Outdated != 7 {
		t.Fatalf("replay should be a no-op: %+v", stats)
	}
	final := incidentRows(t, db)
	if len(final) != 1 || final[0].ResolvedAt == nil || !final[0].ResolvedAt.Equal(start.Add(9*time.Minute)) {
		t.Fatalf("after replay: %+v", final)
	}
}

func TestStoreRollsBackAFailedBatch(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}

	broken := busAt(1, 0)
	broken.VehicleID = "y3000"
	broken.Lat = 200 // violates the CHECK added below
	if _, err := db.Exec(ctx, `ALTER TABLE vehicle_tracks ADD CONSTRAINT lat_range CHECK (last_lat BETWEEN -90 AND 90)`); err != nil {
		t.Fatal(err)
	}

	if _, err := s.applyBatch(ctx, []report{busAt(0, 0), broken}); err == nil {
		t.Fatal("expected the batch to fail")
	}
	var tracks int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM vehicle_tracks`).Scan(&tracks); err != nil || tracks != 0 {
		t.Fatalf("a failed batch must leave nothing behind, found %d tracks (%v)", tracks, err)
	}
}

func TestSilentVehicleStallExpiresAndReopensOnReturn(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}

	otherBus := func(minutes, metersFromStart float64) report {
		rep := busAt(minutes, metersFromStart)
		rep.VehicleID, rep.TripID = "y5000", "trip-9"
		return rep
	}
	if _, err := s.applyBatch(ctx, []report{busAt(0, 0), busAt(6, 10), otherBus(10, 0), otherBus(17, 900)}); err != nil {
		t.Fatal(err)
	}

	// The feed clock is now minute 17; y1869 last reported at minute 6.
	expired, err := s.expireSilent(ctx, 10*time.Minute)
	if err != nil || expired != 1 {
		t.Fatalf("expired=%d err=%v", expired, err)
	}
	var resolution string
	var resolvedAt time.Time
	if err := db.QueryRow(ctx, `SELECT resolution, resolved_at FROM incidents`).Scan(&resolution, &resolvedAt); err != nil {
		t.Fatal(err)
	}
	if resolution != "silent" || !resolvedAt.Equal(start.Add(6*time.Minute)) {
		t.Fatalf("got resolution=%q at %v, want silent at the last report", resolution, resolvedAt)
	}

	stats, err := s.applyBatch(ctx, []report{busAt(20, 15)})
	if err != nil {
		t.Fatal(err)
	}
	rows := incidentRows(t, db)
	if stats.Opened != 0 || len(rows) != 1 || rows[0].ResolvedAt != nil || !rows[0].LastSeenAt.Equal(start.Add(20*time.Minute)) {
		t.Fatalf("returning still stuck should reopen the same stall: stats=%+v rows=%+v", stats, rows)
	}

	if again, err := s.expireSilent(ctx, 10*time.Minute); err != nil || again != 0 {
		t.Fatalf("nothing should expire right after the vehicle reported: %d %v", again, err)
	}
}

func TestMovingAwayRecordsResolution(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}
	if _, err := s.applyBatch(ctx, []report{busAt(0, 0), busAt(6, 10), busAt(7, 300)}); err != nil {
		t.Fatal(err)
	}
	var resolution string
	if err := db.QueryRow(ctx, `SELECT resolution FROM incidents`).Scan(&resolution); err != nil || resolution != "moved" {
		t.Fatalf("got %q, %v", resolution, err)
	}
}
