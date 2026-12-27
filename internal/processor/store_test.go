package processor

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// testDB connects to HEADWAY_TEST_DATABASE_URL, wipes the public schema and
// applies the Drizzle migrations. The variable is deliberately separate from
// DATABASE_URL so the test can never wipe a development database by accident.
func testDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("HEADWAY_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("HEADWAY_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)

	if _, err := db.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`); err != nil {
		t.Fatal(err)
	}
	migrations, err := filepath.Glob("../../web/drizzle/*.sql")
	if err != nil || len(migrations) == 0 {
		t.Fatalf("no migrations found: %v", err)
	}
	sort.Strings(migrations)
	for _, path := range migrations {
		ddl, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, string(ddl)); err != nil {
			t.Fatalf("%s: %v", filepath.Base(path), err)
		}
	}
	return db
}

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
	db := testDB(t)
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
	db := testDB(t)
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
