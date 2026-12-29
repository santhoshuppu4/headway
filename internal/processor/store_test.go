package processor

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/lookout/internal/testdb"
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
	expired, _, err := s.expireSilent(ctx, 10*time.Minute)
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

	if again, _, err := s.expireSilent(ctx, 10*time.Minute); err != nil || again != 0 {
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

func TestScheduleSuppressesStallsNearTripEnds(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}

	// trip-1 serves 10 stops numbered 10, 20, ..., 100, the way MBTA numbers them.
	for sequence := 10; sequence <= 100; sequence += 10 {
		if _, err := db.Exec(ctx, `INSERT INTO gtfs_stop_times (trip_id, stop_sequence, stop_id, arrival_seconds, departure_seconds)
			VALUES ('trip-1', $1::int, 's' || $1::int, $1::int * 60, $1::int * 60)`, sequence); err != nil {
			t.Fatal(err)
		}
	}
	stuckAt := func(vehicleID string, sequence uint32, tripID string) []report {
		first, later := busAt(0, 0), busAt(6, 0)
		for _, rep := range []*report{&first, &later} {
			rep.VehicleID, rep.StopSequence, rep.TripID = vehicleID, sequence, tripID
		}
		return []report{first, later}
	}

	var batch []report
	batch = append(batch, stuckAt("terminal", 10, "trip-1")...)
	batch = append(batch, stuckAt("pull-out", 20, "trip-1")...)
	batch = append(batch, stuckAt("arriving", 90, "trip-1")...)
	batch = append(batch, stuckAt("mid-route", 50, "trip-1")...)
	batch = append(batch, stuckAt("added-trip", 50, "not-in-schedule")...)

	stats, err := s.applyBatch(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Opened != 2 || stats.Layover != 3 {
		t.Fatalf("want 2 incidents and 3 layovers suppressed, got %+v", stats)
	}

	rows, err := db.Query(ctx, `SELECT vehicle_id, detail->>'trip_in_schedule', detail->>'stops_before' FROM incidents ORDER BY vehicle_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var vehicleID, inSchedule, stopsBefore string
		if err := rows.Scan(&vehicleID, &inSchedule, &stopsBefore); err != nil {
			t.Fatal(err)
		}
		got = append(got, vehicleID+":"+inSchedule+":"+stopsBefore)
	}
	want := []string{"added-trip:false:0", "mid-route:true:4"}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("incidents: got %v, want %v", got, want)
	}
}

var serviceDate = time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)

func lateTestStore(t *testing.T, db *pgxpool.Pool) *store {
	return &store{
		db:              db,
		rules:           testRules,
		late:            lateRules{LateAfter: 5 * time.Minute, ClearBelow: 3 * time.Minute},
		onScheduleBelow: 2 * time.Minute,
		agency:          boston(t),
	}
}

func scheduleStop(t *testing.T, db *pgxpool.Pool, tripID string, sequence int, arrival string) {
	t.Helper()
	seconds, err := time.Parse("15:04:05", arrival)
	if err != nil {
		t.Fatal(err)
	}
	daySeconds := seconds.Hour()*3600 + seconds.Minute()*60 + seconds.Second()
	if _, err := db.Exec(context.Background(), `
		INSERT INTO gtfs_stop_times (trip_id, stop_sequence, stop_id, arrival_seconds, departure_seconds)
		VALUES ($1, $2::int, 's' || $2::int, $3::int, $3::int)`, tripID, sequence, daySeconds); err != nil {
		t.Fatal(err)
	}
}

// predicted builds a prediction for trip late-1 at stop 10 (scheduled 08:00
// Boston time, 13:00 UTC), published `observedMinute` minutes after 13:00 UTC.
func predicted(observedMinute int, arrival time.Duration) observedPrediction {
	scheduled := time.Date(2026, 12, 27, 13, 0, 0, 0, time.UTC)
	return observedPrediction{
		tripPrediction: tripPrediction{
			TripID: "late-1", StartDate: serviceDate, RouteID: "39", StopID: "s10", StopSequence: 10,
			PredictedAt: scheduled.Add(arrival),
		},
		ObservedAt: scheduled.Add(time.Duration(observedMinute) * time.Minute),
	}
}

func TestLateTripOpensHoldsClearsAndSurvivesReplay(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := lateTestStore(t, db)
	scheduleStop(t, db, "late-1", 10, "08:00:00")

	stream := []observedPrediction{
		predicted(0, 6*time.Minute),  // 6 min late: opens
		predicted(1, 4*time.Minute),  // 4 min: between thresholds, stays open
		predicted(2, 7*time.Minute),  // 7 min: still the same incident, new max
		predicted(3, 90*time.Second), // 1.5 min: recovered, clears
	}
	stats, err := s.applyBatch(ctx, nil, stream...)
	if err != nil {
		t.Fatal(err)
	}
	if stats.TripsApplied != 4 || stats.LateOpened != 1 || stats.LateCleared != 1 {
		t.Fatalf("lifecycle: %+v", stats)
	}

	var resolution string
	var delay, maxDelay int
	var startedAt time.Time
	err = db.QueryRow(ctx, `SELECT resolution, (detail->>'delay_seconds')::int, (detail->>'max_delay_seconds')::int, started_at
		FROM incidents WHERE kind = 'late'`).Scan(&resolution, &delay, &maxDelay, &startedAt)
	if err != nil {
		t.Fatal(err)
	}
	if resolution != "cleared" || delay != 90 || maxDelay != 420 || !startedAt.Equal(stream[0].ObservedAt) {
		t.Fatalf("got resolution=%s delay=%d max=%d started=%v", resolution, delay, maxDelay, startedAt)
	}

	stats, err = s.applyBatch(ctx, nil, stream...)
	if err != nil {
		t.Fatal(err)
	}
	if stats.TripsOutdated != 4 || stats.TripsApplied != 0 {
		t.Fatalf("replay should be a no-op: %+v", stats)
	}
}

func TestUnscheduledAndImplausiblePredictionsAreSkipped(t *testing.T) {
	db := testdb.New(t)
	s := lateTestStore(t, db)
	scheduleStop(t, db, "late-1", 10, "08:00:00")

	unknown := predicted(0, time.Minute)
	unknown.TripID = "not-in-schedule"
	wrongDay := predicted(1, 26*time.Hour)

	stats, err := s.applyBatch(context.Background(), nil, unknown, wrongDay)
	if err != nil {
		t.Fatal(err)
	}
	if stats.TripsUnscheduled != 2 || stats.TripsApplied != 0 {
		t.Fatalf("got %+v", stats)
	}
}

func TestStallIsIgnoredWhileTheTripStaysOnSchedule(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := lateTestStore(t, db)
	for sequence := 10; sequence <= 100; sequence += 10 {
		scheduleStop(t, db, "trip-1", sequence, "08:00:00")
	}
	holding := func(vehicleID string) []report {
		first, later := busAt(0, 0), busAt(6, 0)
		for _, rep := range []*report{&first, &later} {
			rep.VehicleID, rep.StopSequence, rep.StartDate = vehicleID, 50, serviceDate
		}
		return []report{first, later}
	}
	setDelay := func(seconds int) {
		if _, err := db.Exec(ctx, `
			INSERT INTO trip_delays (trip_id, start_date, delay_seconds, observed_at) VALUES ('trip-1', $1, $2, $3)
			ON CONFLICT (trip_id, start_date) DO UPDATE SET delay_seconds = EXCLUDED.delay_seconds, observed_at = EXCLUDED.observed_at`,
			serviceDate, seconds, start.Add(6*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}

	setDelay(30)
	stats, err := s.applyBatch(ctx, holding("timepoint-hold"))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Opened != 0 || stats.OnSchedule != 1 {
		t.Fatalf("a vehicle holding while on schedule is not stalled: %+v", stats)
	}

	setDelay(400)
	stats, err = s.applyBatch(ctx, holding("falling-behind"))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Opened != 1 {
		t.Fatalf("a vehicle stuck while its trip falls behind is stalled: %+v", stats)
	}
	var recorded int
	if err := db.QueryRow(ctx, `SELECT (detail->>'delay_seconds')::int FROM incidents WHERE vehicle_id = 'falling-behind'`).Scan(&recorded); err != nil || recorded != 400 {
		t.Fatalf("stall should record the trip delay: %d %v", recorded, err)
	}
}

func TestLateTripExpiresAfterLeavingTheFeed(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := lateTestStore(t, db)
	scheduleStop(t, db, "late-1", 10, "08:00:00")
	scheduleStop(t, db, "other", 10, "08:20:00")

	stillRunning := predicted(15, 22*time.Minute)
	stillRunning.TripID = "other"
	if _, err := s.applyBatch(ctx, nil, predicted(0, 8*time.Minute), stillRunning); err != nil {
		t.Fatal(err)
	}
	stalls, lates, err := s.expireSilent(ctx, 10*time.Minute)
	if err != nil || stalls != 0 || lates != 1 {
		t.Fatalf("stalls=%d lates=%d err=%v", stalls, lates, err)
	}
	var resolution string
	if err := db.QueryRow(ctx, `SELECT resolution FROM incidents WHERE trip_id = 'late-1'`).Scan(&resolution); err != nil || resolution != "silent" {
		t.Fatalf("got %q %v", resolution, err)
	}
}

func TestLateTripRecordsWhetherAVehicleIsDrivingIt(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := lateTestStore(t, db)
	scheduleStop(t, db, "late-1", 10, "08:00:00")

	vehicleOnTrip := func() bool {
		t.Helper()
		var onTrip bool
		if err := db.QueryRow(ctx, `SELECT (detail->>'vehicle_on_trip')::bool FROM incidents WHERE kind = 'late'`).Scan(&onTrip); err != nil {
			t.Fatal(err)
		}
		return onTrip
	}

	if _, err := s.applyBatch(ctx, nil, predicted(0, 6*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if vehicleOnTrip() {
		t.Fatal("no vehicle has reported this trip yet")
	}

	departed := predicted(1, 7*time.Minute)
	if _, err := db.Exec(ctx, `
		INSERT INTO vehicle_tracks (vehicle_id, trip_id, route_id, anchor_lat, anchor_lon, moved_at, last_lat, last_lon, reported_at, updated_at)
		VALUES ('bus-9', 'late-1', '39', 42.3, -71.1, $1, 42.3, -71.1, $1, now())`, departed.ObservedAt); err != nil {
		t.Fatal(err)
	}
	if _, err := s.applyBatch(ctx, nil, departed); err != nil {
		t.Fatal(err)
	}
	if !vehicleOnTrip() {
		t.Fatal("bus-9 is now driving the trip")
	}
}

func TestStallAtATerminalIsClosed(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}
	for sequence := 10; sequence <= 100; sequence += 10 {
		scheduleStop(t, db, "trip-1", sequence, "08:00:00")
	}
	if _, err := db.Exec(ctx, `
		INSERT INTO incidents (incident_id, kind, route_id, vehicle_id, trip_id, started_at, last_seen_at)
		VALUES ('stalled:old', 'stalled', 'Green-B', 'parked', 'trip-1', $1, $1)`, start); err != nil {
		t.Fatal(err)
	}

	first, later := busAt(0, 0), busAt(6, 0)
	for _, rep := range []*report{&first, &later} {
		rep.VehicleID, rep.StopSequence, rep.TripID = "parked", 100, "trip-1"
	}
	stats, err := s.applyBatch(ctx, []report{first, later})
	if err != nil {
		t.Fatal(err)
	}
	var resolution string
	if err := db.QueryRow(ctx, `SELECT resolution FROM incidents WHERE incident_id = 'stalled:old'`).Scan(&resolution); err != nil {
		t.Fatal(err)
	}
	if resolution != "cleared" || stats.Resolved != 1 || stats.Opened != 0 {
		t.Fatalf("resolution=%q stats=%+v", resolution, stats)
	}
}

func TestAddedTripAtATerminalStationIsLayingOver(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	s := &store{db: db, rules: testRules}

	// Boston College has an arrival and a departure platform under one
	// station; scheduled Green-B trips start at the departure platform.
	for _, stmt := range []string{
		`INSERT INTO gtfs_stops (stop_id, name, parent_station) VALUES
			('place-lake', 'Boston College', NULL),
			('70106', 'Boston College', 'place-lake'),
			('70107', 'Boston College', 'place-lake'),
			('70110', 'South Street', NULL)`,
		`INSERT INTO gtfs_trips (trip_id, route_id, service_id) VALUES ('b-1', 'Green-B', 'weekday')`,
		`INSERT INTO gtfs_stop_times (trip_id, stop_sequence, stop_id) VALUES
			('b-1', 310, '70106'), ('b-1', 320, '70110'), ('b-1', 330, 'kenmore')`,
		`INSERT INTO incidents (incident_id, kind, route_id, vehicle_id, trip_id, started_at, last_seen_at)
			VALUES ('stalled:G-10070:old', 'stalled', 'Green-B', 'G-10070', 'ADDED-1', now(), now())`,
	} {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}

	stuck := func(vehicleID, stopID string) []report {
		first, later := busAt(0, 0), busAt(6, 0)
		for _, rep := range []*report{&first, &later} {
			rep.VehicleID, rep.TripID, rep.RouteID, rep.StopID, rep.StopSequence = vehicleID, "ADDED-1", "Green-B", stopID, 310
		}
		return []report{first, later}
	}
	batch := append(stuck("G-10070", "70107"), stuck("G-20000", "70110")...)
	stats, err := s.applyBatch(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Layover != 1 || stats.Opened != 1 || stats.Resolved != 1 {
		t.Fatalf("the train at Boston College is laying over and its old stall closes; the one at South Street is stalled: %+v", stats)
	}
	var stalledVehicle string
	if err := db.QueryRow(ctx, `SELECT vehicle_id FROM incidents WHERE kind = 'stalled' AND resolved_at IS NULL`).Scan(&stalledVehicle); err != nil || stalledVehicle != "G-20000" {
		t.Fatalf("open stall: %q %v", stalledVehicle, err)
	}
}
