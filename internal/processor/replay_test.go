package processor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"github.com/santhoshuppu4/lookout/internal/testdb"
	"google.golang.org/protobuf/proto"
)

// replayVehicleSpec is one made-up vehicle: it sits at stopSequence until
// moveAt, then drives off 500 m.
type replayVehicleSpec struct {
	vehicleID, tripID string
	stopSequence      uint32
	moveAt            time.Duration
}

func writeSnapshot(t *testing.T, dir, feed string, at time.Time, entities []*gtfs.FeedEntity) {
	t.Helper()
	encoded, err := proto.Marshal(&gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{GtfsRealtimeVersion: proto.String("2.0"), Timestamp: proto.Uint64(uint64(at.Unix()))},
		Entity: entities,
	})
	if err != nil {
		t.Fatal(err)
	}
	feedDir := filepath.Join(dir, feed)
	if err := os.MkdirAll(feedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(feedDir, at.Format("20060102T150405Z")+".pb"), encoded, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestEvaluateLabelsEachKindOfStall(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	for _, tripID := range []string{"trip-a", "trip-b", "trip-c", "trip-d", "trip-e"} {
		for i := 0; i < 10; i++ {
			scheduleStop(t, db, tripID, 10*(i+1), fmt.Sprintf("08:%02d:00", 2*i))
		}
	}

	vehicles := []replayVehicleSpec{
		{"stuck-and-losing-time", "trip-a", 50, 8 * time.Minute},
		{"waiting-at-trip-start", "trip-b", 10, 8 * time.Minute},
		{"holding-on-schedule", "trip-c", 50, 8 * time.Minute},
		{"stuck-no-predictions", "trip-d", 50, 8 * time.Minute},
	}
	// trip-a falls from 1 to 6 minutes late while its vehicle sits still;
	// trip-b and trip-c stay on time; trip-e is 6 minutes late with no vehicle.
	delayAt := map[string]func(elapsed time.Duration) time.Duration{
		"trip-a": func(elapsed time.Duration) time.Duration {
			return time.Minute + min(elapsed, 8*time.Minute)*5/8
		},
		"trip-b": func(time.Duration) time.Duration { return 0 },
		"trip-c": func(time.Duration) time.Duration { return 0 },
		"trip-e": func(time.Duration) time.Duration { return 6 * time.Minute },
	}

	dir := t.TempDir()
	scheduledNextStop := time.Date(2026, 12, 27, 13, 10, 0, 0, time.UTC) // stop 60 at 08:10 Boston
	for elapsed := time.Duration(0); elapsed <= 12*time.Minute; elapsed += 10 * time.Second {
		at := start.Add(elapsed)

		var vehicleEntities []*gtfs.FeedEntity
		for i, spec := range vehicles {
			lat, sequence := 42.30+0.01*float32(i), spec.stopSequence
			if elapsed >= spec.moveAt {
				lat, sequence = lat+0.005, sequence+10
			}
			vehicleEntities = append(vehicleEntities, &gtfs.FeedEntity{
				Id: proto.String(spec.vehicleID),
				Vehicle: &gtfs.VehiclePosition{
					Trip:                &gtfs.TripDescriptor{TripId: proto.String(spec.tripID), RouteId: proto.String("39"), StartDate: proto.String("20261227")},
					Vehicle:             &gtfs.VehicleDescriptor{Id: proto.String(spec.vehicleID)},
					Position:            &gtfs.Position{Latitude: proto.Float32(lat), Longitude: proto.Float32(-71.06)},
					CurrentStopSequence: proto.Uint32(sequence),
					StopId:              proto.String(fmt.Sprintf("s%d", sequence)),
					Timestamp:           proto.Uint64(uint64(at.Unix())),
				},
			})
		}
		writeSnapshot(t, dir, "vehicles", at, vehicleEntities)

		var tripEntities []*gtfs.FeedEntity
		for tripID, delay := range delayAt {
			tripEntities = append(tripEntities, &gtfs.FeedEntity{
				Id: proto.String(tripID),
				TripUpdate: &gtfs.TripUpdate{
					Trip: &gtfs.TripDescriptor{TripId: proto.String(tripID), RouteId: proto.String("39"), StartDate: proto.String("20261227")},
					StopTimeUpdate: []*gtfs.TripUpdate_StopTimeUpdate{{
						StopSequence: proto.Uint32(60), StopId: proto.String("s60"),
						Arrival: &gtfs.TripUpdate_StopTimeEvent{Time: proto.Int64(scheduledNextStop.Add(delay(elapsed)).Unix())},
					}},
				},
			})
		}
		writeSnapshot(t, dir, "trips", at, tripEntities)
	}

	eval, err := Evaluate(ctx, db, dir, EvalConfig{
		MoveRadiusMeters: 50, StallAfter: 5 * time.Minute, LayoverStops: 2,
		OnScheduleBelow: 2 * time.Minute, SilentAfter: 10 * time.Minute, LateAfter: 5 * time.Minute,
		Agency: boston(t), LostAtLeast: 2 * time.Minute, BehindAtLeast: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	labels := map[string]StallCase{}
	for _, stall := range eval.Cases {
		labels[stall.VehicleID] = stall
	}
	want := map[string]struct {
		label                     Label
		passesLayover, passesGate bool
	}{
		"stuck-and-losing-time": {LabelReal, true, true},
		"waiting-at-trip-start": {LabelFalse, false, false},
		"holding-on-schedule":   {LabelFalse, true, false},
		"stuck-no-predictions":  {LabelUnknown, true, true},
	}
	if len(eval.Cases) != len(want) {
		t.Fatalf("want one stall per vehicle, got %+v", eval.Cases)
	}
	for vehicleID, expected := range want {
		got := labels[vehicleID]
		if got.Label != expected.label || got.PassesLayover != expected.passesLayover || got.PassesGate != expected.passesGate {
			t.Errorf("%s: got label=%s layover=%v gate=%v, want %+v", vehicleID, got.Label, got.PassesLayover, got.PassesGate, expected)
		}
	}
	if real := labels["stuck-and-losing-time"]; !real.MovedAt.Equal(start) || !real.EndedAt.Equal(start.Add(8*time.Minute)) {
		t.Errorf("episode bounds: %v to %v", real.MovedAt, real.EndedAt)
	}

	if eval.NoRules != (Tally{Alerts: 4, Real: 1, False: 2, Unknown: 1}) ||
		eval.LayoverOnly != (Tally{Alerts: 3, Real: 1, False: 1, Unknown: 1}) ||
		eval.BothRules != (Tally{Alerts: 2, Real: 1, False: 0, Unknown: 1}) {
		t.Errorf("tallies: none=%+v layover=%+v both=%+v", eval.NoRules, eval.LayoverOnly, eval.BothRules)
	}
	if eval.BothRules.Precision() != 1 {
		t.Errorf("precision with both rules: %v", eval.BothRules.Precision())
	}
	if eval.RealAlertedAsStall != 1 || eval.RealCoveredByLate != 0 || eval.RealMissed != 0 {
		t.Errorf("real stall outcomes: alerted=%d covered=%d missed=%d", eval.RealAlertedAsStall, eval.RealCoveredByLate, eval.RealMissed)
	}
	if real := labels["stuck-and-losing-time"]; !real.TripWentLate || *real.StopsBefore != 4 || *real.StopsAfter != 5 {
		t.Errorf("trip-a went 6 minutes late at stop 50 of 10..100: %+v", real)
	}
	if eval.LateTrips != 2 || eval.LateWhileRunning != 1 || eval.LateBeforeDeparture != 1 {
		t.Errorf("late split: %d trips, %d running, %d before departure", eval.LateTrips, eval.LateWhileRunning, eval.LateBeforeDeparture)
	}

	windowed, err := Evaluate(ctx, db, dir, EvalConfig{
		MoveRadiusMeters: 50, StallAfter: 5 * time.Minute, LayoverStops: 2, SilentAfter: 10 * time.Minute,
		Agency: boston(t), Since: start.Add(9 * time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if windowed.VehicleSnapshots != 19 || len(windowed.Cases) != 0 {
		t.Errorf("-since should drop the stalls: %d snapshots, %d cases", windowed.VehicleSnapshots, len(windowed.Cases))
	}
}

func TestDelaySeriesOnlyAnswersWithFreshDelays(t *testing.T) {
	var series delaySeries
	for elapsed := time.Duration(0); elapsed <= time.Minute; elapsed += 10 * time.Second {
		series.add(start.Add(elapsed), 3*time.Minute)
	}
	series.add(start.Add(70*time.Second), 4*time.Minute)
	if len(series) != 2 {
		t.Fatalf("equal delays should share a run: %+v", series)
	}
	cases := []struct {
		at    time.Duration
		want  time.Duration
		known bool
	}{
		{-time.Second, 0, false},
		{30 * time.Second, 3 * time.Minute, true},
		{70 * time.Second, 4 * time.Minute, true},
		{70*time.Second + delayFreshFor, 4 * time.Minute, true},
		{71*time.Second + delayFreshFor, 0, false},
	}
	for _, tc := range cases {
		got, known := series.at(start.Add(tc.at))
		if got != tc.want || known != tc.known {
			t.Errorf("at +%v: got %v %v, want %v %v", tc.at, got, known, tc.want, tc.known)
		}
	}
	var missing *delaySeries
	if _, known := missing.at(start); known {
		t.Error("a trip with no delays knows nothing")
	}
}

func TestRealStallAtTerminalIsCoveredOnlyWhenTheTripGoesLate(t *testing.T) {
	before, after := 0, 9
	atTerminal := StallCase{Label: LabelReal, StopsBefore: &before, StopsAfter: &after}
	var eval Evaluation

	eval.countRealStall(&atTerminal, 2)
	atTerminal.TripWentLate = true
	eval.countRealStall(&atTerminal, 2)

	if eval.RealMissed != 1 || eval.RealMissedAtFirstStops != 1 || eval.RealCoveredByLate != 1 {
		t.Errorf("got %+v", eval)
	}

	var series delaySeries
	series.add(start, time.Minute)
	series.add(start.Add(time.Minute), 6*time.Minute)
	if !series.reaches(5*time.Minute, start, start.Add(time.Minute)) || series.reaches(5*time.Minute, start, start.Add(30*time.Second)) {
		t.Error("reaches should only see the 6-minute run when the window includes it")
	}
}
