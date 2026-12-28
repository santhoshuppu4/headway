package processor

import (
	"errors"
	"math"
	"testing"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

var (
	start     = time.Date(2026, 12, 27, 14, 0, 0, 0, time.UTC)
	testRules = rules{MoveRadiusMeters: 50, StallAfter: 5 * time.Minute, LayoverStops: 2}
)

// metersNorth offsets a latitude; one degree of latitude is ~111,195 m.
func metersNorth(lat, meters float64) float64 { return lat + meters/111195 }

func busAt(minutes, metersFromStart float64) report {
	return report{
		VehicleID:    "y1869",
		TripID:       "trip-1",
		RouteID:      "1",
		StopSequence: 7,
		Lat:          metersNorth(42.3601, metersFromStart),
		Lon:          -71.0589,
		ReportedAt:   start.Add(time.Duration(minutes * float64(time.Minute))),
	}
}

func replay(reports ...report) (verdicts []verdict) {
	var current *track
	for _, rep := range reports {
		outcome := testRules.apply(current, rep)
		verdicts = append(verdicts, outcome)
		next := outcome.Next
		current = &next
	}
	return verdicts
}

func TestStallOpensAfterThresholdEvenWhileCreeping(t *testing.T) {
	verdicts := replay(
		busAt(0, 0),
		busAt(2, 15),
		busAt(4, 30),
		busAt(5, 45), // 45 m from where it stopped: still inside the radius
		busAt(6, 140),
	)
	for i, want := range []bool{false, false, false, true, false} {
		if verdicts[i].Stalled != want {
			t.Errorf("report %d: stalled=%v, want %v", i, verdicts[i].Stalled, want)
		}
	}
	if !verdicts[4].Moved {
		t.Error("leaving the radius should count as moving")
	}
	if got := verdicts[3].Next.MovedAt; !got.Equal(start) {
		t.Errorf("stall should date from when the bus stopped, got %v", got)
	}
}

func TestLayoverZone(t *testing.T) {
	cases := []struct {
		name     string
		sequence uint32
		position tripPosition
		want     bool
	}{
		{"first stop", 310, tripPosition{Known: true, StopsBefore: 0, StopsAfter: 34}, true},
		{"second stop", 320, tripPosition{Known: true, StopsBefore: 1, StopsAfter: 33}, true},
		{"mid-route", 490, tripPosition{Known: true, StopsBefore: 17, StopsAfter: 21}, false},
		{"second to last", 700, tripPosition{Known: true, StopsBefore: 33, StopsAfter: 1}, true},
		{"last stop", 710, tripPosition{Known: true, StopsBefore: 34, StopsAfter: 0}, true},
		{"unknown trip, sequence 1", 1, tripPosition{}, true},
		{"unknown trip, mid sequence", 7, tripPosition{}, false},
		{"unknown trip at a terminal of its route", 310, tripPosition{AtTerminal: true}, true},
	}
	for _, tc := range cases {
		rep := busAt(0, 0)
		rep.StopSequence = tc.sequence
		if got := testRules.inLayoverZone(rep, tc.position); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestOutOfServiceVehicleIsNotAStall(t *testing.T) {
	parked := busAt(0, 0)
	parked.TripID = ""
	later := parked
	later.ReportedAt = start.Add(30 * time.Minute)
	if replay(parked, later)[1].Stalled {
		t.Fatal("a vehicle with no trip was flagged as stalled")
	}
}

func TestNewTripResetsTheAnchor(t *testing.T) {
	nextTrip := busAt(6, 0)
	nextTrip.TripID = "trip-2"
	verdicts := replay(busAt(0, 0), nextTrip)
	if verdicts[1].Stalled || !verdicts[1].Next.MovedAt.Equal(nextTrip.ReportedAt) {
		t.Fatalf("starting a new trip should reset the stall clock: %+v", verdicts[1])
	}
}

func TestOutdatedReportsAreIgnored(t *testing.T) {
	verdicts := replay(busAt(0, 0), busAt(3, 0), busAt(3, 0), busAt(1, 500))
	if !verdicts[2].Outdated || !verdicts[3].Outdated {
		t.Fatalf("duplicate and older reports must be ignored: %+v", verdicts)
	}
	if !verdicts[3].Next.ReportedAt.Equal(busAt(3, 0).ReportedAt) {
		t.Error("an outdated report must not change the track")
	}
}

func TestStallIncidentIDIsStableAcrossReports(t *testing.T) {
	verdicts := replay(busAt(0, 0), busAt(6, 10), busAt(8, 20))
	first := stallIncidentID("y1869", verdicts[1].Next.MovedAt)
	second := stallIncidentID("y1869", verdicts[2].Next.MovedAt)
	if first != second || first != "stalled:y1869:1798380000" {
		t.Fatalf("ids differ or changed format: %q vs %q", first, second)
	}
}

func TestDistanceMeters(t *testing.T) {
	// Boston Common to Fenway Park is about 2.76 km.
	got := distanceMeters(42.3550, -71.0656, 42.3467, -71.0972)
	if math.Abs(got-2756) > 5 {
		t.Fatalf("got %.0f m", got)
	}
}

func TestDecodeReport(t *testing.T) {
	entity := &gtfs.FeedEntity{Id: proto.String("e1"), Vehicle: &gtfs.VehiclePosition{
		Vehicle:             &gtfs.VehicleDescriptor{Id: proto.String("y1869")},
		Trip:                &gtfs.TripDescriptor{TripId: proto.String("t"), RouteId: proto.String("1"), DirectionId: proto.Uint32(1)},
		Position:            &gtfs.Position{Latitude: proto.Float32(42.36), Longitude: proto.Float32(-71.06)},
		Timestamp:           proto.Uint64(uint64(start.Unix())),
		CurrentStopSequence: proto.Uint32(4),
		StopId:              proto.String("64"),
	}}
	encoded, _ := proto.Marshal(entity)
	rep, err := decodeReport(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if rep.VehicleID != "y1869" || rep.DirectionID == nil || *rep.DirectionID != 1 || rep.StopSequence != 4 || !rep.ReportedAt.Equal(start) {
		t.Fatalf("got %+v", rep)
	}

	entity.Vehicle.Position = nil
	noPosition, _ := proto.Marshal(entity)
	if _, err := decodeReport(noPosition); !errors.Is(err, errNotAReport) {
		t.Errorf("missing position: got %v, want errNotAReport", err)
	}
	if _, err := decodeReport([]byte{0xff, 0xff}); err == nil || errors.Is(err, errNotAReport) {
		t.Errorf("garbage bytes should be a decode error, got %v", err)
	}
}
