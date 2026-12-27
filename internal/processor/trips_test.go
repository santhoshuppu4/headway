package processor

import (
	"errors"
	"testing"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

func boston(t *testing.T) *time.Location {
	t.Helper()
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	return zone
}

func TestScheduledAt(t *testing.T) {
	zone := boston(t)
	cases := []struct {
		name    string
		date    time.Time
		seconds int32
		want    time.Time
	}{
		{"winter morning", time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC), 8 * 3600,
			time.Date(2026, 12, 27, 13, 0, 0, 0, time.UTC)},
		{"past midnight belongs to the previous service day", time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC), 25*3600 + 10*60,
			time.Date(2026, 12, 28, 6, 10, 0, 0, time.UTC)},
		// Clocks jump from 02:00 to 03:00 on 2027-03-14. Counting from midnight
		// would put 08:00 an hour late; counting from noon minus 12h does not.
		{"daylight saving starts", time.Date(2027, 3, 14, 0, 0, 0, 0, time.UTC), 8 * 3600,
			time.Date(2027, 3, 14, 12, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		if got := scheduledAt(tc.date, tc.seconds, zone); !got.Equal(tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got.UTC(), tc.want)
		}
	}
}

func TestLateRulesHysteresis(t *testing.T) {
	r := lateRules{LateAfter: 5 * time.Minute, ClearBelow: 3 * time.Minute}
	cases := map[time.Duration]lateAction{
		10 * time.Minute: lateOpen,
		5 * time.Minute:  lateOpen,
		4 * time.Minute:  lateHold,
		3 * time.Minute:  lateHold,
		2 * time.Minute:  lateClear,
		-1 * time.Minute: lateClear,
	}
	for delay, want := range cases {
		if got := r.decide(delay); got != want {
			t.Errorf("delay %v: got %v, want %v", delay, got, want)
		}
	}
}

func encodeTripUpdate(t *testing.T, update *gtfs.TripUpdate) []byte {
	t.Helper()
	encoded, err := proto.Marshal(&gtfs.FeedEntity{Id: proto.String("e"), TripUpdate: update})
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestDecodeTripUpdatePicksTheNextPredictedStop(t *testing.T) {
	skipped := gtfs.TripUpdate_StopTimeUpdate_SKIPPED
	update := &gtfs.TripUpdate{
		Trip: &gtfs.TripDescriptor{
			TripId: proto.String("t1"), RouteId: proto.String("Red"), DirectionId: proto.Uint32(1),
			StartDate: proto.String("20261227"),
		},
		StopTimeUpdate: []*gtfs.TripUpdate_StopTimeUpdate{
			{StopSequence: proto.Uint32(10), StopId: proto.String("a"), ScheduleRelationship: &skipped,
				Arrival: &gtfs.TripUpdate_StopTimeEvent{Time: proto.Int64(100)}},
			{StopSequence: proto.Uint32(20), StopId: proto.String("b")},
			{StopSequence: proto.Uint32(30), StopId: proto.String("c"),
				Departure: &gtfs.TripUpdate_StopTimeEvent{Time: proto.Int64(1798380000)}},
		},
	}
	prediction, err := decodeTripUpdate(encodeTripUpdate(t, update))
	if err != nil {
		t.Fatal(err)
	}
	if prediction.StopSequence != 30 || prediction.StopID != "c" || prediction.PredictedAt.Unix() != 1798380000 {
		t.Fatalf("should skip the skipped stop and the stop without a time: %+v", prediction)
	}
	if !prediction.StartDate.Equal(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)) || *prediction.DirectionID != 1 {
		t.Errorf("trip fields: %+v", prediction)
	}

	canceled := gtfs.TripDescriptor_CANCELED
	update.Trip.ScheduleRelationship = &canceled
	if _, err := decodeTripUpdate(encodeTripUpdate(t, update)); !errors.Is(err, errNotAReport) {
		t.Errorf("canceled trip: got %v", err)
	}
	update.Trip.ScheduleRelationship = nil
	update.Trip.StartDate = nil
	if _, err := decodeTripUpdate(encodeTripUpdate(t, update)); !errors.Is(err, errNotAReport) {
		t.Errorf("trip without a start date: got %v", err)
	}
}
