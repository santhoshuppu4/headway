package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"github.com/santhoshuppu4/headway/internal/gtfsrt"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

var feedTime = time.Date(2026, 12, 27, 14, 0, 0, 0, time.UTC)

func unixSeconds(t time.Time) *uint64 { u := uint64(t.Unix()); return &u }

func vehicleEntity(id string, reported time.Time) *gtfs.FeedEntity {
	return &gtfs.FeedEntity{Id: proto.String("e-" + id), Vehicle: &gtfs.VehiclePosition{
		Vehicle:   &gtfs.VehicleDescriptor{Id: proto.String(id)},
		Trip:      &gtfs.TripDescriptor{TripId: proto.String("trip-" + id), RouteId: proto.String("1")},
		Timestamp: unixSeconds(reported),
	}}
}

func feedOf(at time.Time, entities ...*gtfs.FeedEntity) *gtfs.FeedMessage {
	return &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{GtfsRealtimeVersion: proto.String("2.0"), Timestamp: unixSeconds(at)},
		Entity: entities,
	}
}

func TestVehicleRecordsDropsDuplicatesAndStaleReports(t *testing.T) {
	first := feedOf(feedTime,
		vehicleEntity("v1", feedTime.Add(-10*time.Second)),
		vehicleEntity("v2", feedTime.Add(-20*time.Second)),
		vehicleEntity("v3", feedTime.Add(-10*time.Minute)),
		&gtfs.FeedEntity{Vehicle: &gtfs.VehiclePosition{}},
	)
	records, seen, drops := vehicleRecords(first, nil, 5*time.Minute)
	if len(records) != 2 || drops.Stale != 1 || drops.Unkeyed != 1 {
		t.Fatalf("first poll: got %d records, drops %+v", len(records), drops)
	}

	rec := records[0]
	if string(rec.Key) != "v1" || !rec.Timestamp.Equal(feedTime.Add(-10*time.Second)) {
		t.Errorf("record key/time: got %q at %v", rec.Key, rec.Timestamp)
	}
	var decoded gtfs.FeedEntity
	if err := proto.Unmarshal(rec.Value, &decoded); err != nil || decoded.GetVehicle().GetTrip().GetTripId() != "trip-v1" {
		t.Errorf("value does not round-trip: %v %v", err, decoded.GetVehicle())
	}

	second := feedOf(feedTime.Add(10*time.Second),
		vehicleEntity("v1", feedTime.Add(-10*time.Second)),
		vehicleEntity("v2", feedTime.Add(5*time.Second)),
	)
	records, _, drops = vehicleRecords(second, seen, 5*time.Minute)
	if len(records) != 1 || string(records[0].Key) != "v2" || drops.Duplicate != 1 {
		t.Fatalf("second poll: got %d records, drops %+v", len(records), drops)
	}
}

func TestTripRecordsPublishOnlyChangedPredictions(t *testing.T) {
	trip := func(id string, arrival int64) *gtfs.FeedEntity {
		return &gtfs.FeedEntity{Id: proto.String(id), TripUpdate: &gtfs.TripUpdate{
			Trip: &gtfs.TripDescriptor{TripId: proto.String(id), RouteId: proto.String("Red")},
			StopTimeUpdate: []*gtfs.TripUpdate_StopTimeUpdate{
				{StopId: proto.String("place-pktrm"), Arrival: &gtfs.TripUpdate_StopTimeEvent{Time: proto.Int64(arrival)}},
			},
		}}
	}
	records, seen, _ := tripRecords(feedOf(feedTime, trip("a", 100), trip("b", 200)), nil)
	if len(records) != 2 {
		t.Fatalf("first poll: got %d records", len(records))
	}
	records, _, drops := tripRecords(feedOf(feedTime, trip("a", 100), trip("b", 260)), seen)
	if len(records) != 1 || string(records[0].Key) != "b" || drops.Duplicate != 1 {
		t.Fatalf("second poll: got %d records, drops %+v", len(records), drops)
	}
}

func TestFailedPublishIsRetriedNextPoll(t *testing.T) {
	vehicles, _ := proto.Marshal(feedOf(feedTime,
		vehicleEntity("v1", feedTime.Add(-5*time.Second)),
		vehicleEntity("v2", feedTime.Add(-5*time.Second)),
	))
	trips, _ := proto.Marshal(feedOf(feedTime))
	mux := http.NewServeMux()
	mux.HandleFunc("/vehicles", func(w http.ResponseWriter, r *http.Request) { w.Write(vehicles) })
	mux.HandleFunc("/trips", func(w http.ResponseWriter, r *http.Request) { w.Write(trips) })
	feedServer := httptest.NewServer(mux)
	defer feedServer.Close()

	in := &Ingester{
		cfg: Config{
			VehiclesURL: feedServer.URL + "/vehicles", TripsURL: feedServer.URL + "/trips",
			VehicleTopic: "vehicle.positions", TripTopic: "trip.updates",
			StaleAfter: 5 * time.Minute,
		},
		feeds: gtfsrt.NewClient(2 * time.Second),
		log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	brokerDown := true
	var acked []*kgo.Record
	in.produce = func(_ context.Context, records ...*kgo.Record) error {
		if brokerDown {
			return errors.New("broker unavailable")
		}
		acked = append(acked, records...)
		return nil
	}

	if err := in.PollOnce(context.Background()); err == nil {
		t.Fatal("expected the poll to report the produce failure")
	}
	brokerDown = false
	if err := in.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(acked) != 2 {
		t.Fatalf("after recovery: got %d acked records, want both vehicles", len(acked))
	}
	if err := in.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(acked) != 2 {
		t.Fatalf("unchanged feed was republished: %d acked records", len(acked))
	}
	if acked[0].Topic != "vehicle.positions" {
		t.Errorf("topic: got %q", acked[0].Topic)
	}
}

func TestRecordSnapshotWritesEachFeedTimeOnce(t *testing.T) {
	dir := t.TempDir()
	if err := recordSnapshot(dir, "vehicles", feedTime, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := recordSnapshot(dir, "vehicles", feedTime, []byte("second")); err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "vehicles", "20261227T140000Z.pb"))
	if err != nil || string(saved) != "first" {
		t.Fatalf("got %q, %v", saved, err)
	}
}
