package gtfsrt

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

var feedTime = time.Date(2026, 12, 27, 9, 0, 0, 0, time.UTC)

func unixSeconds(t time.Time) *uint64 { u := uint64(t.Unix()); return &u }

func vehicle(id, trip, route string, reported time.Time) *gtfs.FeedEntity {
	v := &gtfs.VehiclePosition{
		Vehicle:   &gtfs.VehicleDescriptor{Id: proto.String(id)},
		Position:  &gtfs.Position{Latitude: proto.Float32(42.35), Longitude: proto.Float32(-71.06)},
		Timestamp: unixSeconds(reported),
	}
	if trip != "" {
		v.Trip = &gtfs.TripDescriptor{TripId: proto.String(trip), RouteId: proto.String(route)}
	}
	return &gtfs.FeedEntity{Id: proto.String(id), Vehicle: v}
}

func vehicleFeed() *gtfs.FeedMessage {
	return &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{GtfsRealtimeVersion: proto.String("2.0"), Timestamp: unixSeconds(feedTime)},
		Entity: []*gtfs.FeedEntity{
			vehicle("v1", "t1", "1", feedTime.Add(-10*time.Second)),
			vehicle("v2", "t2", "1", feedTime.Add(-20*time.Second)),
			vehicle("v3", "t3", "39", feedTime.Add(-6*time.Minute)), // stale
			vehicle("v4", "", "", feedTime),                         // not in service
		},
	}
}

func TestSummarizeVehicles(t *testing.T) {
	s := SummarizeVehicles(vehicleFeed(), feedTime.Add(30*time.Second))

	if s.Vehicles != 4 || s.WithTrip != 3 || s.WithPosition != 4 {
		t.Fatalf("counts: got vehicles=%d withTrip=%d withPos=%d", s.Vehicles, s.WithTrip, s.WithPosition)
	}
	if s.Stale != 1 {
		t.Errorf("stale: got %d, want 1", s.Stale)
	}
	if s.FeedAge != 30*time.Second {
		t.Errorf("feed age: got %v, want 30s", s.FeedAge)
	}
	if s.MaxReportLag != 6*time.Minute {
		t.Errorf("max report lag: got %v, want 6m", s.MaxReportLag)
	}
	if s.Routes() != 2 {
		t.Errorf("routes: got %d, want 2", s.Routes())
	}
	top := s.TopRoutes(1)
	if len(top) != 1 || top[0] != (RouteCount{Route: "1", Count: 2}) {
		t.Errorf("top routes: got %+v", top)
	}
}

func TestSummarizeTrips(t *testing.T) {
	delayed := func(sec int32) *gtfs.TripUpdate_StopTimeEvent {
		return &gtfs.TripUpdate_StopTimeEvent{Delay: proto.Int32(sec)}
	}
	trip := func(id, route string, stops ...*gtfs.TripUpdate_StopTimeUpdate) *gtfs.FeedEntity {
		return &gtfs.FeedEntity{Id: proto.String(id), TripUpdate: &gtfs.TripUpdate{
			Trip:           &gtfs.TripDescriptor{TripId: proto.String(id), RouteId: proto.String(route)},
			StopTimeUpdate: stops,
		}}
	}
	feed := &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{GtfsRealtimeVersion: proto.String("2.0"), Timestamp: unixSeconds(feedTime)},
		Entity: []*gtfs.FeedEntity{
			trip("a", "1", &gtfs.TripUpdate_StopTimeUpdate{Arrival: delayed(420)}),                                          // 7 min late
			trip("b", "1", &gtfs.TripUpdate_StopTimeUpdate{Departure: delayed(60)}),                                         // on time
			trip("c", "39", &gtfs.TripUpdate_StopTimeUpdate{Arrival: &gtfs.TripUpdate_StopTimeEvent{Time: proto.Int64(1)}}), // time only, no delay
			trip("d", "39"), // no predictions
		},
	}
	s := SummarizeTrips(feed, feedTime)
	if s.Trips != 4 || s.WithStop != 3 || s.WithDelay != 2 || s.Delayed != 1 {
		t.Fatalf("got trips=%d withStop=%d withDelay=%d delayed=%d", s.Trips, s.WithStop, s.WithDelay, s.Delayed)
	}
	if s.MaxDelay != 7*time.Minute {
		t.Errorf("max delay: got %v", s.MaxDelay)
	}
	if got := s.TopDelayedRoutes(5); len(got) != 1 || got[0].Route != "1" {
		t.Errorf("top delayed: got %+v", got)
	}
}

func TestFetchDecodesFeed(t *testing.T) {
	feedBytes, err := proto.Marshal(vehicleFeed())
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "headway/") {
			t.Errorf("missing User-Agent, got %q", r.Header.Get("User-Agent"))
		}
		w.Write(feedBytes)
	}))
	defer srv.Close()

	snap, err := NewClient(2*time.Second).Fetch(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Raw) != len(feedBytes) || len(snap.Feed.GetEntity()) != 4 {
		t.Fatalf("got bytes=%d entities=%d", len(snap.Raw), len(snap.Feed.GetEntity()))
	}
}

func TestFetchErrors(t *testing.T) {
	badFeeds := map[string]http.HandlerFunc{
		"non-200":   func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
		"garbage":   func(w http.ResponseWriter, r *http.Request) { w.Write([]byte{0xff, 0xff, 0xff}) },
		"no header": func(w http.ResponseWriter, r *http.Request) {},
	}
	for name, serve := range badFeeds {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(serve)
			defer srv.Close()
			if _, err := NewClient(2*time.Second).Fetch(context.Background(), srv.URL); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestFetchTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()
	_, err := NewClient(50*time.Millisecond).Fetch(context.Background(), srv.URL)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	var netErr interface{ Timeout() bool }
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected a timeout, got %v", err)
	}
}
