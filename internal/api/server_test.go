package api

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/headway/internal/testdb"
)

var feedAt = time.Date(2026, 12, 28, 17, 0, 0, 0, time.UTC)

func seed(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	statements := []string{
		`INSERT INTO gtfs_routes (route_id, short_name, long_name, route_type) VALUES
			('Red', NULL, 'Red Line', 1), ('741', 'SL1', NULL, 3), ('39', '39', NULL, 3)`,
		`INSERT INTO gtfs_stops (stop_id, name) VALUES ('place-jfk', 'JFK/UMass')`,
		`INSERT INTO vehicle_tracks (vehicle_id, trip_id, route_id, anchor_lat, anchor_lon, moved_at, last_lat, last_lon, reported_at) VALUES
			('r1', 'red-1', 'Red', 42.32, -71.05, $1::timestamptz - interval '9 minutes', 42.32, -71.05, $1),
			('b1', 'sl1-1', '741', 42.36, -71.02, $1, 42.36, -71.02, $1::timestamptz - interval '30 seconds'),
			('b2', '39-1', '39', 42.34, -71.09, $1, 42.34, -71.09, $1),
			('gone', '39-2', '39', 42.30, -71.10, $1, 42.30, -71.10, $1::timestamptz - interval '20 minutes'),
			('parked', NULL, NULL, 42.30, -71.10, $1, 42.30, -71.10, $1)`,
		`INSERT INTO incidents (incident_id, kind, route_id, vehicle_id, trip_id, stop_id, lat, lon, started_at, last_seen_at) VALUES
			('stalled:r1', 'stalled', 'Red', 'r1', 'red-1', 'place-jfk', 42.32, -71.05, $1::timestamptz - interval '9 minutes', $1)`,
		`INSERT INTO incidents (incident_id, kind, route_id, trip_id, started_at, last_seen_at, detail) VALUES
			('late:sl1-1', 'late', '741', 'sl1-1', $1, $1, '{"delay_seconds": 1260, "vehicle_on_trip": true}'),
			('late:39-1', 'late', '39', '39-1', $1, $1, '{"delay_seconds": 200, "vehicle_on_trip": true}')`,
		`INSERT INTO trip_delays (trip_id, start_date, delay_seconds, observed_at) VALUES ('sl1-1', '2026-12-28', 1260, $1)`,
		`INSERT INTO rider_alerts (route_id, version, level, signature, headline, body, facts, source, write_ms, created_at) VALUES
			('Red', 1, 'minor', 's', 'Red Line: a train is stopped', 'b', '{"route": "Red Line"}', 'template', 0, $1),
			('Red', 2, 'clear', 'clear', 'Red Line: service is back to normal', 'b', '{"route": "Red Line"}', 'llm', 800, $1),
			('741', 1, 'major', 's', 'SL1: delays of about 21 minutes', 'b', '{"route": "SL1"}', 'llm', 1100, $1)`,
	}
	for _, statement := range statements {
		var args []any
		if strings.Contains(statement, "$1") {
			args = append(args, feedAt)
		}
		if _, err := db.Exec(context.Background(), statement, args...); err != nil {
			t.Fatalf("%v\n%s", err, statement)
		}
	}
}

func testServer(t *testing.T) (*httptest.Server, *Hub) {
	t.Helper()
	db := testdb.New(t)
	seed(t, db)
	hub := NewHub()
	server := NewServer(Config{LateAfter: 5 * time.Minute, AllowOrigin: "http://localhost:3000"}, db, hub,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return httpServer, hub
}

func getJSON(t *testing.T, url string, into any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("%s: %s %s", url, resp.Status, body)
	}
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		t.Fatal(err)
	}
}

func TestEndpoints(t *testing.T) {
	server, _ := testServer(t)

	var summary Summary
	getJSON(t, server.URL+"/api/summary", &summary)
	if summary.VehiclesInService != 3 || summary.TripsLate != 1 || summary.VehiclesStopped != 1 || summary.RoutesAlerting != 1 ||
		summary.FeedAt == nil || !summary.FeedAt.Equal(feedAt) {
		t.Errorf("summary: %+v", summary)
	}

	var vehicles []Vehicle
	getJSON(t, server.URL+"/api/vehicles", &vehicles)
	status := map[string]string{}
	for _, vehicle := range vehicles {
		status[vehicle.VehicleID] = vehicle.Status + " " + vehicle.Route
	}
	want := map[string]string{"r1": "stopped Red Line", "b1": "late SL1", "b2": "ok Route 39"}
	if len(status) != len(want) {
		t.Errorf("vehicles should leave out the one silent for 20 minutes and the one with no trip: %v", status)
	}
	for vehicleID, expected := range want {
		if status[vehicleID] != expected {
			t.Errorf("vehicle %s: got %q, want %q", vehicleID, status[vehicleID], expected)
		}
	}

	var incidents []Incident
	getJSON(t, server.URL+"/api/incidents/open", &incidents)
	if len(incidents) != 2 || incidents[0].Kind != "stalled" || *incidents[0].Stop != "JFK/UMass" ||
		incidents[1].Route != "SL1" || *incidents[1].DelaySeconds != 1260 {
		t.Errorf("incidents should be the stall, then the 21-minute trip, without the 200-second one: %+v", incidents)
	}

	var active []Alert
	getJSON(t, server.URL+"/api/alerts/active", &active)
	if len(active) != 1 || active[0].Route != "SL1" || active[0].Level != "major" {
		t.Errorf("only SL1 is alerting; the Red Line has cleared: %+v", active)
	}

	var recent []Alert
	getJSON(t, server.URL+"/api/alerts/recent?limit=2", &recent)
	if len(recent) != 2 || recent[0].Route != "SL1" {
		t.Errorf("recent alerts, newest first: %+v", recent)
	}
}

func TestOnlyTheConsoleOriginIsAllowed(t *testing.T) {
	server, _ := testServer(t)
	for origin, allowed := range map[string]bool{"http://localhost:3000": true, "https://example.com": false} {
		req, _ := http.NewRequest(http.MethodGet, server.URL+"/api/summary", nil)
		req.Header.Set("Origin", origin)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if got := resp.Header.Get("Access-Control-Allow-Origin") == origin; got != allowed {
			t.Errorf("origin %s: allowed=%v", origin, got)
		}
	}
}

func TestStreamSendsTheSummaryThenBroadcasts(t *testing.T) {
	server, hub := testServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("content type: %s", resp.Header.Get("Content-Type"))
	}
	lines := bufio.NewScanner(resp.Body)
	nextEvent := func() (name, data string) {
		t.Helper()
		for lines.Scan() {
			line := lines.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				data = strings.TrimPrefix(line, "data: ")
			case line == "" && name != "":
				return name, data
			}
		}
		t.Fatalf("stream ended: %v", lines.Err())
		return "", ""
	}

	name, data := nextEvent()
	var summary Summary
	if name != "summary" || json.Unmarshal([]byte(data), &summary) != nil || summary.VehiclesStopped != 1 || summary.ConsoleClients != 1 {
		t.Fatalf("first event: %s %s", name, data)
	}

	hub.Broadcast("alert", json.RawMessage(`{"route":"SL1","level":"major"}`))
	if name, data := nextEvent(); name != "alert" || data != `{"route":"SL1","level":"major"}` {
		t.Fatalf("broadcast: %s %s", name, data)
	}
}

func TestSlowClientIsDisconnectedInsteadOfBlockingOthers(t *testing.T) {
	hub := NewHub()
	slow, fast := hub.subscribe(), hub.subscribe()
	for i := 0; i <= clientBuffer; i++ {
		hub.Broadcast("summary", i)
		<-fast
	}
	drained := 0
	for range slow {
		drained++
	}
	if drained != clientBuffer || hub.clientCount() != 1 {
		t.Fatalf("slow client should get its buffer then be closed: drained=%d clients=%d", drained, hub.clientCount())
	}
	hub.unsubscribe(slow)
}
