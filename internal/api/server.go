// Package api serves the console: current state over JSON and new rider
// alerts as server-sent events.
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/headway/internal/alerts"
)

type Config struct {
	// LateAfter is how late a trip must be right now to show as late, the
	// same bar the alerter uses.
	LateAfter time.Duration
	// AllowOrigin is the console's origin, allowed to call the API from the
	// browser.
	AllowOrigin string
}

type Server struct {
	cfg Config
	db  *pgxpool.Pool
	hub *Hub
	log *slog.Logger
}

func NewServer(cfg Config, db *pgxpool.Pool, hub *Hub, log *slog.Logger) *Server {
	return &Server{cfg: cfg, db: db, hub: hub, log: log}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /api/summary", s.handleSummary)
	mux.HandleFunc("GET /api/alerts/active", s.activeAlerts)
	mux.HandleFunc("GET /api/alerts/recent", s.recentAlerts)
	mux.HandleFunc("GET /api/incidents/open", s.openIncidents)
	mux.HandleFunc("GET /api/vehicles", s.vehicles)
	mux.HandleFunc("GET /api/stream", s.stream)
	return s.allowConsole(mux)
}

func (s *Server) allowConsole(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AllowOrigin != "" && r.Header.Get("Origin") == s.cfg.AllowOrigin {
			w.Header().Set("Access-Control-Allow-Origin", s.cfg.AllowOrigin)
			w.Header().Set("Vary", "Origin")
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) respond(w http.ResponseWriter, r *http.Request, body any, err error) {
	if err != nil {
		if r.Context().Err() == nil {
			s.log.Error("request failed", "path", r.URL.Path, "err", err)
		}
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(body)
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.db.Ping(ctx); err != nil {
		http.Error(w, "postgres unreachable", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (s *Server) lateSeconds() int { return int(s.cfg.LateAfter / time.Second) }

type Summary struct {
	VehiclesInService int        `json:"vehicles_in_service"`
	TripsLate         int        `json:"trips_late"`
	VehiclesStopped   int        `json:"vehicles_stopped"`
	RoutesAlerting    int        `json:"routes_alerting"`
	FeedAt            *time.Time `json:"feed_at"`
	ConsoleClients    int        `json:"console_clients"`
}

// Summary counts what the console header shows. "In service" is relative to
// the newest vehicle report, not the wall clock, so a paused feed shows its
// last state with its age instead of zero vehicles.
func (s *Server) Summary(ctx context.Context) (Summary, error) {
	var summary Summary
	err := s.db.QueryRow(ctx, `
		WITH latest AS (SELECT max(reported_at) AS feed_at FROM vehicle_tracks)
		SELECT
			(SELECT count(*) FROM vehicle_tracks, latest
				WHERE trip_id IS NOT NULL AND reported_at > latest.feed_at - interval '2 minutes'),
			(SELECT count(*) FROM incidents
				WHERE kind = 'late' AND resolved_at IS NULL AND (detail->>'delay_seconds')::int >= $1
					AND coalesce((detail->>'vehicle_on_trip')::bool, true)),
			(SELECT count(*) FROM incidents WHERE kind = 'stalled' AND resolved_at IS NULL),
			(SELECT count(*) FROM (
				SELECT DISTINCT ON (route_id) level FROM rider_alerts ORDER BY route_id, version DESC
			) latest_alerts WHERE level <> 'clear'),
			(SELECT feed_at FROM latest)`, s.lateSeconds(),
	).Scan(&summary.VehiclesInService, &summary.TripsLate, &summary.VehiclesStopped, &summary.RoutesAlerting, &summary.FeedAt)
	summary.ConsoleClients = s.hub.clientCount()
	return summary, err
}

func (s *Server) handleSummary(w http.ResponseWriter, r *http.Request) {
	summary, err := s.Summary(r.Context())
	s.respond(w, r, summary, err)
}

type Alert struct {
	AlertID   int64     `json:"alert_id"`
	RouteID   string    `json:"route_id"`
	Route     string    `json:"route"`
	Version   int       `json:"version"`
	Level     string    `json:"level"`
	Headline  string    `json:"headline"`
	Body      string    `json:"body"`
	Source    string    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

func scanAlerts(rows pgx.Rows) ([]Alert, error) {
	found := []Alert{}
	var alert Alert
	_, err := pgx.ForEachRow(rows, []any{&alert.AlertID, &alert.RouteID, &alert.Route, &alert.Version, &alert.Level,
		&alert.Headline, &alert.Body, &alert.Source, &alert.CreatedAt}, func() error {
		found = append(found, alert)
		return nil
	})
	return found, err
}

const alertColumns = `alert_id, route_id, facts->>'route', version, level::text, headline, body, source::text, created_at`

// activeAlerts is the latest version of every route alert that is not clear,
// major first.
func (s *Server) activeAlerts(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.Query(r.Context(), `
		SELECT * FROM (
			SELECT DISTINCT ON (route_id) `+alertColumns+`
			FROM rider_alerts ORDER BY route_id, version DESC
		) latest WHERE level <> 'clear'
		ORDER BY level = 'major' DESC, created_at DESC`)
	if err != nil {
		s.respond(w, r, nil, err)
		return
	}
	found, err := scanAlerts(rows)
	s.respond(w, r, found, err)
}

// recentAlerts is every version, clears included, newest first.
func (s *Server) recentAlerts(w http.ResponseWriter, r *http.Request) {
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || limit < 1 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.Query(r.Context(), `SELECT `+alertColumns+` FROM rider_alerts ORDER BY alert_id DESC LIMIT $1`, limit)
	if err != nil {
		s.respond(w, r, nil, err)
		return
	}
	found, err := scanAlerts(rows)
	s.respond(w, r, found, err)
}

type Incident struct {
	IncidentID    string    `json:"incident_id"`
	Kind          string    `json:"kind"`
	RouteID       string    `json:"route_id"`
	Route         string    `json:"route"`
	VehicleID     *string   `json:"vehicle_id"`
	TripID        *string   `json:"trip_id"`
	Stop          *string   `json:"stop"`
	StartedAt     time.Time `json:"started_at"`
	LastSeenAt    time.Time `json:"last_seen_at"`
	DelaySeconds  *int      `json:"delay_seconds"`
	VehicleOnTrip bool      `json:"vehicle_on_trip"`
	Lat           *float64  `json:"lat"`
	Lon           *float64  `json:"lon"`
}

// openIncidents lists stopped vehicles first, then trips late enough to show,
// worst first.
func (s *Server) openIncidents(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.Query(r.Context(), `
		SELECT i.incident_id, i.kind::text, coalesce(i.route_id, ''),
			coalesce(r.short_name, ''), coalesce(r.long_name, ''), coalesce(r.route_type, -1),
			i.vehicle_id, i.trip_id, coalesce(s.name, i.stop_id), i.started_at, i.last_seen_at,
			(i.detail->>'delay_seconds')::int, coalesce((i.detail->>'vehicle_on_trip')::bool, true), i.lat, i.lon
		FROM incidents i
		LEFT JOIN gtfs_stops s USING (stop_id)
		LEFT JOIN gtfs_routes r USING (route_id)
		WHERE i.resolved_at IS NULL
			AND (i.kind = 'stalled' OR (i.kind = 'late' AND (i.detail->>'delay_seconds')::int >= $1))
		ORDER BY i.kind = 'stalled' DESC, (i.detail->>'delay_seconds')::int DESC NULLS LAST
		LIMIT 500`, s.lateSeconds())
	if err != nil {
		s.respond(w, r, nil, err)
		return
	}
	found := []Incident{}
	var incident Incident
	var shortName, longName string
	var routeType int
	_, err = pgx.ForEachRow(rows, []any{&incident.IncidentID, &incident.Kind, &incident.RouteID, &shortName, &longName, &routeType,
		&incident.VehicleID, &incident.TripID, &incident.Stop, &incident.StartedAt, &incident.LastSeenAt,
		&incident.DelaySeconds, &incident.VehicleOnTrip, &incident.Lat, &incident.Lon}, func() error {
		incident.Route = alerts.RouteName(incident.RouteID, shortName, longName, routeType)
		found = append(found, incident)
		return nil
	})
	s.respond(w, r, found, err)
}

type Vehicle struct {
	VehicleID    string    `json:"vehicle_id"`
	RouteID      string    `json:"route_id"`
	Route        string    `json:"route"`
	RouteKind    int       `json:"route_type"`
	TripID       string    `json:"trip_id"`
	Lat          float64   `json:"lat"`
	Lon          float64   `json:"lon"`
	ReportedAt   time.Time `json:"reported_at"`
	Status       string    `json:"status"`
	DelaySeconds *int      `json:"delay_seconds"`
}

// vehicles is every vehicle on a trip that reported within 2 minutes of the
// newest report, with its status: stopped (an open stall), late (an open late
// incident at least LateAfter late), or ok.
func (s *Server) vehicles(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.Query(r.Context(), `
		WITH latest AS (SELECT max(reported_at) AS feed_at FROM vehicle_tracks),
		stopped AS (SELECT vehicle_id FROM incidents WHERE kind = 'stalled' AND resolved_at IS NULL),
		late AS (
			SELECT trip_id FROM incidents
			WHERE kind = 'late' AND resolved_at IS NULL AND (detail->>'delay_seconds')::int >= $1
		)
		SELECT v.vehicle_id, coalesce(v.route_id, ''), coalesce(r.short_name, ''), coalesce(r.long_name, ''),
			coalesce(r.route_type, -1), v.trip_id, v.last_lat, v.last_lon, v.reported_at,
			CASE
				WHEN v.vehicle_id IN (SELECT vehicle_id FROM stopped) THEN 'stopped'
				WHEN v.trip_id IN (SELECT trip_id FROM late) THEN 'late'
				ELSE 'ok'
			END,
			(SELECT d.delay_seconds FROM trip_delays d
				WHERE d.trip_id = v.trip_id AND d.observed_at > latest.feed_at - interval '2 minutes'
				ORDER BY d.observed_at DESC LIMIT 1)
		FROM vehicle_tracks v
		CROSS JOIN latest
		LEFT JOIN gtfs_routes r ON r.route_id = v.route_id
		WHERE v.trip_id IS NOT NULL AND v.reported_at > latest.feed_at - interval '2 minutes'`, s.lateSeconds())
	if err != nil {
		s.respond(w, r, nil, err)
		return
	}
	found := []Vehicle{}
	var vehicle Vehicle
	var shortName, longName string
	_, err = pgx.ForEachRow(rows, []any{&vehicle.VehicleID, &vehicle.RouteID, &shortName, &longName, &vehicle.RouteKind,
		&vehicle.TripID, &vehicle.Lat, &vehicle.Lon, &vehicle.ReportedAt, &vehicle.Status, &vehicle.DelaySeconds}, func() error {
		vehicle.Route = alerts.RouteName(vehicle.RouteID, shortName, longName, vehicle.RouteKind)
		found = append(found, vehicle)
		return nil
	})
	s.respond(w, r, found, err)
}

const heartbeatEvery = 15 * time.Second

// stream keeps a server-sent event connection open: the current summary on
// connect, then every event the hub broadcasts, with a comment line every 15
// seconds so proxies do not close an idle connection.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")

	events := s.hub.subscribe()
	defer s.hub.unsubscribe(events)

	if summary, err := s.Summary(r.Context()); err == nil {
		data, _ := json.Marshal(summary)
		w.Write([]byte("event: summary\ndata: " + string(data) + "\n\n"))
	}
	flusher.Flush()

	heartbeat := time.NewTicker(heartbeatEvery)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case frame, open := <-events:
			if !open {
				return
			}
			if _, err := w.Write(frame); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// BroadcastSummaries pushes the summary to every browser on each tick until
// ctx ends, so the header stays current without polling.
func (s *Server) BroadcastSummaries(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if s.hub.clientCount() == 0 {
			continue
		}
		summary, err := s.Summary(ctx)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Warn("summary for stream", "err", err)
			}
			continue
		}
		s.hub.Broadcast("summary", summary)
	}
}
