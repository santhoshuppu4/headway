package processor

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type routeStop struct{ routeID, stopID string }

// terminalStops answers whether a stop is at a station where the route's
// scheduled trips start or end. It is the layover test for vehicles on trips
// missing from the schedule, such as MBTA's ADDED-... Green Line trips.
// Stations are compared, not platforms: a terminal like Boston College has
// separate arrival and departure platforms under one parent station.
// Answers are cached for the life of the process; the schedule does not change
// under a running processor.
type terminalStops map[routeStop]bool

func (t terminalStops) contains(ctx context.Context, db queryRower, routeID, stopID string) (bool, error) {
	if routeID == "" || stopID == "" {
		return false, nil
	}
	key := routeStop{routeID, stopID}
	if known, cached := t[key]; cached {
		return known, nil
	}
	var terminal bool
	err := db.QueryRow(ctx, `
		WITH here AS (SELECT coalesce(parent_station, stop_id) AS station FROM gtfs_stops WHERE stop_id = $2)
		SELECT EXISTS (
			SELECT 1
			FROM gtfs_trips t
			CROSS JOIN LATERAL (
				(SELECT stop_id FROM gtfs_stop_times WHERE trip_id = t.trip_id ORDER BY stop_sequence LIMIT 1)
				UNION ALL
				(SELECT stop_id FROM gtfs_stop_times WHERE trip_id = t.trip_id ORDER BY stop_sequence DESC LIMIT 1)
			) trip_end
			JOIN gtfs_stops s ON s.stop_id = trip_end.stop_id
			WHERE t.route_id = $1 AND coalesce(s.parent_station, s.stop_id) = (SELECT station FROM here)
		)`, routeID, stopID).Scan(&terminal)
	if err != nil {
		return false, fmt.Errorf("check terminal stop: %w", err)
	}
	t[key] = terminal
	return terminal, nil
}
