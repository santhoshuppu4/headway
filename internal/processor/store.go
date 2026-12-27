package processor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type batchStats struct {
	Applied  int
	Outdated int
	Opened   int
	Resolved int
	Layover  int
}

type store struct {
	db    *pgxpool.Pool
	rules rules
}

// applyBatch applies one poll's reports in a single transaction. Records for
// a vehicle arrive in order because the topic is keyed by vehicle id, so
// applying them sequentially is enough; no cross-vehicle ordering is needed.
func (s *store) applyBatch(ctx context.Context, reports []report) (batchStats, error) {
	var stats batchStats
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return stats, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	for _, rep := range reports {
		if err := s.applyReport(ctx, tx, rep, &stats); err != nil {
			return batchStats{}, fmt.Errorf("vehicle %s at %s: %w", rep.VehicleID, rep.ReportedAt, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return batchStats{}, fmt.Errorf("commit: %w", err)
	}
	return stats, nil
}

func (s *store) applyReport(ctx context.Context, tx pgx.Tx, rep report, stats *batchStats) error {
	var prev track
	var tripID *string
	err := tx.QueryRow(ctx, `
		SELECT trip_id, anchor_lat, anchor_lon, moved_at, reported_at
		FROM vehicle_tracks WHERE vehicle_id = $1
		FOR UPDATE`, rep.VehicleID,
	).Scan(&tripID, &prev.AnchorLat, &prev.AnchorLon, &prev.MovedAt, &prev.ReportedAt)

	var outcome verdict
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		outcome = s.rules.apply(nil, rep)
	case err != nil:
		return fmt.Errorf("load track: %w", err)
	default:
		if tripID != nil {
			prev.TripID = *tripID
		}
		outcome = s.rules.apply(&prev, rep)
	}

	if outcome.Outdated {
		stats.Outdated++
		return nil
	}
	stats.Applied++

	next := outcome.Next
	_, err = tx.Exec(ctx, `
		INSERT INTO vehicle_tracks
			(vehicle_id, trip_id, route_id, anchor_lat, anchor_lon, moved_at, last_lat, last_lon, reported_at, updated_at)
		VALUES ($1, NULLIF($2, ''), NULLIF($3, ''), $4, $5, $6, $7, $8, $9, now())
		ON CONFLICT (vehicle_id) DO UPDATE SET
			trip_id = EXCLUDED.trip_id, route_id = EXCLUDED.route_id,
			anchor_lat = EXCLUDED.anchor_lat, anchor_lon = EXCLUDED.anchor_lon, moved_at = EXCLUDED.moved_at,
			last_lat = EXCLUDED.last_lat, last_lon = EXCLUDED.last_lon,
			reported_at = EXCLUDED.reported_at, updated_at = now()`,
		rep.VehicleID, rep.TripID, rep.RouteID, next.AnchorLat, next.AnchorLon, next.MovedAt,
		rep.Lat, rep.Lon, rep.ReportedAt)
	if err != nil {
		return fmt.Errorf("save track: %w", err)
	}

	if outcome.Moved {
		resolved, err := tx.Exec(ctx, `
			UPDATE incidents SET resolved_at = $2, resolution = 'moved', updated_at = now()
			WHERE vehicle_id = $1 AND kind = 'stalled' AND resolved_at IS NULL`,
			rep.VehicleID, rep.ReportedAt)
		if err != nil {
			return fmt.Errorf("resolve stall: %w", err)
		}
		stats.Resolved += int(resolved.RowsAffected())
	}

	if !outcome.Stalled {
		return nil
	}
	// The schedule is only consulted for would-be stalls, a handful per batch,
	// rather than for every report.
	var position tripPosition
	var stopTimes int
	err = tx.QueryRow(ctx, `
		SELECT count(*),
			count(*) FILTER (WHERE stop_sequence < $2),
			count(*) FILTER (WHERE stop_sequence > $2)
		FROM gtfs_stop_times WHERE trip_id = $1`,
		rep.TripID, int32(rep.StopSequence),
	).Scan(&stopTimes, &position.StopsBefore, &position.StopsAfter)
	if err != nil {
		return fmt.Errorf("locate stop in trip: %w", err)
	}
	position.Known = stopTimes > 0
	if s.rules.inLayoverZone(rep, position) {
		stats.Layover++
		return nil
	}

	var inserted bool
	err = tx.QueryRow(ctx, `
		INSERT INTO incidents
			(incident_id, kind, route_id, direction_id, vehicle_id, trip_id, stop_id, lat, lon, started_at, last_seen_at, detail)
		VALUES ($1, 'stalled', NULLIF($2, ''), $3, $4, NULLIF($5, ''), NULLIF($6, ''), $7, $8, $9, $10,
			jsonb_build_object('stop_sequence', $11::int, 'trip_in_schedule', $12::bool,
				'stops_before', $13::int, 'stops_after', $14::int))
		ON CONFLICT (incident_id) DO UPDATE SET
			last_seen_at = GREATEST(incidents.last_seen_at, EXCLUDED.last_seen_at),
			lat = EXCLUDED.lat, lon = EXCLUDED.lon, updated_at = now(),
			-- A vehicle that went silent and came back still stuck reopens the
			-- same stall instead of starting a new one.
			resolved_at = CASE WHEN incidents.resolution = 'silent' THEN NULL ELSE incidents.resolved_at END,
			resolution = CASE WHEN incidents.resolution = 'silent' THEN NULL ELSE incidents.resolution END
		RETURNING (xmax = 0)`,
		stallIncidentID(rep.VehicleID, next.MovedAt), rep.RouteID, rep.DirectionID, rep.VehicleID, rep.TripID,
		rep.StopID, rep.Lat, rep.Lon, next.MovedAt, rep.ReportedAt, int(rep.StopSequence),
		position.Known, position.StopsBefore, position.StopsAfter,
	).Scan(&inserted)
	if err != nil {
		return fmt.Errorf("upsert stall: %w", err)
	}
	if inserted {
		stats.Opened++
	}
	return nil
}

// expireSilent resolves stalls whose vehicle has not reported for silentAfter.
// "Now" is the newest report in vehicle_tracks, not the wall clock: replaying
// old data then expires exactly what it would have live, and a feed outage
// (no new reports at all) does not mass-resolve every open stall. It is capped
// at the wall clock so one vehicle with a clock set in the future cannot
// expire everything else.
func (s *store) expireSilent(ctx context.Context, silentAfter time.Duration) (int, error) {
	expired, err := s.db.Exec(ctx, `
		WITH feed_clock AS (SELECT LEAST(max(reported_at), now()) AS now FROM vehicle_tracks)
		UPDATE incidents
		SET resolved_at = vehicle_tracks.reported_at, resolution = 'silent', updated_at = now()
		FROM vehicle_tracks, feed_clock
		WHERE incidents.vehicle_id = vehicle_tracks.vehicle_id
			AND incidents.kind = 'stalled'
			AND incidents.resolved_at IS NULL
			AND vehicle_tracks.reported_at < feed_clock.now - make_interval(secs => $1)`,
		silentAfter.Seconds())
	if err != nil {
		return 0, fmt.Errorf("expire silent stalls: %w", err)
	}
	return int(expired.RowsAffected()), nil
}
