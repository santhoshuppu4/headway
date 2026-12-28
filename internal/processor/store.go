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
	Applied    int
	Outdated   int
	Opened     int
	Resolved   int
	Layover    int
	OnSchedule int

	TripsApplied     int
	TripsOutdated    int
	TripsUnscheduled int
	LateOpened       int
	LateCleared      int
}

type store struct {
	db    *pgxpool.Pool
	rules rules
	late  lateRules
	// A would-be stall on a trip running less late than this is a vehicle
	// holding to schedule, not a stall.
	onScheduleBelow time.Duration
	agency          *time.Location
	terminals       terminalStops
}

// observedPrediction is a trip prediction plus when the agency published it.
type observedPrediction struct {
	tripPrediction
	ObservedAt time.Time
}

// maxPlausibleDelay rejects predictions that cannot be right, such as a trip
// matched to the wrong service date.
const maxPlausibleDelay = 3 * time.Hour

// delayFreshFor is how old a published trip delay may be and still describe
// the trip now. The trip feed refreshes every few seconds, so anything older
// means the trip dropped out of the feed.
const delayFreshFor = 2 * time.Minute

// applyBatch applies one poll's records in a single transaction. Records for
// a vehicle or trip arrive in order because topics are keyed by those ids, so
// applying them sequentially is enough. Predictions go first so a stall in
// the same batch is judged against the freshest delay.
func (s *store) applyBatch(ctx context.Context, reports []report, predictions ...observedPrediction) (batchStats, error) {
	var stats batchStats
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return stats, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	for _, prediction := range predictions {
		if err := s.applyPrediction(ctx, tx, prediction, &stats); err != nil {
			return batchStats{}, fmt.Errorf("trip %s: %w", prediction.TripID, err)
		}
	}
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
	if !position.Known {
		if s.terminals == nil {
			s.terminals = terminalStops{}
		}
		position.AtTerminal, err = s.terminals.contains(ctx, tx, rep.RouteID, rep.StopID)
		if err != nil {
			return err
		}
	}
	if s.rules.inLayoverZone(rep, position) {
		stats.Layover++
		// A stall opened before the layover rule existed, or under an older
		// schedule, would otherwise stay open for as long as the vehicle sits
		// at the terminal.
		closed, err := tx.Exec(ctx, `
			UPDATE incidents SET resolved_at = $2, resolution = 'cleared', updated_at = now()
			WHERE vehicle_id = $1 AND kind = 'stalled' AND resolved_at IS NULL`,
			rep.VehicleID, rep.ReportedAt)
		if err != nil {
			return fmt.Errorf("close stall in layover zone: %w", err)
		}
		stats.Resolved += int(closed.RowsAffected())
		return nil
	}

	// A vehicle sitting still while its trip stays on schedule is holding at a
	// timepoint (MBTA's Silver Line waits at Airport, for example), not stalled.
	var delaySeconds *int32
	if !rep.StartDate.IsZero() {
		var recent int32
		err := tx.QueryRow(ctx, `
			SELECT delay_seconds FROM trip_delays
			WHERE trip_id = $1 AND start_date = $2 AND observed_at >= $3`,
			rep.TripID, rep.StartDate, rep.ReportedAt.Add(-delayFreshFor),
		).Scan(&recent)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return fmt.Errorf("load trip delay: %w", err)
		default:
			delaySeconds = &recent
		}
	}
	if delaySeconds != nil && time.Duration(*delaySeconds)*time.Second < s.onScheduleBelow {
		stats.OnSchedule++
		return nil
	}

	var inserted bool
	err = tx.QueryRow(ctx, `
		INSERT INTO incidents
			(incident_id, kind, route_id, direction_id, vehicle_id, trip_id, stop_id, lat, lon, started_at, last_seen_at, detail)
		VALUES ($1, 'stalled', NULLIF($2, ''), $3, $4, NULLIF($5, ''), NULLIF($6, ''), $7, $8, $9, $10,
			jsonb_build_object('stop_sequence', $11::int, 'trip_in_schedule', $12::bool,
				'stops_before', $13::int, 'stops_after', $14::int, 'delay_seconds', $15::int))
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
		position.Known, position.StopsBefore, position.StopsAfter, delaySeconds,
	).Scan(&inserted)
	if err != nil {
		return fmt.Errorf("upsert stall: %w", err)
	}
	if inserted {
		stats.Opened++
	}
	return nil
}

// expireSilent closes incidents whose subject stopped reporting for
// silentAfter: stalls whose vehicle went quiet, and late trips that dropped out
// of the feed (usually because they finished). "Now" is the newest report in
// the feed, not the wall clock: replaying old data then expires exactly what it
// would have live, and a feed outage does not mass-close every incident. It is
// capped at the wall clock so one source with a clock set in the future cannot
// expire everything else.
func (s *store) expireSilent(ctx context.Context, silentAfter time.Duration) (stalls, lates int, err error) {
	expiredStalls, err := s.db.Exec(ctx, `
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
		return 0, 0, fmt.Errorf("expire silent stalls: %w", err)
	}
	expiredLates, err := s.db.Exec(ctx, `
		WITH trip_clock AS (SELECT LEAST(max(observed_at), now()) AS now FROM trip_delays)
		UPDATE incidents
		SET resolved_at = trip_delays.observed_at, resolution = 'silent', updated_at = now()
		FROM trip_delays, trip_clock
		WHERE incidents.kind = 'late'
			AND incidents.resolved_at IS NULL
			AND incidents.trip_id = trip_delays.trip_id
			AND (incidents.detail->>'start_date')::date = trip_delays.start_date
			AND trip_delays.observed_at < trip_clock.now - make_interval(secs => $1)`,
		silentAfter.Seconds())
	if err != nil {
		return 0, 0, fmt.Errorf("expire silent late trips: %w", err)
	}
	return int(expiredStalls.RowsAffected()), int(expiredLates.RowsAffected()), nil
}

func (s *store) applyPrediction(ctx context.Context, tx pgx.Tx, obs observedPrediction, stats *batchStats) error {
	var lastObserved time.Time
	err := tx.QueryRow(ctx, `
		SELECT observed_at FROM trip_delays WHERE trip_id = $1 AND start_date = $2 FOR UPDATE`,
		obs.TripID, obs.StartDate,
	).Scan(&lastObserved)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return fmt.Errorf("load trip delay: %w", err)
	case !obs.ObservedAt.After(lastObserved):
		stats.TripsOutdated++
		return nil
	}

	// Feeds identify the next stop by sequence, by stop id, or both.
	var scheduledSeconds int32
	err = tx.QueryRow(ctx, `
		SELECT coalesce(arrival_seconds, departure_seconds) FROM gtfs_stop_times
		WHERE trip_id = $1
			AND (stop_sequence = $2 OR ($2 = 0 AND stop_id = $3))
			AND coalesce(arrival_seconds, departure_seconds) IS NOT NULL
		LIMIT 1`,
		obs.TripID, int32(obs.StopSequence), obs.StopID,
	).Scan(&scheduledSeconds)
	if errors.Is(err, pgx.ErrNoRows) {
		stats.TripsUnscheduled++
		return nil
	}
	if err != nil {
		return fmt.Errorf("load scheduled time: %w", err)
	}
	delay := obs.PredictedAt.Sub(scheduledAt(obs.StartDate, scheduledSeconds, s.agency))
	if delay > maxPlausibleDelay || delay < -maxPlausibleDelay {
		stats.TripsUnscheduled++
		return nil
	}
	delaySeconds := int32(delay / time.Second)

	_, err = tx.Exec(ctx, `
		INSERT INTO trip_delays
			(trip_id, start_date, route_id, direction_id, stop_id, stop_sequence, delay_seconds, observed_at, updated_at)
		VALUES ($1, $2, NULLIF($3, ''), $4, NULLIF($5, ''), $6, $7, $8, now())
		ON CONFLICT (trip_id, start_date) DO UPDATE SET
			route_id = EXCLUDED.route_id, direction_id = EXCLUDED.direction_id,
			stop_id = EXCLUDED.stop_id, stop_sequence = EXCLUDED.stop_sequence,
			delay_seconds = EXCLUDED.delay_seconds, observed_at = EXCLUDED.observed_at, updated_at = now()`,
		obs.TripID, obs.StartDate, obs.RouteID, obs.DirectionID, obs.StopID, int32(obs.StopSequence),
		delaySeconds, obs.ObservedAt)
	if err != nil {
		return fmt.Errorf("save trip delay: %w", err)
	}
	stats.TripsApplied++

	incidentID := lateIncidentID(obs.TripID, obs.StartDate)
	action := s.late.decide(delay)
	// A trip with no vehicle reporting it has not started: it is predicted to
	// leave late because its vehicle is still finishing an earlier trip.
	var vehicleOnTrip bool
	if action != lateClear {
		err = tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM vehicle_tracks WHERE trip_id = $1 AND reported_at >= $2)`,
			obs.TripID, obs.ObservedAt.Add(-delayFreshFor),
		).Scan(&vehicleOnTrip)
		if err != nil {
			return fmt.Errorf("check vehicle on trip: %w", err)
		}
	}
	switch action {
	case lateOpen:
		var inserted bool
		err = tx.QueryRow(ctx, `
			INSERT INTO incidents
				(incident_id, kind, route_id, direction_id, trip_id, stop_id, started_at, last_seen_at, detail)
			VALUES ($1, 'late', NULLIF($2, ''), $3, $4, NULLIF($5, ''), $6, $6,
				jsonb_build_object('start_date', $7::date, 'delay_seconds', $8::int, 'max_delay_seconds', $8::int,
					'vehicle_on_trip', $9::bool))
			ON CONFLICT (incident_id) DO UPDATE SET
				last_seen_at = GREATEST(incidents.last_seen_at, EXCLUDED.last_seen_at),
				stop_id = EXCLUDED.stop_id,
				detail = incidents.detail || jsonb_build_object(
					'delay_seconds', $8::int,
					'max_delay_seconds', GREATEST((incidents.detail->>'max_delay_seconds')::int, $8::int),
					'vehicle_on_trip', $9::bool),
				-- A trip that recovered or vanished and is late again reopens the
				-- same incident instead of starting a new one.
				resolved_at = NULL, resolution = NULL, updated_at = now()
			RETURNING (xmax = 0)`,
			incidentID, obs.RouteID, obs.DirectionID, obs.TripID, obs.StopID, obs.ObservedAt,
			obs.StartDate, delaySeconds, vehicleOnTrip,
		).Scan(&inserted)
		if err != nil {
			return fmt.Errorf("upsert late trip: %w", err)
		}
		if inserted {
			stats.LateOpened++
		}
	case lateHold:
		_, err = tx.Exec(ctx, `
			UPDATE incidents SET last_seen_at = GREATEST(last_seen_at, $2), stop_id = NULLIF($3, ''),
				detail = detail || jsonb_build_object('delay_seconds', $4::int, 'vehicle_on_trip', $5::bool),
				updated_at = now()
			WHERE incident_id = $1 AND resolved_at IS NULL`,
			incidentID, obs.ObservedAt, obs.StopID, delaySeconds, vehicleOnTrip)
		if err != nil {
			return fmt.Errorf("update late trip: %w", err)
		}
	case lateClear:
		cleared, err := tx.Exec(ctx, `
			UPDATE incidents SET resolved_at = $2, resolution = 'cleared',
				detail = detail || jsonb_build_object('delay_seconds', $3::int), updated_at = now()
			WHERE incident_id = $1 AND resolved_at IS NULL`,
			incidentID, obs.ObservedAt, delaySeconds)
		if err != nil {
			return fmt.Errorf("clear late trip: %w", err)
		}
		stats.LateCleared += int(cleared.RowsAffected())
	}
	return nil
}
