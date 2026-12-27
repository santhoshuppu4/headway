-- Where stall incidents happen relative to their scheduled trip, to separate
-- likely layovers (near a trip end) from likely real stalls (mid-route).
-- Usage: make stall-report [SINCE='2026-12-27 22:30+00']
\set since `echo "${SINCE:-1970-01-01}"`
\pset pager off

CREATE TEMP VIEW placed AS
  SELECT i.incident_id, i.route_id, i.vehicle_id, i.stop_id, s.name AS stop_name,
    i.started_at, i.resolution,
    extract(epoch FROM coalesce(i.resolved_at, i.last_seen_at) - i.started_at)::int AS seconds,
    (SELECT count(*) FROM gtfs_stop_times st
      WHERE st.trip_id = i.trip_id AND st.stop_sequence < (i.detail->>'stop_sequence')::int) AS stops_before,
    (SELECT count(*) FROM gtfs_stop_times st
      WHERE st.trip_id = i.trip_id AND st.stop_sequence > (i.detail->>'stop_sequence')::int) AS stops_after,
    EXISTS (SELECT 1 FROM gtfs_trips t WHERE t.trip_id = i.trip_id) AS in_schedule
  FROM incidents i
  LEFT JOIN gtfs_stops s ON s.stop_id = i.stop_id
  WHERE i.kind = 'stalled' AND i.started_at >= :'since'::timestamptz;

SELECT count(*) AS total,
  count(*) FILTER (WHERE NOT in_schedule) AS trip_not_in_schedule,
  count(*) FILTER (WHERE in_schedule AND (stops_before < 2 OR stops_after < 2)) AS near_trip_end,
  count(*) FILTER (WHERE in_schedule AND stops_before >= 2 AND stops_after >= 2) AS mid_route
FROM placed;

\echo 'Mid-route and unscheduled stalls, to check by hand:'
SELECT route_id, vehicle_id, stop_name, stops_before, stops_after, in_schedule,
  started_at, seconds, resolution
FROM placed
WHERE NOT in_schedule OR (stops_before >= 2 AND stops_after >= 2)
ORDER BY started_at;
