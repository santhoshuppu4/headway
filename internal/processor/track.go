// Package processor consumes vehicle reports from Kafka, keeps per-vehicle
// tracks in Postgres, and opens and resolves incidents.
package processor

import (
	"errors"
	"fmt"
	"math"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

var errNotAReport = errors.New("entity has no usable vehicle report")

type report struct {
	VehicleID    string
	TripID       string
	StartDate    time.Time // zero when the feed omits it
	RouteID      string
	DirectionID  *int32
	StopID       string
	StopSequence uint32
	Lat, Lon     float64
	ReportedAt   time.Time
}

// decodeReport parses a vehicle.positions record. Malformed protobuf is an
// error worth dead-lettering; a well-formed entity without an id, position or
// timestamp is errNotAReport and is simply skipped.
func decodeReport(value []byte) (report, error) {
	var entity gtfs.FeedEntity
	if err := proto.Unmarshal(value, &entity); err != nil {
		return report{}, fmt.Errorf("decode vehicle entity: %w", err)
	}
	return reportFromEntity(&entity)
}

func reportFromEntity(entity *gtfs.FeedEntity) (report, error) {
	vehicle := entity.GetVehicle()
	vehicleID := vehicle.GetVehicle().GetId()
	if vehicleID == "" {
		vehicleID = entity.GetId()
	}
	if vehicle == nil || vehicleID == "" || vehicle.GetPosition() == nil || vehicle.GetTimestamp() == 0 {
		return report{}, errNotAReport
	}

	trip := vehicle.GetTrip()
	parsed := report{
		VehicleID:    vehicleID,
		TripID:       trip.GetTripId(),
		RouteID:      trip.GetRouteId(),
		StopID:       vehicle.GetStopId(),
		StopSequence: vehicle.GetCurrentStopSequence(),
		Lat:          float64(vehicle.GetPosition().GetLatitude()),
		Lon:          float64(vehicle.GetPosition().GetLongitude()),
		ReportedAt:   time.Unix(int64(vehicle.GetTimestamp()), 0).UTC(),
	}
	if trip != nil && trip.DirectionId != nil {
		direction := int32(trip.GetDirectionId())
		parsed.DirectionID = &direction
	}
	if startDate, err := time.Parse("20060102", trip.GetStartDate()); err == nil {
		parsed.StartDate = startDate
	}
	return parsed, nil
}

type track struct {
	TripID     string
	AnchorLat  float64
	AnchorLon  float64
	MovedAt    time.Time
	ReportedAt time.Time
}

type rules struct {
	MoveRadiusMeters float64
	StallAfter       time.Duration
	// LayoverStops is how many stops at each end of a trip count as the place
	// where vehicles wait between trips. Measured on live MBTA data, 34 of 38
	// stall alerts before this rule were within 2 stops of a trip end.
	LayoverStops int
}

// tripPosition is where a vehicle's current stop sits within its scheduled
// trip. Known is false when the trip is not in the loaded schedule; then
// AtTerminal says whether the stop is where the route's scheduled trips start
// or end.
type tripPosition struct {
	Known       bool
	StopsBefore int
	StopsAfter  int
	AtTerminal  bool
}

type verdict struct {
	Outdated bool // not newer than the report already applied; a replay or reorder
	Moved    bool // left the anchor, so any open stall for this vehicle is over
	Stalled  bool
	Next     track
}

// apply advances a vehicle's track by one report. prev is nil for a vehicle we
// have not seen. Movement is measured from the anchor (where the vehicle was
// when it last moved), not from the previous report, so a bus creeping a few
// meters per report still counts as stalled.
func (r rules) apply(prev *track, rep report) verdict {
	if prev != nil && !rep.ReportedAt.After(prev.ReportedAt) {
		return verdict{Outdated: true, Next: *prev}
	}

	moved := prev == nil ||
		prev.TripID != rep.TripID ||
		distanceMeters(prev.AnchorLat, prev.AnchorLon, rep.Lat, rep.Lon) > r.MoveRadiusMeters

	next := track{TripID: rep.TripID, ReportedAt: rep.ReportedAt}
	if moved {
		next.AnchorLat, next.AnchorLon, next.MovedAt = rep.Lat, rep.Lon, rep.ReportedAt
	} else {
		next.AnchorLat, next.AnchorLon, next.MovedAt = prev.AnchorLat, prev.AnchorLon, prev.MovedAt
	}

	stalled := rep.TripID != "" && rep.ReportedAt.Sub(next.MovedAt) >= r.StallAfter

	return verdict{Moved: moved && prev != nil, Stalled: stalled, Next: next}
}

// inLayoverZone reports whether a would-be stall is really a vehicle waiting
// near either end of its trip. Stop sequence numbers cannot answer that on
// their own: MBTA numbers stops 10, 20, 30..., so a Green Line trip can start
// at sequence 310. Without the trip's schedule, the vehicle counts as laying
// over at a terminal of its route, or at sequence 0 or 1.
func (r rules) inLayoverZone(rep report, pos tripPosition) bool {
	if !pos.Known {
		return pos.AtTerminal || rep.StopSequence <= 1
	}
	return pos.StopsBefore < r.LayoverStops || pos.StopsAfter < r.LayoverStops
}

// stallIncidentID names one stall episode. It depends only on the vehicle and
// the moment it stopped moving, both derived from the data, so replaying the
// same records always produces the same id.
func stallIncidentID(vehicleID string, movedAt time.Time) string {
	return fmt.Sprintf("stalled:%s:%d", vehicleID, movedAt.Unix())
}

const earthRadiusMeters = 6371008.8

// distanceMeters is the haversine great-circle distance.
func distanceMeters(lat1, lon1, lat2, lon2 float64) float64 {
	toRad := math.Pi / 180
	dLat := (lat2 - lat1) * toRad
	dLon := (lon2 - lon1) * toRad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*toRad)*math.Cos(lat2*toRad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}
