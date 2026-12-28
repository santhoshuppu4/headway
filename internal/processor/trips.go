package processor

import (
	"fmt"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

// tripPrediction is a trip's predicted time at its next stop, taken from one
// trip.updates record.
type tripPrediction struct {
	TripID       string
	StartDate    time.Time // service date, midnight UTC; only the date matters
	RouteID      string
	DirectionID  *int32
	StopID       string
	StopSequence uint32
	PredictedAt  time.Time
}

// decodeTripUpdate picks the first stop of a trip update that has a predicted
// time: in GTFS-RT that is the next stop. Canceled and added trips, and trips
// without a start date, return errNotAReport: the first two have no schedule
// to compare against, and the date is needed to place scheduled times.
func decodeTripUpdate(value []byte) (tripPrediction, error) {
	var entity gtfs.FeedEntity
	if err := proto.Unmarshal(value, &entity); err != nil {
		return tripPrediction{}, fmt.Errorf("decode trip entity: %w", err)
	}
	return predictionFromEntity(&entity)
}

func predictionFromEntity(entity *gtfs.FeedEntity) (tripPrediction, error) {
	update := entity.GetTripUpdate()
	trip := update.GetTrip()
	if update == nil || trip.GetTripId() == "" || trip.GetStartDate() == "" {
		return tripPrediction{}, errNotAReport
	}
	switch trip.GetScheduleRelationship() {
	case gtfs.TripDescriptor_CANCELED, gtfs.TripDescriptor_ADDED, gtfs.TripDescriptor_UNSCHEDULED:
		return tripPrediction{}, errNotAReport
	}
	startDate, err := time.Parse("20060102", trip.GetStartDate())
	if err != nil {
		return tripPrediction{}, errNotAReport
	}

	for _, stop := range update.GetStopTimeUpdate() {
		if stop.GetScheduleRelationship() != gtfs.TripUpdate_StopTimeUpdate_SCHEDULED {
			continue
		}
		event := stop.GetArrival()
		if event.GetTime() == 0 {
			event = stop.GetDeparture()
		}
		if event.GetTime() == 0 {
			continue
		}
		prediction := tripPrediction{
			TripID:       trip.GetTripId(),
			StartDate:    startDate,
			RouteID:      trip.GetRouteId(),
			StopID:       stop.GetStopId(),
			StopSequence: stop.GetStopSequence(),
			PredictedAt:  time.Unix(event.GetTime(), 0).UTC(),
		}
		if trip.DirectionId != nil {
			direction := int32(trip.GetDirectionId())
			prediction.DirectionID = &direction
		}
		return prediction, nil
	}
	return tripPrediction{}, errNotAReport
}

// scheduledAt turns a GTFS schedule time (seconds after the start of the
// service day) into an instant. GTFS defines the start of the service day as
// noon minus 12 hours, not midnight, so a trip on a daylight-saving changeover
// day still lands on the right wall-clock time.
func scheduledAt(serviceDate time.Time, seconds int32, agency *time.Location) time.Time {
	noon := time.Date(serviceDate.Year(), serviceDate.Month(), serviceDate.Day(), 12, 0, 0, 0, agency)
	return noon.Add(-12 * time.Hour).Add(time.Duration(seconds) * time.Second)
}

type lateRules struct {
	LateAfter  time.Duration // open a late incident at or above this delay
	ClearBelow time.Duration // close it once the delay drops below this
}

type lateAction int

const (
	lateOpen  lateAction = iota // at or past LateAfter: open or update the incident
	lateHold                    // between the thresholds: keep an open incident open
	lateClear                   // recovered: close an open incident
)

// decide applies hysteresis: an incident opens at LateAfter but only clears
// below ClearBelow, so a trip hovering around one threshold does not flap
// open and closed every poll.
func (r lateRules) decide(delay time.Duration) lateAction {
	switch {
	case delay >= r.LateAfter:
		return lateOpen
	case delay >= r.ClearBelow:
		return lateHold
	default:
		return lateClear
	}
}

func lateIncidentID(tripID string, startDate time.Time) string {
	return fmt.Sprintf("late:%s:%s", tripID, startDate.Format("20060102"))
}
