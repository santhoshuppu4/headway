package processor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

// EvalConfig sets the stall rules being judged and the ground-truth label.
type EvalConfig struct {
	MoveRadiusMeters float64
	StallAfter       time.Duration
	LayoverStops     int
	OnScheduleBelow  time.Duration
	SilentAfter      time.Duration
	LateAfter        time.Duration
	Agency           *time.Location

	// A stall is real when its trip lost at least LostAtLeast while the vehicle
	// sat still and was at least BehindAtLeast behind schedule when it moved on.
	LostAtLeast   time.Duration
	BehindAtLeast time.Duration

	// Snapshots outside [Since, Until) are skipped; zero means unbounded.
	Since, Until time.Time
}

type Label string

const (
	LabelReal    Label = "real"
	LabelFalse   Label = "false"
	LabelUnknown Label = "unknown" // the trip had no usable delay at the start or end of the stall
)

// StallCase is one stall episode found in the recordings: a vehicle on a trip
// that stayed within the move radius for at least StallAfter.
type StallCase struct {
	VehicleID string    `json:"vehicle_id"`
	TripID    string    `json:"trip_id"`
	RouteID   string    `json:"route_id"`
	StopID    string    `json:"stop_id"`
	MovedAt   time.Time `json:"stopped_moving_at"`
	EndedAt   time.Time `json:"ended_at"`

	// Which rule sets would have raised an alert: at least one stalled report
	// passed the layover rule, and at least one passed both rules.
	PassesLayover bool `json:"passes_layover"`
	PassesGate    bool `json:"passes_on_schedule_gate"`

	// Where the vehicle sat within its scheduled trip; nil when the trip is
	// missing from the schedule.
	StopsBefore *int `json:"stops_before"`
	StopsAfter  *int `json:"stops_after"`

	// TripWentLate is true when the trip reached LateAfter between the stall
	// starting and lateCoverWindow after it ended, so a late-trip alert covered
	// it even if the stall rules did not.
	TripWentLate bool `json:"trip_went_late"`

	DelayAtStartSeconds *int32 `json:"delay_at_start_seconds"`
	DelayAtEndSeconds   *int32 `json:"delay_at_end_seconds"`
	Label               Label  `json:"label"`

	startDate time.Time
}

// Tally counts the alerts one rule set would have raised, by label.
type Tally struct {
	Alerts  int `json:"alerts"`
	Real    int `json:"real"`
	False   int `json:"false"`
	Unknown int `json:"unknown"`
}

// Precision is the share of labelled alerts that were real.
func (t Tally) Precision() float64 {
	if t.Real+t.False == 0 {
		return 0
	}
	return float64(t.Real) / float64(t.Real+t.False)
}

type Evaluation struct {
	VehicleSnapshots int       `json:"vehicle_snapshots"`
	TripSnapshots    int       `json:"trip_snapshots"`
	From             time.Time `json:"from"`
	To               time.Time `json:"to"`

	NoRules     Tally `json:"no_rules"`
	LayoverOnly Tally `json:"layover_rule"`
	BothRules   Tally `json:"layover_and_on_schedule_rules"`

	// Trips that crossed LateAfter, split by whether a vehicle was reporting
	// that trip when it crossed. The rest were late before they started,
	// because the vehicle assigned to them was still finishing an earlier trip.
	// Real stalls under both rules: alerted as a stall, or not alerted as a
	// stall but covered by the trip's late alert, or missed entirely. Missed
	// ones are split by where they happened, to see whether the layover rule
	// is hiding vehicles that sat at a terminal past departure time.
	RealAlertedAsStall     int `json:"real_alerted_as_stall"`
	RealCoveredByLate      int `json:"real_covered_by_late_alert"`
	RealMissed             int `json:"real_missed"`
	RealMissedAtFirstStops int `json:"real_missed_at_first_stops"`
	RealMissedAtLastStops  int `json:"real_missed_at_last_stops"`
	RealMissedElsewhere    int `json:"real_missed_elsewhere"`

	LateTrips           int `json:"late_trips"`
	LateWhileRunning    int `json:"late_while_running"`
	LateBeforeDeparture int `json:"late_before_departure"`

	Cases []StallCase `json:"cases"`
}

// Evaluate replays recorded feeds (the ingester's -record directory) through
// the same stall rules the processor runs live, and labels every stall
// episode by what happened to its trip's delay. Trip delays are computed
// against the schedule loaded in db, so it should be the schedule that was in
// service when the recordings were made.
func Evaluate(ctx context.Context, db *pgxpool.Pool, recordings string, cfg EvalConfig) (Evaluation, error) {
	schedule := &scheduleCache{db: db, trips: map[string]*tripStops{}}
	terminals := terminalStops{}
	var eval Evaluation

	tripFiles, err := snapshotFiles(filepath.Join(recordings, "trips"), cfg.Since, cfg.Until)
	if err != nil {
		return eval, err
	}
	vehicleFiles, err := snapshotFiles(filepath.Join(recordings, "vehicles"), cfg.Since, cfg.Until)
	if err != nil {
		return eval, err
	}
	if len(vehicleFiles) == 0 {
		return eval, fmt.Errorf("no vehicle snapshots in %s for that time range", filepath.Join(recordings, "vehicles"))
	}
	eval.TripSnapshots, eval.VehicleSnapshots = len(tripFiles), len(vehicleFiles)
	eval.From, eval.To = vehicleFiles[0].at, vehicleFiles[len(vehicleFiles)-1].at

	delays := map[tripKey]*delaySeries{}
	lateSince := map[tripKey]time.Time{}
	for _, file := range tripFiles {
		feed, err := readFeed(file)
		if err != nil {
			return eval, err
		}
		observedAt := feedTimeOr(feed, file.at)
		for _, entity := range feed.GetEntity() {
			prediction, err := predictionFromEntity(entity)
			if err != nil {
				continue
			}
			stops, err := schedule.lookup(ctx, prediction.TripID)
			if err != nil {
				return eval, err
			}
			seconds, ok := stops.scheduledSeconds(prediction.StopSequence, prediction.StopID)
			if !ok {
				continue
			}
			delay := prediction.PredictedAt.Sub(scheduledAt(prediction.StartDate, seconds, cfg.Agency))
			if delay > maxPlausibleDelay || delay < -maxPlausibleDelay {
				continue
			}
			key := tripKey{prediction.TripID, prediction.StartDate}
			series := delays[key]
			if series == nil {
				series = &delaySeries{}
				delays[key] = series
			}
			series.add(observedAt, delay)
			if _, seen := lateSince[key]; !seen && delay >= cfg.LateAfter {
				lateSince[key] = observedAt
			}
		}
	}

	stallRules := rules{MoveRadiusMeters: cfg.MoveRadiusMeters, StallAfter: cfg.StallAfter, LayoverStops: cfg.LayoverStops}
	vehicles := map[string]*replayVehicle{}
	onTrip := map[string]*span{} // when any vehicle reported each trip id

	for _, file := range vehicleFiles {
		feed, err := readFeed(file)
		if err != nil {
			return eval, err
		}
		for _, vehicle := range vehicles {
			if vehicle.episode != nil && file.at.Sub(vehicle.track.ReportedAt) >= cfg.SilentAfter {
				eval.Cases = append(eval.Cases, vehicle.closeEpisode(vehicle.track.ReportedAt))
			}
		}

		for _, entity := range feed.GetEntity() {
			rep, err := reportFromEntity(entity)
			if err != nil {
				continue
			}
			vehicle := vehicles[rep.VehicleID]
			if vehicle == nil {
				vehicle = &replayVehicle{}
				vehicles[rep.VehicleID] = vehicle
			}
			var prev *track
			if vehicle.seen {
				prev = &vehicle.track
			}
			outcome := stallRules.apply(prev, rep)
			if outcome.Outdated {
				continue
			}
			vehicle.track, vehicle.seen = outcome.Next, true
			if rep.TripID != "" {
				onTrip[rep.TripID] = onTrip[rep.TripID].extend(rep.ReportedAt)
			}

			if vehicle.episode != nil && (outcome.Moved || vehicle.episode.MovedAt != outcome.Next.MovedAt) {
				eval.Cases = append(eval.Cases, vehicle.closeEpisode(rep.ReportedAt))
			}
			if !outcome.Stalled {
				continue
			}
			if vehicle.episode == nil {
				vehicle.episode = &StallCase{
					VehicleID: rep.VehicleID, TripID: rep.TripID, RouteID: rep.RouteID, StopID: rep.StopID,
					MovedAt: outcome.Next.MovedAt, startDate: rep.StartDate,
				}
			}

			stops, err := schedule.lookup(ctx, rep.TripID)
			if err != nil {
				return eval, err
			}
			position := stops.position(rep.StopSequence)
			if !position.Known {
				position.AtTerminal, err = terminals.contains(ctx, db, rep.RouteID, rep.StopID)
				if err != nil {
					return eval, err
				}
			}
			if position.Known && vehicle.episode.StopsBefore == nil {
				vehicle.episode.StopsBefore, vehicle.episode.StopsAfter = &position.StopsBefore, &position.StopsAfter
			}
			if stallRules.inLayoverZone(rep, position) {
				continue
			}
			vehicle.episode.PassesLayover = true
			if delay, known := delays[tripKey{rep.TripID, rep.StartDate}].at(rep.ReportedAt); known && delay < cfg.OnScheduleBelow {
				continue
			}
			vehicle.episode.PassesGate = true
		}
	}
	for _, vehicle := range vehicles {
		if vehicle.episode != nil {
			eval.Cases = append(eval.Cases, vehicle.closeEpisode(vehicle.track.ReportedAt))
		}
	}

	for i := range eval.Cases {
		stall := &eval.Cases[i]
		series := delays[tripKey{stall.TripID, stall.startDate}]
		labelStall(stall, series, cfg)
		stall.TripWentLate = series.reaches(cfg.LateAfter, stall.MovedAt, stall.EndedAt.Add(lateCoverWindow))
		eval.NoRules.count(stall.Label)
		if stall.PassesLayover {
			eval.LayoverOnly.count(stall.Label)
		}
		if stall.PassesGate {
			eval.BothRules.count(stall.Label)
		}
		if stall.Label == LabelReal {
			eval.countRealStall(stall, cfg.LayoverStops)
		}
	}
	sort.Slice(eval.Cases, func(i, j int) bool { return eval.Cases[i].MovedAt.Before(eval.Cases[j].MovedAt) })

	for key, crossedAt := range lateSince {
		eval.LateTrips++
		if onTrip[key.tripID].covers(crossedAt, delayFreshFor) {
			eval.LateWhileRunning++
		} else {
			eval.LateBeforeDeparture++
		}
	}
	return eval, nil
}

// lateCoverWindow is how soon after a stall a late-trip alert still counts as
// having told riders about it.
const lateCoverWindow = 10 * time.Minute

func (e *Evaluation) countRealStall(stall *StallCase, layoverStops int) {
	switch {
	case stall.PassesGate:
		e.RealAlertedAsStall++
		return
	case stall.TripWentLate:
		e.RealCoveredByLate++
		return
	}
	e.RealMissed++
	switch {
	case stall.StopsBefore != nil && *stall.StopsBefore < layoverStops:
		e.RealMissedAtFirstStops++
	case stall.StopsAfter != nil && *stall.StopsAfter < layoverStops:
		e.RealMissedAtLastStops++
	default:
		e.RealMissedElsewhere++
	}
}

func labelStall(stall *StallCase, series *delaySeries, cfg EvalConfig) {
	stall.Label = LabelUnknown
	start, startKnown := series.at(stall.MovedAt)
	end, endKnown := series.at(stall.EndedAt)
	if startKnown {
		stall.DelayAtStartSeconds = durationSeconds(start)
	}
	if endKnown {
		stall.DelayAtEndSeconds = durationSeconds(end)
	}
	if !startKnown || !endKnown {
		return
	}
	stall.Label = LabelFalse
	if end-start >= cfg.LostAtLeast && end >= cfg.BehindAtLeast {
		stall.Label = LabelReal
	}
}

func durationSeconds(d time.Duration) *int32 {
	seconds := int32(d / time.Second)
	return &seconds
}

func (t *Tally) count(label Label) {
	t.Alerts++
	switch label {
	case LabelReal:
		t.Real++
	case LabelFalse:
		t.False++
	default:
		t.Unknown++
	}
}

type replayVehicle struct {
	track   track
	seen    bool
	episode *StallCase
}

func (v *replayVehicle) closeEpisode(endedAt time.Time) StallCase {
	closed := *v.episode
	closed.EndedAt = endedAt
	v.episode = nil
	return closed
}

type tripKey struct {
	tripID    string
	startDate time.Time
}

// delaySeries is a trip's published delay over time, stored as runs of equal
// values so an evening of 10-second snapshots stays small.
type delaySeries []delayRun

type delayRun struct {
	from, to time.Time
	delay    time.Duration
}

func (s *delaySeries) add(at time.Time, delay time.Duration) {
	if n := len(*s); n > 0 {
		last := &(*s)[n-1]
		if !at.After(last.to) {
			return
		}
		if last.delay == delay && at.Sub(last.to) <= delayFreshFor {
			last.to = at
			return
		}
	}
	*s = append(*s, delayRun{from: at, to: at, delay: delay})
}

// at returns the delay published most recently at or before t, if it is
// fresh enough to describe the trip at t. A nil series knows nothing.
func (s *delaySeries) at(t time.Time) (time.Duration, bool) {
	if s == nil {
		return 0, false
	}
	runs := *s
	i := sort.Search(len(runs), func(i int) bool { return runs[i].from.After(t) }) - 1
	if i < 0 || t.Sub(runs[i].to) > delayFreshFor {
		return 0, false
	}
	return runs[i].delay, true
}

// reaches reports whether the trip was published at least threshold late at
// any point in [from, to].
func (s *delaySeries) reaches(threshold time.Duration, from, to time.Time) bool {
	if s == nil {
		return false
	}
	for _, run := range *s {
		if run.delay >= threshold && !run.to.Before(from) && !run.from.After(to) {
			return true
		}
	}
	return false
}

type span struct{ first, last time.Time }

func (s *span) extend(at time.Time) *span {
	if s == nil {
		return &span{first: at, last: at}
	}
	if at.Before(s.first) {
		s.first = at
	}
	if at.After(s.last) {
		s.last = at
	}
	return s
}

func (s *span) covers(at time.Time, slack time.Duration) bool {
	return s != nil && !at.Before(s.first.Add(-slack)) && !at.After(s.last.Add(slack))
}

// tripStops is one trip's scheduled stops in stop-sequence order. A nil
// *tripStops is a trip missing from the loaded schedule.
type tripStops struct {
	sequences []int32
	stopIDs   []string
	seconds   []*int32
}

func (t *tripStops) scheduledSeconds(sequence uint32, stopID string) (int32, bool) {
	if t == nil {
		return 0, false
	}
	for i, seq := range t.sequences {
		matches := seq == int32(sequence) || (sequence == 0 && t.stopIDs[i] == stopID)
		if matches && t.seconds[i] != nil {
			return *t.seconds[i], true
		}
	}
	return 0, false
}

// position mirrors the processor's query: stops scheduled before and after
// the vehicle's current stop sequence.
func (t *tripStops) position(sequence uint32) tripPosition {
	if t == nil {
		return tripPosition{}
	}
	pos := tripPosition{Known: true}
	for _, seq := range t.sequences {
		switch {
		case seq < int32(sequence):
			pos.StopsBefore++
		case seq > int32(sequence):
			pos.StopsAfter++
		}
	}
	return pos
}

type scheduleCache struct {
	db    *pgxpool.Pool
	trips map[string]*tripStops
}

func (c *scheduleCache) lookup(ctx context.Context, tripID string) (*tripStops, error) {
	if stops, cached := c.trips[tripID]; cached {
		return stops, nil
	}
	rows, err := c.db.Query(ctx, `
		SELECT stop_sequence, stop_id, coalesce(arrival_seconds, departure_seconds)
		FROM gtfs_stop_times WHERE trip_id = $1 ORDER BY stop_sequence`, tripID)
	if err != nil {
		return nil, fmt.Errorf("load schedule for trip %s: %w", tripID, err)
	}
	stops := &tripStops{}
	var sequence int32
	var stopID string
	var seconds *int32
	_, err = pgx.ForEachRow(rows, []any{&sequence, &stopID, &seconds}, func() error {
		stops.sequences = append(stops.sequences, sequence)
		stops.stopIDs = append(stops.stopIDs, stopID)
		stops.seconds = append(stops.seconds, seconds)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load schedule for trip %s: %w", tripID, err)
	}
	if len(stops.sequences) == 0 {
		stops = nil
	}
	c.trips[tripID] = stops
	return stops, nil
}

type snapshotFile struct {
	path string
	at   time.Time
}

// snapshotFiles lists <dir>/<feed time>.pb in time order. The ingester names
// files by the feed's own timestamp, so the name is the snapshot's time.
func snapshotFiles(dir string, since, until time.Time) ([]snapshotFile, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list snapshots: %w", err)
	}
	var files []snapshotFile
	for _, entry := range entries {
		name, isSnapshot := strings.CutSuffix(entry.Name(), ".pb")
		if !isSnapshot || entry.IsDir() {
			continue
		}
		at, err := time.Parse("20060102T150405Z", name)
		if err != nil {
			continue
		}
		if (!since.IsZero() && at.Before(since)) || (!until.IsZero() && !at.Before(until)) {
			continue
		}
		files = append(files, snapshotFile{path: filepath.Join(dir, entry.Name()), at: at})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].at.Before(files[j].at) })
	return files, nil
}

func readFeed(file snapshotFile) (*gtfs.FeedMessage, error) {
	raw, err := os.ReadFile(file.path)
	if err != nil {
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	var feed gtfs.FeedMessage
	if err := proto.Unmarshal(raw, &feed); err != nil {
		return nil, fmt.Errorf("decode snapshot %s: %w", file.path, err)
	}
	return &feed, nil
}

func feedTimeOr(feed *gtfs.FeedMessage, fallback time.Time) time.Time {
	if ts := feed.GetHeader().GetTimestamp(); ts > 0 {
		return time.Unix(int64(ts), 0).UTC()
	}
	return fallback
}
