package gtfsrt

import (
	"sort"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
)

// StaleAfter is how far a vehicle's own report can trail the feed header
// before we treat the vehicle as having stopped reporting.
const StaleAfter = 5 * time.Minute

const DelayedAfter = 5 * time.Minute

type RouteCount struct {
	Route string
	Count int
}

type VehicleSummary struct {
	FeedTime     time.Time
	FeedAge      time.Duration // now - header timestamp
	Entities     int
	Vehicles     int
	WithTrip     int // vehicles assigned to a trip (in service)
	WithPosition int
	Stale        int // vehicle report older than StaleAfter vs feed time
	MaxReportLag time.Duration
	routes       map[string]int
}

func SummarizeVehicles(feed *gtfs.FeedMessage, now time.Time) VehicleSummary {
	s := VehicleSummary{routes: map[string]int{}}
	s.FeedTime = time.Unix(int64(feed.GetHeader().GetTimestamp()), 0)
	s.FeedAge = now.Sub(s.FeedTime)
	s.Entities = len(feed.GetEntity())

	for _, e := range feed.GetEntity() {
		v := e.GetVehicle()
		if v == nil {
			continue
		}
		s.Vehicles++
		if v.GetPosition() != nil {
			s.WithPosition++
		}
		if t := v.GetTrip(); t != nil && t.GetTripId() != "" {
			s.WithTrip++
			if r := t.GetRouteId(); r != "" {
				s.routes[r]++
			}
		}
		if ts := v.GetTimestamp(); ts > 0 {
			lag := s.FeedTime.Sub(time.Unix(int64(ts), 0))
			if lag > s.MaxReportLag {
				s.MaxReportLag = lag
			}
			if lag > StaleAfter {
				s.Stale++
			}
		}
	}
	return s
}

// Routes counts distinct routes with at least one in-service vehicle.
func (s VehicleSummary) Routes() int { return len(s.routes) }

func (s VehicleSummary) TopRoutes(n int) []RouteCount { return top(s.routes, n) }

type TripSummary struct {
	FeedTime  time.Time
	FeedAge   time.Duration
	Trips     int
	Delayed   int // next stop predicted more than DelayedAfter late
	WithStop  int // trips with at least one stop prediction
	WithDelay int // trips whose predictions carry an explicit delay field
	MaxDelay  time.Duration
	delayed   map[string]int
}

// SummarizeTrips counts trips and how many are running late. A trip's delay is
// read from its first stop_time_update that carries one, which in GTFS-RT is
// the next upcoming stop.
func SummarizeTrips(feed *gtfs.FeedMessage, now time.Time) TripSummary {
	s := TripSummary{delayed: map[string]int{}}
	s.FeedTime = time.Unix(int64(feed.GetHeader().GetTimestamp()), 0)
	s.FeedAge = now.Sub(s.FeedTime)

	for _, e := range feed.GetEntity() {
		tu := e.GetTripUpdate()
		if tu == nil {
			continue
		}
		s.Trips++
		if len(tu.GetStopTimeUpdate()) > 0 {
			s.WithStop++
		}
		d, ok := nextStopDelay(tu)
		if !ok {
			continue
		}
		s.WithDelay++
		if d > s.MaxDelay {
			s.MaxDelay = d
		}
		if d > DelayedAfter {
			s.Delayed++
			s.delayed[tu.GetTrip().GetRouteId()]++
		}
	}
	return s
}

func (s TripSummary) TopDelayedRoutes(n int) []RouteCount { return top(s.delayed, n) }

func nextStopDelay(tu *gtfs.TripUpdate) (time.Duration, bool) {
	for _, u := range tu.GetStopTimeUpdate() {
		if a := u.GetArrival(); a != nil && a.Delay != nil {
			return time.Duration(a.GetDelay()) * time.Second, true
		}
		if d := u.GetDeparture(); d != nil && d.Delay != nil {
			return time.Duration(d.GetDelay()) * time.Second, true
		}
	}
	if tu.Delay != nil {
		return time.Duration(tu.GetDelay()) * time.Second, true
	}
	return 0, false
}

func top(countByRoute map[string]int, n int) []RouteCount {
	ranked := make([]RouteCount, 0, len(countByRoute))
	for route, count := range countByRoute {
		ranked = append(ranked, RouteCount{Route: route, Count: count})
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].Count != ranked[j].Count {
			return ranked[i].Count > ranked[j].Count
		}
		return ranked[i].Route < ranked[j].Route
	})
	if n >= 0 && len(ranked) > n {
		ranked = ranked[:n]
	}
	return ranked
}
