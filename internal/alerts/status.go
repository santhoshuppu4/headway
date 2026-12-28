// Package alerts turns open incidents into rider-facing alerts, one per route,
// written by an LLM when it is fast and correct and from a template otherwise.
package alerts

import (
	"fmt"
	"strings"
	"time"
	"unicode"
)

type Level string

const (
	LevelClear Level = "clear"
	LevelMinor Level = "minor"
	LevelMajor Level = "major"
)

// routeFacts is everything an alert about one route may say. The LLM is given
// exactly this and nothing else, and its text is checked against it.
type routeFacts struct {
	Route               string           `json:"route"`
	RouteKind           string           `json:"route_kind"`
	Level               Level            `json:"status"`
	PreviousLevel       Level            `json:"previous_status,omitempty"`
	LateTrips           int              `json:"trips_running_late,omitempty"`
	TypicalDelayMinutes int              `json:"typical_delay_minutes,omitempty"`
	WorstDelayMinutes   int              `json:"worst_delay_minutes,omitempty"`
	TripsLeavingLate    int              `json:"trips_leaving_late,omitempty"`
	Stopped             []stoppedVehicle `json:"stopped_vehicles,omitempty"`
}

type stoppedVehicle struct {
	NearStop string `json:"near_stop"`
	Minutes  int    `json:"stopped_minutes"`
}

// Rules decide when a route deserves an alert and how serious it is.
type Rules struct {
	// MinLateTrips running late before a route gets an alert. A single late
	// bus is normal; several mean riders will notice. Stopped vehicles always
	// count.
	MinLateTrips int
	// MinDelay a late trip must be at right now to count. Late incidents stay
	// open until a trip is under 3 minutes late, and "delays of about 3
	// minutes" is not worth telling riders.
	MinDelay    time.Duration
	MajorDelay  time.Duration
	MajorStalls int
	// MinInterval between versions that only change the numbers within the
	// same level, so an alert does not reword itself every poll.
	MinInterval time.Duration
	// ClearAfter is how long a route must stay below the alert threshold
	// before "back to normal" goes out. Live, routes hovering at the
	// threshold flipped between minor and clear 15 times in an hour.
	ClearAfter time.Duration
}

func (r Rules) level(f routeFacts) Level {
	stalls := len(f.Stopped)
	if stalls == 0 && f.LateTrips < r.MinLateTrips {
		return LevelClear
	}
	if time.Duration(f.TypicalDelayMinutes)*time.Minute >= r.MajorDelay || stalls >= r.MajorStalls {
		return LevelMajor
	}
	return LevelMinor
}

// signature is what an alert says, reduced to what riders would act on: the
// level, the typical delay rounded down to 5 minutes, and how many vehicles
// are stopped. A new version is written only when it changes.
func signature(f routeFacts) string {
	if f.Level == LevelClear {
		return string(LevelClear)
	}
	return fmt.Sprintf("%s|delay:%d|stopped:%d", f.Level, f.TypicalDelayMinutes/5*5, len(f.Stopped))
}

type lastAlert struct {
	Version   int
	Level     Level
	Signature string
	CreatedAt time.Time
	Route     string
	RouteKind string
}

func (r Rules) shouldPublish(last *lastAlert, f routeFacts, now time.Time) bool {
	if last == nil {
		return f.Level != LevelClear
	}
	switch {
	case signature(f) == last.Signature:
		return false
	case f.Level != last.Level:
		return true
	default:
		return now.Sub(last.CreatedAt) >= r.MinInterval
	}
}

// routeName is what riders call a route: MBTA buses are "Route 39", subway
// and light rail go by their long name ("Red Line", "Green Line B", whose
// short name is just "B"), and the Silver Line by its short name ("SL1").
func routeName(routeID, shortName, longName string, routeType int) string {
	switch {
	case longName != "" && (routeType == 0 || routeType == 1):
		return longName
	case shortName != "" && routeType == 3 && strings.IndexFunc(shortName, func(r rune) bool { return !unicode.IsDigit(r) }) == -1:
		return "Route " + shortName
	case shortName != "":
		return shortName
	case longName != "":
		return longName
	default:
		return routeID
	}
}

// routeKind maps GTFS route_type to the word riders use.
func routeKind(routeType int) string {
	switch routeType {
	case 0:
		return "light rail"
	case 1:
		return "subway"
	case 2:
		return "commuter rail"
	case 3:
		return "bus"
	case 4:
		return "ferry"
	default:
		return "transit"
	}
}

func vehicleWord(kind string, count int) string {
	word := "train"
	switch kind {
	case "bus":
		word = "bus"
	case "ferry":
		word = "boat"
	case "transit":
		word = "vehicle"
	}
	if count == 1 {
		return word
	}
	if word == "bus" {
		return "buses"
	}
	return word + "s"
}

func plural(count int, one, many string) string {
	if count == 1 {
		return fmt.Sprintf("%d %s", count, one)
	}
	return fmt.Sprintf("%d %s", count, many)
}

// templateText writes an alert without the LLM. Every alert can fall back to
// it, so it must read well on its own.
func templateText(f routeFacts) (headline, body string) {
	if f.Level == LevelClear {
		return f.Route + ": service is back to normal", "Trips are running close to schedule again."
	}

	stopped := len(f.Stopped)
	switch {
	case f.TypicalDelayMinutes > 0:
		headline = fmt.Sprintf("%s: delays of about %d minutes", f.Route, f.TypicalDelayMinutes)
	case stopped == 1:
		headline = fmt.Sprintf("%s: a %s is stopped", f.Route, vehicleWord(f.RouteKind, 1))
	default:
		headline = fmt.Sprintf("%s: %d %s are stopped", f.Route, stopped, vehicleWord(f.RouteKind, stopped))
	}

	var sentences []string
	if f.LateTrips > 0 {
		sentences = append(sentences, fmt.Sprintf("%s running late, up to %d minutes behind schedule.",
			plural(f.LateTrips, "trip is", "trips are"), f.WorstDelayMinutes))
	}
	switch {
	case stopped == 1:
		sentences = append(sentences, fmt.Sprintf("A %s has been stopped for %d minutes near %s.",
			vehicleWord(f.RouteKind, 1), f.Stopped[0].Minutes, f.Stopped[0].NearStop))
	case stopped > 1:
		sentences = append(sentences, fmt.Sprintf("%d %s are stopped, the longest for %d minutes near %s.",
			stopped, vehicleWord(f.RouteKind, stopped), f.Stopped[0].Minutes, f.Stopped[0].NearStop))
	}
	if f.TripsLeavingLate > 0 {
		sentences = append(sentences, plural(f.TripsLeavingLate, "more trip will", "more trips will")+" leave late.")
	}
	return headline, strings.Join(sentences, " ")
}
