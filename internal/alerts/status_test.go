package alerts

import (
	"testing"
	"time"
)

var rules = Rules{MinLateTrips: 2, MinDelay: 5 * time.Minute, MajorDelay: 15 * time.Minute, MajorStalls: 2, MinInterval: 5 * time.Minute, ClearAfter: 5 * time.Minute}

func TestLevel(t *testing.T) {
	stopped := []stoppedVehicle{{NearStop: "Ashmont", Minutes: 8}}
	cases := []struct {
		name  string
		facts routeFacts
		want  Level
	}{
		{"one late bus is normal", routeFacts{LateTrips: 1, TypicalDelayMinutes: 30}, LevelClear},
		{"two late trips", routeFacts{LateTrips: 2, TypicalDelayMinutes: 7}, LevelMinor},
		{"long typical delay", routeFacts{LateTrips: 3, TypicalDelayMinutes: 15}, LevelMajor},
		{"one stopped vehicle always counts", routeFacts{Stopped: stopped}, LevelMinor},
		{"two stopped vehicles", routeFacts{Stopped: append(stopped, stopped...)}, LevelMajor},
	}
	for _, tc := range cases {
		if got := rules.level(tc.facts); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestShouldPublish(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	minor := routeFacts{Level: LevelMinor, LateTrips: 3, TypicalDelayMinutes: 7}
	last := &lastAlert{Version: 1, Level: LevelMinor, Signature: signature(minor), CreatedAt: now.Add(-time.Minute)}

	worse := minor
	worse.TypicalDelayMinutes = 12
	escalated := worse
	escalated.Level = LevelMajor
	sameBucket := minor
	sameBucket.TypicalDelayMinutes = 9

	cases := []struct {
		name  string
		last  *lastAlert
		facts routeFacts
		at    time.Time
		want  bool
	}{
		{"first alert", nil, minor, now, true},
		{"nothing to clear", nil, routeFacts{Level: LevelClear}, now, false},
		{"same 5-minute bucket", last, sameBucket, now, false},
		{"numbers changed too soon", last, worse, now, false},
		{"numbers changed after the interval", last, worse, now.Add(4 * time.Minute), true},
		{"level changed", last, escalated, now, true},
		{"cleared", last, routeFacts{Level: LevelClear}, now, true},
	}
	for _, tc := range cases {
		if got := rules.shouldPublish(tc.last, tc.facts, tc.at); got != tc.want {
			t.Errorf("%s: got %v", tc.name, got)
		}
	}
}

func TestRouteNameAndTemplate(t *testing.T) {
	names := map[string]string{
		RouteName("39", "39", "Forest Hills - Back Bay", 3): "Route 39",
		RouteName("741", "SL1", "", 3):                      "SL1",
		RouteName("Red", "", "Red Line", 1):                 "Red Line",
		RouteName("Green-B", "B", "Green Line B", 0):        "Green Line B",
		RouteName("x", "", "", -1):                          "x",
	}
	for got, want := range names {
		if got != want {
			t.Errorf("route name: got %q, want %q", got, want)
		}
	}

	headline, body := templateText(routeFacts{
		Route: "SL1", RouteKind: "bus", Level: LevelMajor,
		LateTrips: 3, TypicalDelayMinutes: 21, WorstDelayMinutes: 50, TripsLeavingLate: 1,
		Stopped: []stoppedVehicle{{NearStop: "Terminal A", Minutes: 9}, {NearStop: "Terminal C", Minutes: 6}},
	})
	if headline != "SL1: delays of about 21 minutes" {
		t.Errorf("headline: %q", headline)
	}
	wantBody := "3 trips are running late, up to 50 minutes behind schedule. 2 buses are stopped, the longest for 9 minutes near Terminal A. 1 more trip will leave late."
	if body != wantBody {
		t.Errorf("body:\n got %q\nwant %q", body, wantBody)
	}

	headline, body = templateText(routeFacts{Route: "Red Line", RouteKind: "subway", Level: LevelMinor,
		Stopped: []stoppedVehicle{{NearStop: "JFK/UMass", Minutes: 7}}})
	if headline != "Red Line: a train is stopped" || body != "A train has been stopped for 7 minutes near JFK/UMass." {
		t.Errorf("stopped-only alert: %q / %q", headline, body)
	}

	headline, _ = templateText(routeFacts{Route: "Route 39", Level: LevelClear})
	if headline != "Route 39: service is back to normal" {
		t.Errorf("clear: %q", headline)
	}
}

func TestEveryTemplatePassesValidation(t *testing.T) {
	for _, facts := range []routeFacts{
		{Route: "SL1", RouteKind: "bus", Level: LevelMajor, LateTrips: 3, TypicalDelayMinutes: 21, WorstDelayMinutes: 50,
			TripsLeavingLate: 1, Stopped: []stoppedVehicle{{NearStop: "Terminal A", Minutes: 9}}},
		{Route: "Red Line", RouteKind: "subway", Level: LevelMinor, Stopped: []stoppedVehicle{{NearStop: "JFK/UMass", Minutes: 7}}},
		{Route: "Route 39", RouteKind: "bus", Level: LevelClear, PreviousLevel: LevelMinor},
	} {
		headline, body := templateText(facts)
		if err := validate(facts, headline, body); err != nil {
			t.Errorf("template for %s fails its own check: %v (%q / %q)", facts.Route, err, headline, body)
		}
	}
}
