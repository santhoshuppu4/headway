// Command stalleval replays recorded feeds through the stall rules and reports
// how many alerts each rule set would have raised and how many were real.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"
	_ "time/tzdata"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/santhoshuppu4/lookout/internal/processor"
)

func main() {
	recordings := flag.String("recordings", "recordings", "directory the ingester wrote with -record")
	databaseURL := flag.String("db", envOr("DATABASE_URL", "postgres://lookout:lookout@localhost:5432/lookout"), "Postgres URL with the schedule loaded")
	since := flag.String("since", "", "first snapshot to replay, UTC, e.g. '2026-12-27 23:30' (default: all)")
	until := flag.String("until", "", "replay snapshots before this UTC time (default: all)")
	stallAfter := flag.Duration("stall-after", 5*time.Minute, "same as the processor")
	moveRadius := flag.Float64("move-radius", 50, "same as the processor, meters")
	layoverStops := flag.Int("layover-stops", 2, "same as the processor")
	onScheduleBelow := flag.Duration("on-schedule-below", 2*time.Minute, "same as the processor")
	silentAfter := flag.Duration("silent-after", 10*time.Minute, "same as the processor")
	lateAfter := flag.Duration("late-after", 5*time.Minute, "same as the processor")
	lostAtLeast := flag.Duration("lost", 2*time.Minute, "label: a real stall cost its trip at least this much time")
	behindAtLeast := flag.Duration("behind", 2*time.Minute, "label: and left its trip at least this far behind schedule")
	agencyZone := flag.String("agency-timezone", "America/New_York", "timezone the schedule's times are written in")
	listFalse := flag.Int("list-false", 15, "print up to this many stalls that pass both rules but were labelled false")
	jsonOut := flag.String("json", "", "also write every stall case and the totals to this file")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	fail := func(msg string, err error) {
		log.Error(msg, "err", err)
		os.Exit(1)
	}

	agency, err := time.LoadLocation(*agencyZone)
	if err != nil {
		fail("agency timezone", err)
	}
	from, err := parseUTC(*since)
	if err != nil {
		fail("-since", err)
	}
	to, err := parseUTC(*until)
	if err != nil {
		fail("-until", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := pgxpool.New(ctx, *databaseURL)
	if err != nil {
		fail("connect to postgres", err)
	}
	defer db.Close()

	started := time.Now()
	eval, err := processor.Evaluate(ctx, db, *recordings, processor.EvalConfig{
		MoveRadiusMeters: *moveRadius,
		StallAfter:       *stallAfter,
		LayoverStops:     *layoverStops,
		OnScheduleBelow:  *onScheduleBelow,
		SilentAfter:      *silentAfter,
		LateAfter:        *lateAfter,
		Agency:           agency,
		LostAtLeast:      *lostAtLeast,
		BehindAtLeast:    *behindAtLeast,
		Since:            from,
		Until:            to,
	})
	if err != nil {
		fail("evaluate", err)
	}

	fmt.Printf("Replayed %d vehicle and %d trip snapshots from %s to %s UTC in %s.\n\n",
		eval.VehicleSnapshots, eval.TripSnapshots,
		eval.From.Format("2006-01-02 15:04"), eval.To.Format("15:04"), time.Since(started).Round(time.Second))

	table := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(table, "rules\talerts\treal\tfalse\tunknown\tprecision\treal alerts kept\t")
	for _, row := range []struct {
		name  string
		tally processor.Tally
	}{
		{"none", eval.NoRules},
		{"layover", eval.LayoverOnly},
		{"layover + on-schedule", eval.BothRules},
	} {
		fmt.Fprintf(table, "%s\t%d\t%d\t%d\t%d\t%s\t%s\t\n", row.name, row.tally.Alerts, row.tally.Real,
			row.tally.False, row.tally.Unknown, percent(row.tally.Precision()), share(row.tally.Real, eval.NoRules.Real))
	}
	table.Flush()
	fmt.Printf("\nA stall counts as real when its trip lost at least %s while the vehicle sat still\n"+
		"and was at least %s behind schedule when it moved on. Unknown: no trip delay to judge by.\n",
		minutesText(*lostAtLeast), minutesText(*behindAtLeast))

	realStalls := eval.NoRules.Real
	fmt.Printf("\nWhat the live rules did with the %d real stalls:\n"+
		"  alerted as a stall: %d\n"+
		"  covered by a late-trip alert instead (the trip went %s late): %d\n"+
		"  missed: %d (%d at the first %d stops, %d at the last %d, %d elsewhere)\n"+
		"Real stalls that got some alert: %s\n",
		realStalls, eval.RealAlertedAsStall, minutesText(*lateAfter), eval.RealCoveredByLate,
		eval.RealMissed, eval.RealMissedAtFirstStops, *layoverStops, eval.RealMissedAtLastStops, *layoverStops,
		eval.RealMissedElsewhere, share(eval.RealAlertedAsStall+eval.RealCoveredByLate, realStalls))

	fmt.Printf("\nTrips that reached %s late: %d\n"+
		"  late while a vehicle was driving them:  %d\n"+
		"  late before departure (their vehicle was still finishing an earlier trip):  %d\n",
		minutesText(*lateAfter), eval.LateTrips, eval.LateWhileRunning, eval.LateBeforeDeparture)

	if *listFalse > 0 {
		printFalseAlerts(eval.Cases, *listFalse)
	}

	if *jsonOut != "" {
		encoded, err := json.MarshalIndent(eval, "", "  ")
		if err != nil {
			fail("encode json", err)
		}
		if err := os.WriteFile(*jsonOut, encoded, 0o644); err != nil {
			fail("write json", err)
		}
		fmt.Printf("\nWrote %d stall cases to %s.\n", len(eval.Cases), *jsonOut)
	}
}

func printFalseAlerts(cases []processor.StallCase, limit int) {
	table := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	printed := 0
	for _, stall := range cases {
		if !stall.PassesGate || stall.Label != processor.LabelFalse {
			continue
		}
		if printed == 0 {
			fmt.Println("\nAlerts that pass both rules but were labelled false, to check by hand:")
			fmt.Fprintln(table, "route\tvehicle\tstop\tstopped moving (UTC)\tminutes\tdelay before\tdelay after\t")
		}
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%.1f\t%s\t%s\t\n", stall.RouteID, stall.VehicleID, stall.StopID,
			stall.MovedAt.Format("15:04:05"), stall.EndedAt.Sub(stall.MovedAt).Minutes(),
			minutes(stall.DelayAtStartSeconds), minutes(stall.DelayAtEndSeconds))
		printed++
		if printed == limit {
			break
		}
	}
	table.Flush()
}

func parseUTC(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{"2006-01-02 15:04", "2006-01-02T15:04", "2006-01-02 15:04:05", time.RFC3339} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("%q is not a time like '2026-12-27 23:30'", value)
}

func minutesText(d time.Duration) string { return fmt.Sprintf("%g min", d.Minutes()) }

func percent(fraction float64) string { return fmt.Sprintf("%.1f%%", 100*fraction) }

func share(part, whole int) string {
	if whole == 0 {
		return "n/a"
	}
	return percent(float64(part) / float64(whole))
}

func minutes(seconds *int32) string {
	if seconds == nil {
		return "?"
	}
	return fmt.Sprintf("%+.1fm", float64(*seconds)/60)
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
