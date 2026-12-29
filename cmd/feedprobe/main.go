// Command feedprobe fetches the live GTFS-Realtime feeds once and prints what
// they contain, to confirm the data source before building on it.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/santhoshuppu4/lookout/internal/gtfsrt"
)

func main() {
	vehiclesURL := flag.String("vehicles", gtfsrt.MBTAVehiclePositions, "VehiclePositions feed URL")
	tripsURL := flag.String("trips", gtfsrt.MBTATripUpdates, "TripUpdates feed URL (empty to skip)")
	topN := flag.Int("top", 8, "how many routes to list")
	timeout := flag.Duration("timeout", 10*time.Second, "HTTP timeout per feed")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 2**timeout)
	defer cancel()
	client := gtfsrt.NewClient(*timeout)

	vehicleSnap, err := client.Fetch(ctx, *vehiclesURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, "vehicle feed:", err)
		os.Exit(1)
	}
	vehicles := gtfsrt.SummarizeVehicles(vehicleSnap.Feed, time.Now())

	fmt.Printf("VehiclePositions  %s\n", *vehiclesURL)
	fmt.Printf("  fetched           %d KB in %v\n", len(vehicleSnap.Raw)/1024, vehicleSnap.Latency.Round(time.Millisecond))
	fmt.Printf("  feed timestamp    %s (%v old)\n", vehicles.FeedTime.Local().Format(time.RFC3339), vehicles.FeedAge.Round(time.Second))
	fmt.Printf("  vehicles          %d (%d in service, %d with position)\n", vehicles.Vehicles, vehicles.WithTrip, vehicles.WithPosition)
	fmt.Printf("  routes active     %d\n", vehicles.Routes())
	fmt.Printf("  stale reports     %d (older than %v), worst lag %v\n", vehicles.Stale, gtfsrt.StaleAfter, vehicles.MaxReportLag.Round(time.Second))
	fmt.Printf("  busiest routes   ")
	for _, route := range vehicles.TopRoutes(*topN) {
		fmt.Printf(" %s:%d", route.Route, route.Count)
	}
	fmt.Println()

	if *tripsURL == "" {
		return
	}
	tripSnap, err := client.Fetch(ctx, *tripsURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, "trip feed:", err)
		os.Exit(1)
	}
	trips := gtfsrt.SummarizeTrips(tripSnap.Feed, time.Now())
	fmt.Printf("\nTripUpdates       %s\n", *tripsURL)
	fmt.Printf("  fetched           %d KB in %v\n", len(tripSnap.Raw)/1024, tripSnap.Latency.Round(time.Millisecond))
	fmt.Printf("  feed timestamp    %s (%v old)\n", trips.FeedTime.Local().Format(time.RFC3339), trips.FeedAge.Round(time.Second))
	fmt.Printf("  trips             %d (%d with stop predictions, %d with explicit delay)\n", trips.Trips, trips.WithStop, trips.WithDelay)
	fmt.Printf("  late > %v       %d trips, worst %v\n", gtfsrt.DelayedAfter, trips.Delayed, trips.MaxDelay.Round(time.Second))
	if lateRoutes := trips.TopDelayedRoutes(*topN); len(lateRoutes) > 0 {
		fmt.Printf("  most late routes ")
		for _, route := range lateRoutes {
			fmt.Printf(" %s:%d", route.Route, route.Count)
		}
		fmt.Println()
	}
	if trips.WithDelay == 0 && trips.WithStop > 0 {
		fmt.Println("  note: this feed sends predicted times without delay fields; lateness will be computed against the static schedule (M4)")
	}
}
