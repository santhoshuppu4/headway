package schedule

import (
	"archive/zip"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/santhoshuppu4/headway/internal/testdb"
)

func TestParseClock(t *testing.T) {
	cases := map[string]int32{"00:00:00": 0, "08:05:30": 29130, "25:10:00": 90600, "5:00:00": 18000}
	for clock, want := range cases {
		got, err := ParseClock(clock)
		if err != nil || got != want {
			t.Errorf("ParseClock(%q) = %d, %v; want %d", clock, got, err, want)
		}
	}
	for _, bad := range []string{"", "08:05", "08:61:00", "aa:00:00", "-1:00:00"} {
		if _, err := ParseClock(bad); err == nil {
			t.Errorf("ParseClock(%q) should fail", bad)
		}
	}
}

func writeFeed(t *testing.T, files map[string]string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "feed.zip")
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	archive := zip.NewWriter(out)
	for name, contents := range files {
		w, err := archive.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		w.Write([]byte(contents))
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	out.Close()
	return path
}

// A small feed with the quirks real ones have: a byte-order mark, extra and
// reordered columns, quoted names with commas, a trip past midnight, and a
// stop without a scheduled time.
var sampleFeed = map[string]string{
	"feed_info.txt": "feed_publisher_name,feed_version\nMBTA,Winter 2026 v3\n",
	"routes.txt":    "\ufeffroute_id,agency_id,route_short_name,route_long_name,route_type\n1,1,1,\"Harvard Square - Nubian Station\",3\nRed,1,,Red Line,1\n",
	"stops.txt":     "stop_id,stop_name,stop_lat,stop_lon,parent_station,wheelchair_boarding\n64,\"Massachusetts Ave @ Holyoke St\",42.3728,-71.1176,,1\nplace-pktrm,Park Street,42.3564,-71.0624,,1\n70075,Park Street - Red Line,42.3564,-71.0624,place-pktrm,1\n",
	"trips.txt":     "route_id,service_id,trip_id,trip_headsign,direction_id,shape_id\n1,WKDY,t-late,Harvard,1,s1\nRed,WKDY,t-red,Alewife,1,s2\n",
	"stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n" +
		"t-late,24:58:00,24:58:00,64,1,1\nt-late,,,place-pktrm,2,0\nt-late,25:10:00,25:10:30,70075,3,1\n" +
		"t-red,08:00:00,08:00:00,70075,1,1\n",
	"calendar.txt":       "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nWKDY,1,1,1,1,1,0,0,20261201,20270301\n",
	"calendar_dates.txt": "service_id,date,exception_type\nWKDY,20261225,2\n",
}

func TestLoadReplacesTheScheduleAtomically(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	path := writeFeed(t, sampleFeed)

	version, counts, err := Load(ctx, db, path, "file://test")
	if err != nil {
		t.Fatal(err)
	}
	if version != "Winter 2026 v3" {
		t.Errorf("version: got %q", version)
	}
	want := Counts{"gtfs_routes": 2, "gtfs_stops": 3, "gtfs_trips": 2, "gtfs_stop_times": 4, "gtfs_calendar": 1, "gtfs_calendar_dates": 1}
	for table, n := range want {
		if counts[table] != n {
			t.Errorf("%s: got %d rows, want %d", table, counts[table], n)
		}
	}

	var arrival, departure *int32
	if err := db.QueryRow(ctx, `SELECT arrival_seconds, departure_seconds FROM gtfs_stop_times WHERE trip_id = 't-late' AND stop_sequence = 3`).Scan(&arrival, &departure); err != nil {
		t.Fatal(err)
	}
	if arrival == nil || *arrival != 90600 || departure == nil || *departure != 90630 {
		t.Errorf("past-midnight times: got %v %v", arrival, departure)
	}
	var untimed *int32
	if err := db.QueryRow(ctx, `SELECT arrival_seconds FROM gtfs_stop_times WHERE trip_id = 't-late' AND stop_sequence = 2`).Scan(&untimed); err != nil || untimed != nil {
		t.Errorf("a stop without a time should be NULL, got %v (%v)", untimed, err)
	}
	var longName string
	if err := db.QueryRow(ctx, `SELECT long_name FROM gtfs_routes WHERE route_id = '1'`).Scan(&longName); err != nil || longName != "Harvard Square - Nubian Station" {
		t.Errorf("quoted name: got %q (%v)", longName, err)
	}

	broken := map[string]string{}
	for name, contents := range sampleFeed {
		broken[name] = contents
	}
	broken["stop_times.txt"] = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nt-red,8 am,8 am,70075,1\n"
	if _, _, err := Load(ctx, db, writeFeed(t, broken), "file://broken"); err == nil {
		t.Fatal("a malformed time should fail the load")
	}
	var stopTimes int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM gtfs_stop_times`).Scan(&stopTimes); err != nil || stopTimes != 4 {
		t.Fatalf("a failed load must leave the previous schedule in place, found %d stop_times (%v)", stopTimes, err)
	}

	if _, counts, err := Load(ctx, db, path, "file://test"); err != nil || counts["gtfs_stop_times"] != 4 {
		t.Fatalf("reloading should replace, not append: %v %v", counts, err)
	}
	var feeds int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM gtfs_feed`).Scan(&feeds); err != nil || feeds != 1 {
		t.Errorf("gtfs_feed should hold only the current feed, found %d", feeds)
	}
}

func TestLoadRequiresCoreFiles(t *testing.T) {
	db := testdb.New(t)
	incomplete := map[string]string{"routes.txt": sampleFeed["routes.txt"]}
	if _, _, err := Load(context.Background(), db, writeFeed(t, incomplete), "file://x"); err == nil {
		t.Fatal("a feed without stops.txt should fail")
	}
}
