package ingest

import (
	"hash/fnv"
	"strconv"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

type dropCounts struct {
	Duplicate int
	Stale     int
	Unkeyed   int
}

// vehicleRecords turns a VehiclePositions feed into one record per vehicle
// report that is new since lastReport. GTFS-RT feeds repeat a vehicle's last
// report until it sends another, so a (vehicle, timestamp) pair we already
// published is a duplicate. Vehicles whose report trails the feed header by
// more than staleAfter have stopped reporting and are skipped; otherwise a
// parked bus would look stalled downstream.
func vehicleRecords(feed *gtfs.FeedMessage, lastReport map[string]uint64, staleAfter time.Duration) ([]*kgo.Record, map[string]uint64, dropCounts) {
	var drops dropCounts
	feedTime := feed.GetHeader().GetTimestamp()
	seen := make(map[string]uint64, len(feed.GetEntity()))
	var records []*kgo.Record

	for _, entity := range feed.GetEntity() {
		vehicle := entity.GetVehicle()
		if vehicle == nil {
			continue
		}
		vehicleID := vehicle.GetVehicle().GetId()
		if vehicleID == "" {
			vehicleID = entity.GetId()
		}
		if vehicleID == "" {
			drops.Unkeyed++
			continue
		}

		reportedAt := vehicle.GetTimestamp()
		if reportedAt > 0 && feedTime > reportedAt && time.Duration(feedTime-reportedAt)*time.Second > staleAfter {
			drops.Stale++
			continue
		}
		seen[vehicleID] = reportedAt
		if last, ok := lastReport[vehicleID]; ok && last == reportedAt {
			drops.Duplicate++
			continue
		}

		value, err := proto.Marshal(entity)
		if err != nil {
			drops.Unkeyed++
			continue
		}
		eventTime := reportedAt
		if eventTime == 0 {
			eventTime = feedTime
		}
		records = append(records, &kgo.Record{
			Key:       []byte(vehicleID),
			Value:     value,
			Timestamp: time.Unix(int64(eventTime), 0),
			Headers:   []kgo.RecordHeader{{Key: "feed_ts", Value: []byte(strconv.FormatUint(feedTime, 10))}},
		})
	}
	return records, seen, drops
}

// tripRecords turns a TripUpdates feed into one record per trip whose
// predictions changed since the last poll. Trip updates carry no reliable
// per-trip timestamp in every feed, so change is detected by hashing the
// deterministic protobuf encoding.
func tripRecords(feed *gtfs.FeedMessage, lastHash map[string]uint64) ([]*kgo.Record, map[string]uint64, dropCounts) {
	var drops dropCounts
	feedTime := feed.GetHeader().GetTimestamp()
	seen := make(map[string]uint64, len(feed.GetEntity()))
	deterministic := proto.MarshalOptions{Deterministic: true}
	var records []*kgo.Record

	for _, entity := range feed.GetEntity() {
		update := entity.GetTripUpdate()
		if update == nil {
			continue
		}
		tripID := update.GetTrip().GetTripId()
		if tripID == "" {
			tripID = entity.GetId()
		}
		if tripID == "" {
			drops.Unkeyed++
			continue
		}

		value, err := deterministic.Marshal(entity)
		if err != nil {
			drops.Unkeyed++
			continue
		}
		digest := fnv.New64a()
		digest.Write(value)
		contentHash := digest.Sum64()

		seen[tripID] = contentHash
		if last, ok := lastHash[tripID]; ok && last == contentHash {
			drops.Duplicate++
			continue
		}
		records = append(records, &kgo.Record{
			Key:       []byte(tripID),
			Value:     value,
			Timestamp: time.Unix(int64(feedTime), 0),
			Headers:   []kgo.RecordHeader{{Key: "feed_ts", Value: []byte(strconv.FormatUint(feedTime, 10))}},
		})
	}
	return records, seen, drops
}
