// Package gtfsrt fetches and summarizes GTFS-Realtime feeds.
package gtfsrt

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	gtfs "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

// MaxFeedBytes caps how much of a response we read. MBTA's vehicle feed is a
// few hundred KB; anything near this limit means something is wrong upstream.
const MaxFeedBytes = 32 << 20

// MBTA (Boston) feeds are open and need no API key.
const (
	MBTAVehiclePositions = "https://cdn.mbta.com/realtime/VehiclePositions.pb"
	MBTATripUpdates      = "https://cdn.mbta.com/realtime/TripUpdates.pb"
)

var ErrFeedTooLarge = errors.New("gtfsrt: feed larger than MaxFeedBytes")

type Client struct {
	HTTP      *http.Client
	UserAgent string
}

func NewClient(timeout time.Duration) *Client {
	return &Client{
		HTTP:      &http.Client{Timeout: timeout},
		UserAgent: "headway/0.1 (+https://github.com/santhoshuppu4/headway)",
	}
}

// Snapshot is one decoded download of a feed. Raw keeps the exact bytes so
// they can be recorded and replayed later.
type Snapshot struct {
	Feed    *gtfs.FeedMessage
	Raw     []byte
	Latency time.Duration
}

func (c *Client) Fetch(ctx context.Context, url string) (Snapshot, error) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Snapshot{}, fmt.Errorf("gtfsrt: build request: %w", err)
	}
	req.Header.Set("User-Agent", c.UserAgent)
	req.Header.Set("Accept", "application/x-protobuf")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Snapshot{}, fmt.Errorf("gtfsrt: GET %s: %w", url, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return Snapshot{}, fmt.Errorf("gtfsrt: GET %s: unexpected status %d", url, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxFeedBytes+1))
	if err != nil {
		return Snapshot{}, fmt.Errorf("gtfsrt: read body: %w", err)
	}
	if len(body) > MaxFeedBytes {
		return Snapshot{}, ErrFeedTooLarge
	}

	feed := &gtfs.FeedMessage{}
	if err := proto.Unmarshal(body, feed); err != nil {
		return Snapshot{}, fmt.Errorf("gtfsrt: decode protobuf: %w", err)
	}
	if feed.GetHeader() == nil {
		return Snapshot{}, errors.New("gtfsrt: feed has no header")
	}
	return Snapshot{Feed: feed, Raw: body, Latency: time.Since(start)}, nil
}
