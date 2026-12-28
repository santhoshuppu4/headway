package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// clientBuffer is how many events a browser may fall behind by before it is
// disconnected. EventSource reconnects by itself, and a reconnect starts from
// fresh REST data, so dropping a slow client loses nothing it cannot refetch.
const clientBuffer = 32

// Hub fans server-sent events out to every connected browser.
type Hub struct {
	mu      sync.Mutex
	clients map[chan []byte]struct{}
}

func NewHub() *Hub {
	return &Hub{clients: map[chan []byte]struct{}{}}
}

func (h *Hub) subscribe() chan []byte {
	events := make(chan []byte, clientBuffer)
	h.mu.Lock()
	h.clients[events] = struct{}{}
	h.mu.Unlock()
	return events
}

func (h *Hub) unsubscribe(events chan []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, connected := h.clients[events]; connected {
		delete(h.clients, events)
		close(events)
	}
}

// Broadcast sends one event to every client without waiting on any of them.
func (h *Hub) Broadcast(event string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	frame := []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", event, data))

	h.mu.Lock()
	defer h.mu.Unlock()
	for events := range h.clients {
		select {
		case events <- frame:
		default:
			delete(h.clients, events)
			close(events)
		}
	}
	return nil
}

func (h *Hub) clientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// TailAlerts forwards every message published to the rider alerts topic to
// connected browsers until ctx ends. kafka must be consuming that topic from
// its end: a browser that connects later loads current alerts over REST.
func TailAlerts(ctx context.Context, kafka *kgo.Client, hub *Hub, log *slog.Logger) {
	for {
		fetches := kafka.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			log.Warn("tailing rider alerts", "topic", topic, "partition", partition, "err", err)
		})
		fetches.EachRecord(func(record *kgo.Record) {
			var alert json.RawMessage = record.Value
			if !json.Valid(alert) {
				log.Warn("skipping rider alert that is not json", "offset", record.Offset)
				return
			}
			if err := hub.Broadcast("alert", alert); err != nil {
				log.Warn("broadcasting rider alert", "err", err)
			}
		})
	}
}
