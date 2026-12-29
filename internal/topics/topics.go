// Package topics names the Kafka topics lookout uses and creates them.
package topics

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	VehiclePositions    = "vehicle.positions"
	VehiclePositionsDLQ = "vehicle.positions.dlq"
	TripUpdates         = "trip.updates"
	RiderAlerts         = "rider.alerts"
)

// Ensure creates any of the topics that do not exist yet. Replication factor 1
// matches the single-broker local setup.
func Ensure(ctx context.Context, kafka *kgo.Client, partitions int32, names ...string) error {
	created, err := kadm.NewClient(kafka).CreateTopics(ctx, partitions, 1, nil, names...)
	if err != nil {
		return err
	}
	for _, topic := range created.Sorted() {
		if topic.Err != nil && !errors.Is(topic.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("topic %s: %w", topic.Topic, topic.Err)
		}
	}
	return nil
}
