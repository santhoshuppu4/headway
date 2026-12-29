package processor

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	recordsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_processor_records_total",
		Help: "Records by outcome: vehicle (applied, outdated, skipped, dead_lettered) and trip (trip_applied, trip_outdated, trip_unscheduled, trip_skipped, trip_undecodable).",
	}, []string{"outcome"})

	incidentsOpened = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_processor_incidents_opened_total",
		Help: "New incidents written to Postgres.",
	}, []string{"kind"})

	incidentsResolved = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_processor_incidents_resolved_total",
		Help: "Incidents marked resolved, by how they ended (moved, silent, cleared).",
	}, []string{"kind", "resolution"})

	stallsSuppressed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_processor_stalls_suppressed_total",
		Help: "Would-be stall reports not raised as incidents, by reason (layover, on_schedule).",
	}, []string{"reason"})

	batchSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "lookout_processor_batch_seconds",
		Help:    "Time to apply one poll's reports in a single Postgres transaction.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})

	pipelineSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "lookout_processor_pipeline_seconds",
		Help:    "From the agency publishing a feed snapshot to its reports being durable in Postgres.",
		Buckets: prometheus.ExponentialBuckets(0.25, 2, 10),
	})

	consumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "lookout_processor_consumer_lag",
		Help: "Records in Kafka not yet consumed, per topic, from the latest fetch.",
	}, []string{"topic"})

	lastCommit = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "lookout_processor_last_commit_timestamp_seconds",
		Help: "When offsets were last committed after a durable batch. A processor that stops advancing this is stuck.",
	})
)
