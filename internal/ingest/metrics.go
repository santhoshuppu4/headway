package ingest

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	pollsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_ingest_polls_total",
		Help: "Feed polls by outcome (ok, fetch_error, produce_error).",
	}, []string{"feed", "outcome"})

	fetchSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "lookout_ingest_fetch_seconds",
		Help:    "Time to download and decode one feed.",
		Buckets: prometheus.ExponentialBuckets(0.05, 2, 8),
	}, []string{"feed"})

	produceSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "lookout_ingest_produce_seconds",
		Help:    "Time for Kafka to acknowledge one poll's batch.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
	}, []string{"topic"})

	feedAgeSeconds = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "lookout_ingest_feed_age_seconds",
		Help: "Seconds between the feed header timestamp and when we fetched it.",
	}, []string{"feed"})

	publishedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_ingest_published_total",
		Help: "Records acknowledged by Kafka.",
	}, []string{"topic"})

	droppedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "lookout_ingest_dropped_total",
		Help: "Feed entities not published, by reason (duplicate, stale, unkeyed).",
	}, []string{"feed", "reason"})
)
