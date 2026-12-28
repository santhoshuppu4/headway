package alerts

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	alertsWritten = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "headway_alerter_alerts_written_total",
		Help: "Alert versions written, by level and by who wrote the text (llm, template).",
	}, []string{"level", "source"})

	fallbacks = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "headway_alerter_template_fallbacks_total",
		Help: "Alerts written from the template, by reason (llm_off, llm_paused, timeout, llm_error, not_json, empty, too_long, wrong_route, stated_cause, invented_number).",
	}, []string{"reason"})

	llmSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "headway_alerter_llm_seconds",
		Help:    "Time spent waiting for the LLM per alert, including timeouts.",
		Buckets: []float64{0.25, 0.5, 1, 1.5, 2, 3, 4, 6},
	})

	passSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "headway_alerter_pass_seconds",
		Help:    "Time to compare every route with its last alert and write new versions.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 12),
	})

	alertsPublished = promauto.NewCounter(prometheus.CounterOpts{
		Name: "headway_alerter_published_total",
		Help: "Alert versions published to Kafka.",
	})

	lastPass = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "headway_alerter_last_pass_timestamp_seconds",
		Help: "When the alerter last finished comparing routes with their alerts.",
	})

	unpublished = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "headway_alerter_unpublished",
		Help: "Alert versions written but not yet acknowledged by Kafka after the last pass.",
	})
)
