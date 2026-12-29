package alerts

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var sl1 = routeFacts{
	Route: "SL1", RouteKind: "bus", Level: LevelMajor,
	LateTrips: 3, TypicalDelayMinutes: 21, WorstDelayMinutes: 50, TripsLeavingLate: 1,
}

func TestValidate(t *testing.T) {
	cases := []struct {
		name, headline, body, reason string
	}{
		{"good", "SL1: delays of about 21 minutes", "3 trips are running late, up to 50 minutes behind schedule.", ""},
		{"invented number", "SL1: delays of about 25 minutes", "Expect delays.", "invented_number"},
		{"right number in words", "SL1: delays of about 21 minutes", "Three trips are running late.", ""},
		{"invented number in words", "SL1: delays of about 21 minutes", "Four trips are running late.", "invented_number"},
		{"states a cause", "SL1: delays of about 21 minutes", "Heavy traffic near the airport.", "stated_cause"},
		{"wrong route", "Route 39: delays of about 21 minutes", "Expect delays.", "wrong_route"},
		{"empty body", "SL1: delays", "", "empty"},
		{"too long", "SL1: delays", strings.Repeat("Expect delays. ", 20), "too_long"},
	}
	signalHill := routeFacts{Route: "Route 9", Level: LevelMinor, Stopped: []stoppedVehicle{{NearStop: "Signal Hill", Minutes: 6}}}
	if err := validate(signalHill, "Route 9: a bus is stopped", "A bus has been stopped for 6 minutes near Signal Hill."); err != nil {
		t.Errorf("a stop name is not a stated cause: %v", err)
	}
	for _, tc := range cases {
		err := validate(sl1, tc.headline, tc.body)
		if got := reasonOf(err); got != tc.reason {
			t.Errorf("%s: got %q (%v), want %q", tc.name, got, err, tc.reason)
		}
	}
}

func reasonOf(err error) string {
	if err == nil {
		return ""
	}
	return fallbackReason(err)
}

// fakeAnthropic answers like the Messages API with the given text, after an
// optional delay, and counts the calls it receives.
func fakeAnthropic(t *testing.T, status int, text string, delay time.Duration) (*Claude, *atomic.Int32) {
	t.Helper()
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("x-api-key") != "test-key" || r.Header.Get("anthropic-version") == "" {
			http.Error(w, "missing headers", http.StatusUnauthorized)
			return
		}
		var request messagesRequest
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &request); err != nil || len(request.Messages) != 1 || request.System == "" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]any{
			"content":     []map[string]string{{"type": "text", "text": text}},
			"stop_reason": "end_turn",
		})
	}))
	t.Cleanup(server.Close)
	claude := NewClaude("test-key", "test-model")
	claude.endpoint = server.URL
	return claude, calls
}

func testAlerter(claude *Claude) *Alerter {
	return New(Config{Rules: rules, LLMTimeout: 200 * time.Millisecond}, nil, nil, claude,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestWriteUsesTheLLMWhenItIsFastAndCorrect(t *testing.T) {
	claude, _ := fakeAnthropic(t, http.StatusOK,
		"```json\n{\"headline\": \"SL1: delays of about 21 minutes\", \"body\": \"3 trips are running late, some by up to 50 minutes.\"}\n```", 0)
	text := testAlerter(claude).write(context.Background(), sl1, time.Now())
	if text.source != "llm" || text.headline != "SL1: delays of about 21 minutes" {
		t.Fatalf("got %+v", text)
	}
}

func TestWriteFallsBackToTheTemplate(t *testing.T) {
	cases := []struct {
		name   string
		status int
		text   string
		delay  time.Duration
		reason string
	}{
		{"too slow", http.StatusOK, `{"headline": "SL1: delays", "body": "Expect delays."}`, time.Second, "timeout"},
		{"api overloaded", 529, "overloaded", 0, "llm_error"},
		{"not json", http.StatusOK, "SL1 is running late.", 0, "not_json"},
		{"invents a number", http.StatusOK, `{"headline": "SL1: delays of about 30 minutes", "body": "Expect delays."}`, 0, "invented_number"},
	}
	for _, tc := range cases {
		claude, _ := fakeAnthropic(t, tc.status, tc.text, tc.delay)
		text := testAlerter(claude).write(context.Background(), sl1, time.Now())
		wantHeadline, _ := templateText(sl1)
		if text.source != "template" || text.fallbackReason != tc.reason || text.headline != wantHeadline {
			t.Errorf("%s: got %+v", tc.name, text)
		}
	}

	text := testAlerter(nil).write(context.Background(), sl1, time.Now())
	if text.source != "template" || text.fallbackReason != "llm_off" {
		t.Errorf("no api key: got %+v", text)
	}
}

func TestRepeatedFailuresPauseTheLLM(t *testing.T) {
	claude, calls := fakeAnthropic(t, http.StatusInternalServerError, "boom", 0)
	alerter := testAlerter(claude)
	now := time.Now()

	for i := 0; i < breakerFailures; i++ {
		alerter.write(context.Background(), sl1, now)
	}
	paused := alerter.write(context.Background(), sl1, now)
	if paused.fallbackReason != "llm_paused" || calls.Load() != breakerFailures {
		t.Fatalf("after %d failures the llm should be skipped: reason=%s calls=%d", breakerFailures, paused.fallbackReason, calls.Load())
	}

	alerter.write(context.Background(), sl1, now.Add(breakerCooldown))
	if calls.Load() != breakerFailures+1 {
		t.Errorf("after the cooldown the llm should be tried again: calls=%d", calls.Load())
	}

	rejected, rejectedCalls := fakeAnthropic(t, http.StatusOK, "not json", 0)
	strict := testAlerter(rejected)
	for i := 0; i < breakerFailures+1; i++ {
		strict.write(context.Background(), sl1, now)
	}
	if rejectedCalls.Load() != breakerFailures+1 {
		t.Errorf("rejected text is not an outage and must not pause the llm: calls=%d", rejectedCalls.Load())
	}
}

func TestClaudeReportsRefusals(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"content": []any{}, "stop_reason": "refusal"})
	}))
	defer server.Close()
	claude := NewClaude("k", "m")
	claude.endpoint = server.URL
	_, _, err := claude.write(context.Background(), sl1)
	var invalid invalidText
	if err == nil || errors.As(err, &invalid) {
		t.Fatalf("a refusal is an api failure, not rejected text: %v", err)
	}
}

func TestCutOffRepliesFallBackWithoutPausingTheLLM(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		json.NewEncoder(w).Encode(map[string]any{
			"content":     []map[string]string{{"type": "text", "text": `{"headline": "SL1: delays of about 21 min`}},
			"stop_reason": "max_tokens",
		})
	}))
	defer server.Close()
	claude := NewClaude("test-key", "test-model")
	claude.endpoint = server.URL
	alerter := testAlerter(claude)

	for i := 0; i < breakerFailures+2; i++ {
		text := alerter.write(context.Background(), sl1, time.Now())
		if text.source != "template" || text.fallbackReason != "too_long" {
			t.Fatalf("call %d: got %+v", i, text)
		}
	}
	if calls != breakerFailures+2 {
		t.Errorf("a cut-off reply is not an outage, so every alert should still try the llm: calls=%d", calls)
	}
}
