package alerts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
)

const anthropicMessagesURL = "https://api.anthropic.com/v1/messages"

const systemPrompt = `You write service alerts for transit riders.

Rules:
- Use only the facts in the JSON you are given. Every number you write must appear in it.
- Write every number as digits ("3 trips", not "three trips").
- Never say why something is happening. The facts never include a cause, so do not mention traffic, weather, accidents, police, medical issues, signals, or mechanical problems.
- Headline: at most 70 characters, starting with the route name exactly as given.
- Body: at most 240 characters, one to three plain sentences saying what riders should expect.
- No emoji, no exclamation marks, no apologies.
- When status is "clear", say service on the route is back to normal.

Reply with only a JSON object: {"headline": "...", "body": "..."}`

const (
	maxHeadline = 70
	maxBody     = 240
	// Far more than a 310-character alert needs, so the cap only cuts off a
	// reply that has gone wrong. Live, a 300-token cap cut off real replies.
	maxOutputTokens = 1024
)

// Claude writes alert text with the Anthropic Messages API. The caller sets
// the deadline through ctx.
type Claude struct {
	endpoint string
	apiKey   string
	model    string
	http     *http.Client
}

func NewClaude(apiKey, model string) *Claude {
	return &Claude{endpoint: anthropicMessagesURL, apiKey: apiKey, model: model, http: &http.Client{}}
}

type messagesRequest struct {
	Model     string    `json:"model"`
	MaxTokens int       `json:"max_tokens"`
	System    string    `json:"system"`
	Messages  []message `json:"messages"`
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type messagesResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
}

func (c *Claude) write(ctx context.Context, f routeFacts) (headline, body string, err error) {
	facts, err := json.Marshal(f)
	if err != nil {
		return "", "", err
	}
	payload, err := json.Marshal(messagesRequest{
		Model:     c.model,
		MaxTokens: maxOutputTokens,
		System:    systemPrompt,
		Messages:  []message{{Role: "user", Content: string(facts)}},
	})
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("x-api-key", c.apiKey)
	req.Header.Set("anthropic-version", "2023-06-01")

	resp, err := c.http.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("anthropic api: %s: %.200s", resp.Status, raw)
	}

	var decoded messagesResponse
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return "", "", fmt.Errorf("anthropic api: decode response: %w", err)
	}
	switch decoded.StopReason {
	case "end_turn":
	case "max_tokens":
		// The API answered; the reply is just unusable. Not an outage, so it
		// must not pause the LLM for the alerts after it.
		return "", "", invalidText{"too_long"}
	default:
		return "", "", fmt.Errorf("anthropic api: stopped with %q", decoded.StopReason)
	}
	var text strings.Builder
	for _, block := range decoded.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	return parseAlertJSON(text.String())
}

// parseAlertJSON accepts the object with or without the markdown fences
// models sometimes add.
func parseAlertJSON(text string) (headline, body string, err error) {
	start, end := strings.Index(text, "{"), strings.LastIndex(text, "}")
	if start == -1 || end < start {
		return "", "", invalidText{"not_json"}
	}
	var alert struct {
		Headline string `json:"headline"`
		Body     string `json:"body"`
	}
	if err := json.Unmarshal([]byte(text[start:end+1]), &alert); err != nil {
		return "", "", invalidText{"not_json"}
	}
	return strings.TrimSpace(alert.Headline), strings.TrimSpace(alert.Body), nil
}

// invalidText is model output that arrived but cannot be shown to riders. It
// says nothing about whether the API is healthy, so it does not count toward
// pausing the LLM.
type invalidText struct{ reason string }

func (e invalidText) Error() string { return "llm text rejected: " + e.reason }

var (
	numberPattern = regexp.MustCompile(`\d+`)
	// Spelled-out numbers would otherwise slip past the digit check.
	numberWords = map[string]string{
		"zero": "0", "one": "1", "two": "2", "three": "3", "four": "4", "five": "5", "six": "6",
		"seven": "7", "eight": "8", "nine": "9", "ten": "10", "eleven": "11", "twelve": "12",
		"thirteen": "13", "fourteen": "14", "fifteen": "15", "sixteen": "16", "seventeen": "17",
		"eighteen": "18", "nineteen": "19", "twenty": "20", "thirty": "30", "forty": "40",
		"fifty": "50", "sixty": "60", "half": "30", "dozen": "12",
	}
	wordPattern  = regexp.MustCompile(`(?i)\b(zero|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|thirty|forty|fifty|sixty|half|dozen)\b`)
	causePattern = regexp.MustCompile(`(?i)\b(traffic|weather|snow|ice|storm|accident|crash|collision|police|medical|emergency|signal|signals|mechanical|disabled|construction|power|fire)\b`)
)

// validate rejects text that is empty, too long, invents a number, or states
// a cause. The number check is the main guard against hallucination: every
// number in the text, in digits or words, must appear in the facts. Stop names
// are facts and are left out of both checks. "No one" or "one of" counts as a
// 1, so the occasional correct alert falls back to the template; that costs
// wording, never accuracy.
func validate(f routeFacts, headline, body string) error {
	switch {
	case headline == "" || body == "":
		return invalidText{"empty"}
	case len(headline) > maxHeadline || len(body) > maxBody:
		return invalidText{"too_long"}
	case !strings.HasPrefix(headline, f.Route):
		return invalidText{"wrong_route"}
	}
	// Stop names are facts and may contain words like "Signal" or "Power", so
	// they are taken out before looking for a stated cause.
	withoutStops := headline + " " + body
	for _, stopped := range f.Stopped {
		withoutStops = strings.ReplaceAll(withoutStops, stopped.NearStop, "")
	}
	if causePattern.MatchString(withoutStops) {
		return invalidText{"stated_cause"}
	}

	facts, err := json.Marshal(f)
	if err != nil {
		return err
	}
	allowed := map[string]bool{}
	for _, number := range numberPattern.FindAllString(string(facts), -1) {
		allowed[number] = true
	}
	written := numberPattern.FindAllString(withoutStops, -1)
	for _, word := range wordPattern.FindAllString(withoutStops, -1) {
		written = append(written, numberWords[strings.ToLower(word)])
	}
	for _, number := range written {
		if !allowed[number] {
			return invalidText{"invented_number"}
		}
	}
	return nil
}

func fallbackReason(err error) string {
	var invalid invalidText
	switch {
	case errors.As(err, &invalid):
		return invalid.reason
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "llm_error"
	}
}
