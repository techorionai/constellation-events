package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/techorionai/constellation-platform-go/webhook"
)

// Statuses of a delivery.
const (
	DeliveryPending   = "pending"
	DeliverySending   = "sending"
	DeliverySucceeded = "succeeded"
	DeliveryDead      = "dead"
)

// ValidDeliveryStatus reports whether s is a status of a delivery.
func ValidDeliveryStatus(s string) bool {
	switch s {
	case DeliveryPending, DeliverySending, DeliverySucceeded, DeliveryDead:
		return true
	}
	return false
}

// Error kinds that the service sets itself. The other kinds come from
// webhook.Classify.
const (
	ErrorKindMaxAge           = "max_age"
	ErrorKindEndpointDisabled = "endpoint_disabled"
)

// Disabled reasons that the delivery worker sets.
const (
	DisabledByFailing = "failing"
	DisabledByGone    = "gone"
)

// Triggers of an attempt.
const (
	TriggerAuto   = "auto"
	TriggerReplay = "replay"
)

// Codes of the errors of the delivery operations.
const (
	CodeDeliveryNotFound   = "webhook_delivery_not_found"
	CodeDeliveryInProgress = "webhook_delivery_in_progress"
	CodeEndpointDisabled   = "webhook_endpoint_disabled"
	CodeReplayRangeTooBig  = "replay_range_too_large"
)

// MaxReplayRange is the largest number of deliveries that one range replay
// changes.
const MaxReplayRange = 10000

// MaxAttemptsShown is the largest number of attempts that a get shows.
const MaxAttemptsShown = 100

// WebhookIDPrefix is the start of the header webhook-id of a message.
const WebhookIDPrefix = "msg_"

// WebhookMessage is one event that matched at least one endpoint. Payload is
// the CloudEvent in JSON. The service sends it as the body.
type WebhookMessage struct {
	ID          string
	EventSource string
	EventID     string
	EventType   string
	EventTime   time.Time
	Payload     []byte
	ReceivedAt  time.Time
}

// WebhookID returns the value of the header webhook-id of the message.
func (m WebhookMessage) WebhookID() string { return WebhookIDPrefix + m.ID }

// WebhookDelivery is one event for one endpoint.
type WebhookDelivery struct {
	ID              string
	EndpointID      string
	MessageID       string
	Status          string
	AttemptCount    int
	WindowAttempts  int
	ReplayPending   bool
	WindowStartedAt time.Time
	NextAttemptAt   *time.Time
	LeaseUntil      *time.Time
	LastStatusCode  *int
	LastErrorKind   *string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	CompletedAt     *time.Time
}

// DeliveryView is a delivery with the data of its message.
type DeliveryView struct {
	WebhookDelivery
	EventSource string
	EventID     string
	EventType   string
	EventTime   time.Time
	// Payload is set for a get only.
	Payload []byte
}

// WebhookIDOf returns the value of the header webhook-id.
func (v DeliveryView) WebhookIDOf() string { return WebhookIDPrefix + v.MessageID }

// WebhookAttempt is one send of a delivery. It has no response body.
type WebhookAttempt struct {
	DeliveryID string
	Number     int
	StartedAt  time.Time
	DurationMs int
	StatusCode *int
	ErrorKind  *string
	Trigger    string
}

// ClaimedDelivery is a delivery that a worker holds with a lease.
type ClaimedDelivery struct {
	Delivery WebhookDelivery
	Message  WebhookMessage
	Endpoint WebhookEndpoint
	// Trigger is the trigger of the attempt that the claim starts.
	Trigger string
}

// RetryPolicy has the time rules of the retries.
type RetryPolicy struct {
	Backoff      webhook.Backoff
	MaxAge       time.Duration
	DisableAfter time.Duration
}

// Resolution is the change of a delivery after an attempt that was not
// canceled.
type Resolution struct {
	Status        string
	NextAttemptAt *time.Time
	// ErrorKind is the last error kind of the delivery. Empty means none.
	ErrorKind string
	// Completed is true when the delivery has a final status.
	Completed bool
	// ClearFailing is true when the endpoint stops failing.
	ClearFailing bool
	// MarkFailing is true when the attempt failed. The endpoint gets
	// failing_since if it has none.
	MarkFailing bool
	// DisableEndpoint is the reason to disable the endpoint, or empty.
	DisableEndpoint string
}

// Resolve gives the change after an attempt. windowAttempt is the number of the
// attempt in the age window, from 1. rnd is the random source of the backoff.
// The result webhook.Canceled is not a resolution. The caller releases the
// lease for it. Resolve gives pending at now for it.
func (p RetryPolicy) Resolve(res webhook.Result, windowStart time.Time, windowAttempt int, now time.Time, rnd func() float64) Resolution {
	switch res.Outcome {
	case webhook.Success:
		return Resolution{Status: DeliverySucceeded, Completed: true, ClearFailing: true}
	case webhook.Gone:
		return Resolution{Status: DeliveryDead, Completed: true, ErrorKind: webhook.KindHTTPStatus, DisableEndpoint: DisabledByGone}
	case webhook.Retry:
		maxInterval := p.Backoff.Max
		if maxInterval <= 0 {
			maxInterval = webhook.DefaultMax
		}
		wait := p.Backoff.Next(windowAttempt, rnd)
		if res.RetryAfter > 0 {
			wait = min(res.RetryAfter, maxInterval)
		}
		next := now.Add(wait)
		out := Resolution{ErrorKind: res.ErrorKind, MarkFailing: true}
		if p.MaxAge > 0 && next.After(windowStart.Add(p.MaxAge)) {
			out.Status, out.Completed, out.ErrorKind = DeliveryDead, true, ErrorKindMaxAge
			return out
		}
		out.Status, out.NextAttemptAt = DeliveryPending, &next
		return out
	}
	next := now
	return Resolution{Status: DeliveryPending, NextAttemptAt: &next}
}

// ShouldDisable tells whether an endpoint that fails since failingSince must
// be disabled at now.
func (p RetryPolicy) ShouldDisable(failingSince *time.Time, now time.Time) bool {
	return failingSince != nil && p.DisableAfter > 0 && now.Sub(*failingSince) > p.DisableAfter
}

// CloudEvent is the part of an event that the service reads.
type CloudEvent struct {
	ID      string
	Source  string
	Type    string
	Time    time.Time
	Subject string
	Actor   string
	raw     map[string]any
}

// ErrInvalidEvent means that the bytes are not a CloudEvent that the service
// can store.
var ErrInvalidEvent = errors.New("the event is not valid")

// ParseCloudEvent reads the CloudEvent in JSON. It needs the attributes id,
// source, type, and time.
func ParseCloudEvent(raw []byte) (CloudEvent, error) {
	var m map[string]any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return CloudEvent{}, ErrInvalidEvent
	}
	str := func(k string) string {
		s, _ := m[k].(string)
		return s
	}
	ev := CloudEvent{ID: str("id"), Source: str("source"), Type: str("type"), Subject: str("subject"), Actor: str("actor"), raw: m}
	if ev.ID == "" || ev.Source == "" || ev.Type == "" {
		return CloudEvent{}, ErrInvalidEvent
	}
	t, err := time.Parse(time.RFC3339Nano, str("time"))
	if err != nil {
		return CloudEvent{}, ErrInvalidEvent
	}
	ev.Time = t.UTC()
	return ev, nil
}

// FilterVars returns the CEL variables of the event: the variable event, with
// the CloudEvent attributes (the time as a timestamp) and data.
func (e CloudEvent) FilterVars() map[string]any {
	ev := make(map[string]any, len(e.raw)+1)
	for k, v := range e.raw {
		ev[k] = normalize(v)
	}
	ev["time"] = e.Time
	if _, ok := ev["data"]; !ok {
		ev["data"] = map[string]any{}
	}
	return map[string]any{FilterVariable: ev}
}

// normalize turns the json.Number values of a decoded event into int64 or
// float64, so that CEL compares them as numbers.
func normalize(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalize(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalize(e)
		}
		return out
	}
	return v
}

// ReplayStatuses checks the statuses of a range replay. An empty list gives
// the default ["dead"].
func ReplayStatuses(in []string) ([]string, *FieldError) {
	if len(in) == 0 {
		return []string{DeliveryDead}, nil
	}
	seen := map[string]bool{}
	var out []string
	for i, s := range in {
		if s != DeliveryDead && s != DeliverySucceeded {
			return nil, &FieldError{Field: fmt.Sprintf("/statuses/%d", i), Code: CodeValidationFailed,
				Message: "A range replay can select the statuses dead and succeeded only."}
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out, nil
}

// CheckReplayRange checks that from is before to.
func CheckReplayRange(from, to time.Time) *FieldError {
	if !from.Before(to) {
		return &FieldError{Field: "/from", Code: CodeValidationFailed, Message: "The start of the range must be before the end."}
	}
	return nil
}
