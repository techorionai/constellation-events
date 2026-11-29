package mock

import (
	"context"
	"sync"
	"time"

	"github.com/techorionai/constellation-platform-go/webhook"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
	"github.com/techorionai/constellation-events/internal/ports/webhooksender"
)

var (
	_ webhookdeliveries.Repository = (*Deliveries)(nil)
	_ webhooksender.Sender         = (*Sender)(nil)
)

// ResultWrite is one call of WriteResult.
type ResultWrite struct {
	Claimed    domain.ClaimedDelivery
	Resolution domain.Resolution
	StatusCode *int
}

// Deliveries is an in-memory mock of the delivery store. It does not roll back.
type Deliveries struct {
	// Err is the error of each method. A nil value means no error.
	Err error
	// Endpoints is the result of EndpointsForType.
	Endpoints []domain.WebhookEndpoint
	// Applied is the result of WriteResult and ReleaseLease. The default is
	// true.
	NotApplied bool
	// Failing is the failing_since value that MarkFailing returns.
	Failing *time.Time
	// DisableChanged is false if DisableEndpoint changes no row. The default
	// is true.
	DisableUnchanged bool
	// Dead is the count that DeadenOpen returns.
	Dead int
	// ReplayErr is the error of LockEndpointShared.
	LockErr error
	// ReplayOneErr is the error of ReplayOne.
	ReplayOneErr error
	// RangeCount is the count that ReplayRange returns. RangeErr is its error.
	RangeCount int
	RangeErr   error

	mu          sync.Mutex
	messages    []domain.WebhookMessage
	deliveries  []domain.WebhookDelivery
	attempts    []domain.WebhookAttempt
	results     []ResultWrite
	released    int
	cleared     int
	disabled    []string
	rangeArgs   []time.Time
	rangeStatus []string
}

// Messages returns the stored messages.
func (m *Deliveries) Messages() []domain.WebhookMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]domain.WebhookMessage(nil), m.messages...)
}

// Stored returns the stored deliveries.
func (m *Deliveries) Stored() []domain.WebhookDelivery {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]domain.WebhookDelivery(nil), m.deliveries...)
}

// Attempts returns the stored attempts.
func (m *Deliveries) Attempts() []domain.WebhookAttempt {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]domain.WebhookAttempt(nil), m.attempts...)
}

// Results returns the calls of WriteResult.
func (m *Deliveries) Results() []ResultWrite {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]ResultWrite(nil), m.results...)
}

// Released returns the count of calls of ReleaseLease.
func (m *Deliveries) Released() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.released
}

// Cleared returns the count of calls of ClearFailing.
func (m *Deliveries) Cleared() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cleared
}

// Disabled returns the reasons of the calls of DisableEndpoint.
func (m *Deliveries) Disabled() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.disabled...)
}

// RangeStatuses returns the statuses of the last call of ReplayRange.
func (m *Deliveries) RangeStatuses() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.rangeStatus...)
}

// EndpointsForType returns Endpoints.
func (m *Deliveries) EndpointsForType(context.Context, string) ([]domain.WebhookEndpoint, error) {
	return m.Endpoints, m.Err
}

// InsertMessage keeps the message.
func (m *Deliveries) InsertMessage(_ context.Context, msg domain.WebhookMessage) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return "", m.Err
	}
	for _, x := range m.messages {
		if x.EventSource == msg.EventSource && x.EventID == msg.EventID {
			return x.ID, nil
		}
	}
	m.messages = append(m.messages, msg)
	return msg.ID, nil
}

// InsertDelivery keeps the delivery.
func (m *Deliveries) InsertDelivery(_ context.Context, d domain.WebhookDelivery) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	for _, x := range m.deliveries {
		if x.EndpointID == d.EndpointID && x.MessageID == d.MessageID {
			return nil
		}
	}
	m.deliveries = append(m.deliveries, d)
	return nil
}

// Claim is not used.
func (m *Deliveries) Claim(context.Context, time.Time, int, int, time.Duration) ([]domain.ClaimedDelivery, error) {
	return nil, m.Err
}

// InsertAttempt keeps the attempt.
func (m *Deliveries) InsertAttempt(_ context.Context, a domain.WebhookAttempt) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	m.attempts = append(m.attempts, a)
	return nil
}

// WriteResult keeps the call.
func (m *Deliveries) WriteResult(_ context.Context, c domain.ClaimedDelivery, r domain.Resolution, sc *int, _ time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return false, m.Err
	}
	m.results = append(m.results, ResultWrite{Claimed: c, Resolution: r, StatusCode: sc})
	return !m.NotApplied, nil
}

// ReleaseLease counts the call.
func (m *Deliveries) ReleaseLease(context.Context, domain.ClaimedDelivery, time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.released++
	return !m.NotApplied, m.Err
}

// MarkFailing returns Failing, or now.
func (m *Deliveries) MarkFailing(_ context.Context, _ string, now time.Time) (*time.Time, error) {
	if m.Failing != nil {
		return m.Failing, m.Err
	}
	return &now, m.Err
}

// ClearFailing counts the call.
func (m *Deliveries) ClearFailing(context.Context, string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cleared++
	return m.Err
}

// DisableEndpoint keeps the reason.
func (m *Deliveries) DisableEndpoint(_ context.Context, _, reason string, _ time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disabled = append(m.disabled, reason)
	return !m.DisableUnchanged, m.Err
}

// DeadenOpen returns Dead.
func (m *Deliveries) DeadenOpen(context.Context, string, time.Time) (int, error) {
	return m.Dead, m.Err
}

// OldestDue is not used.
func (m *Deliveries) OldestDue(context.Context, time.Time) (*time.Time, error) { return nil, m.Err }

// List is not used.
func (m *Deliveries) List(context.Context, string, webhookdeliveries.ListFilter, *webhookdeliveries.Cursor, int) ([]domain.DeliveryView, error) {
	return nil, m.Err
}

// Get is not used.
func (m *Deliveries) Get(context.Context, string, string) (webhookdeliveries.Detail, error) {
	return webhookdeliveries.Detail{}, m.Err
}

// LockEndpointShared returns LockErr.
func (m *Deliveries) LockEndpointShared(context.Context, string) error { return m.LockErr }

// ReplayOne returns a view, or ReplayOneErr.
func (m *Deliveries) ReplayOne(_ context.Context, endpointID, deliveryID string, now time.Time) (domain.DeliveryView, error) {
	if m.ReplayOneErr != nil {
		return domain.DeliveryView{}, m.ReplayOneErr
	}
	return domain.DeliveryView{WebhookDelivery: domain.WebhookDelivery{
		ID: deliveryID, EndpointID: endpointID, Status: domain.DeliveryPending, NextAttemptAt: &now,
	}}, nil
}

// ReplayRange keeps the statuses and returns RangeCount, or RangeErr.
func (m *Deliveries) ReplayRange(_ context.Context, _ string, from, to time.Time, statuses []string, _ int, _ time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rangeArgs = []time.Time{from, to}
	m.rangeStatus = statuses
	return m.RangeCount, m.RangeErr
}

// Unavailable is false.
func (m *Deliveries) Unavailable(error) bool { return false }

// Sender is a mock of the sender port. It keeps the requests.
type Sender struct {
	// Response is the result of Send.
	Response webhooksender.Response
	// Func replaces Response if it is not nil.
	Func func(ctx context.Context, r webhooksender.Request) webhooksender.Response

	mu       sync.Mutex
	requests []webhooksender.Request
}

// Send keeps the request and returns the response.
func (m *Sender) Send(ctx context.Context, r webhooksender.Request) webhooksender.Response {
	m.mu.Lock()
	m.requests = append(m.requests, r)
	m.mu.Unlock()
	if m.Func != nil {
		return m.Func(ctx, r)
	}
	return m.Response
}

// Requests returns the requests.
func (m *Sender) Requests() []webhooksender.Request {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]webhooksender.Request(nil), m.requests...)
}

// Retry returns a Response for a failed send.
func Retry(kind string, status int) webhooksender.Response {
	return webhooksender.Response{StatusCode: status, Result: webhook.Result{Outcome: webhook.Retry, ErrorKind: kind}}
}
