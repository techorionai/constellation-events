// Package mock has the mocks of the ports for unit tests. Integration tests
// do not use it.
package mock

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/outbox"
	"github.com/techorionai/constellation-platform-go/transaction"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/registrations"
	"github.com/techorionai/constellation-events/internal/ports/streams"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

var (
	_ registrations.Repository = (*Registrations)(nil)
	_ streams.Streams          = (*Streams)(nil)
)

// Registrations is a mock of the registrations port. Only ListApps has a
// function. The other methods return no value.
type Registrations struct {
	ListAppsFunc func(ctx context.Context) ([]string, error)

	mu    sync.Mutex
	calls int
}

// Calls returns the count of calls of ListApps.
func (m *Registrations) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// ListApps calls ListAppsFunc.
func (m *Registrations) ListApps(ctx context.Context) ([]string, error) {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	return m.ListAppsFunc(ctx)
}

// Register is not used.
func (m *Registrations) Register(context.Context, domain.Registration, []byte, string, time.Time) (domain.Result, error) {
	return domain.Result{}, nil
}

// Unavailable is not used.
func (m *Registrations) Unavailable(error) bool { return false }

// ListRegistrations is not used.
func (m *Registrations) ListRegistrations(context.Context, string, int) ([]domain.StoredRegistration, error) {
	return nil, nil
}

// GetRegistration is not used.
func (m *Registrations) GetRegistration(context.Context, string) (domain.StoredRegistration, error) {
	return domain.StoredRegistration{}, nil
}

// ListTypes is not used.
func (m *Registrations) ListTypes(context.Context, registrations.TypeFilter, int) ([]domain.StoredType, error) {
	return nil, nil
}

// GetType is not used.
func (m *Registrations) GetType(context.Context, string) (domain.StoredType, error) {
	return domain.StoredType{}, nil
}

// Streams is a mock of the streams port.
type Streams struct {
	GroupsFunc func(ctx context.Context, app string) ([]string, error)
	LagFunc    func(ctx context.Context, app, group string) (time.Duration, error)

	mu    sync.Mutex
	calls int
}

// Calls returns the count of calls of Groups and Lag.
func (m *Streams) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func (m *Streams) count() {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
}

// Groups calls GroupsFunc.
func (m *Streams) Groups(ctx context.Context, app string) ([]string, error) {
	m.count()
	return m.GroupsFunc(ctx, app)
}

// Lag calls LagFunc.
func (m *Streams) Lag(ctx context.Context, app, group string) (time.Duration, error) {
	m.count()
	return m.LagFunc(ctx, app, group)
}

// Transactor is a mock of the transaction port. It runs the function with the
// same context and has no database. It runs the hooks after a function that
// returns nil.
type Transactor struct {
	// Calls counts the calls of WithinTx.
	Calls int

	mu    sync.Mutex
	hooks []func(context.Context)
}

var _ transaction.Transactor = (*Transactor)(nil)

// WithinTx runs fn. It runs the hooks that fn registered when fn returns nil.
func (m *Transactor) WithinTx(ctx context.Context, fn func(ctx context.Context) error, _ ...transaction.Option) error {
	m.mu.Lock()
	m.Calls++
	m.hooks = nil
	m.mu.Unlock()
	if err := fn(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	hooks := m.hooks
	m.hooks = nil
	m.mu.Unlock()
	for _, h := range hooks {
		h(ctx)
	}
	return nil
}

// AfterCommit keeps fn until the end of the transaction.
func (m *Transactor) AfterCommit(_ context.Context, fn func(ctx context.Context)) {
	m.mu.Lock()
	m.hooks = append(m.hooks, fn)
	m.mu.Unlock()
}

// AuditWriter is a mock of the audit writer. It keeps the entries.
type AuditWriter struct {
	// Err is the error of each Write. A nil value means no error.
	Err error

	mu      sync.Mutex
	entries []audit.Entry
}

var _ audit.Writer = (*AuditWriter)(nil)

// Write keeps the entries, or returns Err.
func (m *AuditWriter) Write(_ context.Context, entries ...audit.Entry) error {
	if m.Err != nil {
		return m.Err
	}
	m.mu.Lock()
	m.entries = append(m.entries, entries...)
	m.mu.Unlock()
	return nil
}

// Entries returns the entries that the writer kept.
func (m *AuditWriter) Entries() []audit.Entry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]audit.Entry(nil), m.entries...)
}

var (
	_ webhookendpoints.Repository = (*Endpoints)(nil)
	_ webhookendpoints.Secrets    = (*SecretStore)(nil)
	_ outbox.Writer               = (*EventWriter)(nil)
)

// Endpoints is an in-memory mock of the endpoint store. It does not roll back.
type Endpoints struct {
	// Err is the error of each method. A nil value means no error.
	Err error
	// Unknown is the set of event types that UnknownTypes reports. If nil, no
	// type is unknown.
	Unknown map[string]bool

	mu    sync.Mutex
	items map[string]domain.WebhookEndpoint
	order []string
}

// Insert adds the endpoint.
func (m *Endpoints) Insert(_ context.Context, e domain.WebhookEndpoint, limit int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	if len(m.items) >= limit {
		return webhookendpoints.ErrLimitExceeded
	}
	if m.items == nil {
		m.items = map[string]domain.WebhookEndpoint{}
	}
	m.items[e.ID] = e
	m.order = append(m.order, e.ID)
	return nil
}

// Get returns the endpoint.
func (m *Endpoints) Get(_ context.Context, id string) (domain.WebhookEndpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return domain.WebhookEndpoint{}, m.Err
	}
	e, ok := m.items[id]
	if !ok {
		return domain.WebhookEndpoint{}, webhookendpoints.ErrNotFound
	}
	return e, nil
}

// GetForUpdate is Get.
func (m *Endpoints) GetForUpdate(ctx context.Context, id string) (domain.WebhookEndpoint, error) {
	return m.Get(ctx, id)
}

// Update stores the endpoint and adds 1 to the revision.
func (m *Endpoints) Update(_ context.Context, e domain.WebhookEndpoint) (domain.WebhookEndpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return domain.WebhookEndpoint{}, m.Err
	}
	if _, ok := m.items[e.ID]; !ok {
		return domain.WebhookEndpoint{}, webhookendpoints.ErrNotFound
	}
	e.Revision++
	m.items[e.ID] = e
	return e, nil
}

// Delete deletes the endpoint.
func (m *Endpoints) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	if _, ok := m.items[id]; !ok {
		return webhookendpoints.ErrNotFound
	}
	delete(m.items, id)
	return nil
}

// List returns the endpoints in the order of the insert, newest first. It
// ignores the cursor.
func (m *Endpoints) List(_ context.Context, _ *webhookendpoints.Cursor, limit int) ([]domain.WebhookEndpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return nil, m.Err
	}
	var out []domain.WebhookEndpoint
	for i := len(m.order) - 1; i >= 0 && len(out) < limit; i-- {
		if e, ok := m.items[m.order[i]]; ok {
			out = append(out, e)
		}
	}
	return out, nil
}

// UnknownTypes returns the names in Unknown.
func (m *Endpoints) UnknownTypes(_ context.Context, names []string) ([]string, error) {
	if m.Err != nil {
		return nil, m.Err
	}
	var out []string
	for _, n := range names {
		if m.Unknown[n] {
			out = append(out, n)
		}
	}
	return out, nil
}

// CountByState counts the endpoints.
func (m *Endpoints) CountByState(context.Context) (enabled, disabled int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.items {
		if e.Enabled {
			enabled++
		} else {
			disabled++
		}
	}
	return enabled, disabled, nil
}

// Unavailable tells whether err is ErrUnavailable.
func (m *Endpoints) Unavailable(err error) bool {
	return errors.Is(err, webhookendpoints.ErrUnavailable)
}

// SecretStore is an in-memory mock of the secrets store.
type SecretStore struct {
	// PutErr is the error of Put. A nil value means no error.
	PutErr error
	// GetErr is the error of Get. A nil value means no error.
	GetErr error

	mu    sync.Mutex
	items map[string]string
}

// Put stores the secret.
func (m *SecretStore) Put(_ context.Context, id, slot, secret string) error {
	if m.PutErr != nil {
		return m.PutErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items == nil {
		m.items = map[string]string{}
	}
	m.items[id+"/"+slot] = secret
	return nil
}

// Get returns the secret.
func (m *SecretStore) Get(_ context.Context, id, slot string) (string, error) {
	if m.GetErr != nil {
		return "", m.GetErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.items[id+"/"+slot]
	if !ok {
		return "", webhookendpoints.ErrNotFound
	}
	return v, nil
}

// Delete deletes the secret.
func (m *SecretStore) Delete(_ context.Context, id, slot string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, id+"/"+slot)
	return nil
}

// EventWriter is a mock of the event writer. It keeps the events.
type EventWriter struct {
	mu     sync.Mutex
	events []outbox.Event
}

// Write keeps the events.
func (m *EventWriter) Write(_ context.Context, events ...outbox.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, events...)
	return nil
}

// Events returns the events that the writer kept.
func (m *EventWriter) Events() []outbox.Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]outbox.Event(nil), m.events...)
}
