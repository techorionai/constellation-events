package commands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techorionai/constellation-platform-go/celexpr"
	"github.com/techorionai/constellation-platform-go/streams"
	"github.com/techorionai/constellation-platform-go/transaction"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
)

// Limits of the fan-out.
const (
	// MaxFilterPrograms is the largest number of compiled filters in the cache.
	MaxFilterPrograms = 1000
	// FilterEvalTimeout is the time limit of the evaluation of one filter.
	FilterEvalTimeout = 100 * time.Millisecond
)

// FanOutDeps are the dependencies of the fan-out.
type FanOutDeps struct {
	Repo     webhookdeliveries.Repository
	Tx       transaction.Transactor
	Compiler *domain.FilterCompiler
	Metrics  *WebhookMetrics
	Log      *slog.Logger
	Now      func() time.Time
	// NewID makes a message ID or a delivery ID. A nil value makes a random UUID.
	NewID func() string
	// EvalTimeout is the time limit of one filter. A zero value means
	// FilterEvalTimeout.
	EvalTimeout time.Duration
	// Eval runs a program. A nil value runs the program. It is for tests.
	Eval func(ctx context.Context, p *celexpr.Program, vars map[string]any) (bool, error)
	// Notify is called after a commit that stored deliveries. A nil value means
	// no call.
	Notify func()
}

// FanOut stores a message and a delivery for each endpoint that an event
// matches.
type FanOut struct {
	d     FanOutDeps
	cache *filterCache
}

// NewFanOut makes the fan-out.
func NewFanOut(d FanOutDeps) (*FanOut, error) {
	if d.Repo == nil || d.Tx == nil || d.Compiler == nil || d.Metrics == nil {
		return nil, errors.New("make the fan-out: the store, the transactor, the filter compiler, and the metrics are required")
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.NewID == nil {
		d.NewID = newUUID
	}
	if d.EvalTimeout <= 0 {
		d.EvalTimeout = FilterEvalTimeout
	}
	if d.Eval == nil {
		d.Eval = func(ctx context.Context, p *celexpr.Program, vars map[string]any) (bool, error) {
			return p.Eval(ctx, vars)
		}
	}
	return &FanOut{d: d, cache: &filterCache{entries: map[filterKey]*filterEntry{}}}, nil
}

type filterKey struct {
	endpointID string
	revision   int
}

type filterEntry struct {
	prog   *celexpr.Program
	err    error
	warned atomic.Bool
}

// filterCache keeps the compiled filters. It has at most MaxFilterPrograms
// entries. At the limit it drops all entries.
type filterCache struct {
	mu      sync.Mutex
	entries map[filterKey]*filterEntry
}

func (c *filterCache) get(e domain.WebhookEndpoint, comp *domain.FilterCompiler) *filterEntry {
	k := filterKey{endpointID: e.ID, revision: e.Revision}
	c.mu.Lock()
	defer c.mu.Unlock()
	if ent, ok := c.entries[k]; ok {
		return ent
	}
	if len(c.entries) >= MaxFilterPrograms {
		clear(c.entries)
	}
	ent := &filterEntry{}
	ent.prog, ent.err = comp.Compile(*e.Filter)
	c.entries[k] = ent
	return ent
}

// Handle is the handler of the stream consumer. An error leaves the message
// pending. An event that is not valid is dropped with an error record.
func (f *FanOut) Handle(ctx context.Context, m streams.Message) error {
	ev, err := domain.ParseCloudEvent(m.Event)
	if err != nil {
		f.d.Log.ErrorContext(ctx, "the fan-out dropped an event that is not valid", "stream_id", m.ID)
		return nil
	}
	endpoints, err := f.d.Repo.EndpointsForType(ctx, ev.Type)
	if err != nil {
		return fmt.Errorf("read the endpoints of the type: %w", err)
	}
	var matches []domain.WebhookEndpoint
	var vars map[string]any
	for _, e := range endpoints {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.CreatedAt.After(ev.Time) {
			f.d.Metrics.match(ctx, OutcomeFiltered)
			continue
		}
		if e.Filter == nil || *e.Filter == "" {
			matches = append(matches, e)
			continue
		}
		if vars == nil {
			vars = ev.FilterVars()
		}
		ok, evalErr := f.eval(ctx, e, vars)
		if err := ctx.Err(); err != nil {
			// The stop of the consumer is not a filter error. The message stays
			// pending.
			return err
		}
		switch {
		case evalErr != nil:
			f.d.Metrics.match(ctx, OutcomeFilterError)
		case !ok:
			f.d.Metrics.match(ctx, OutcomeFiltered)
		default:
			matches = append(matches, e)
		}
	}
	if len(matches) == 0 {
		return nil
	}
	now := f.d.Now().UTC().Truncate(time.Microsecond)
	err = f.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		msgID, err := f.d.Repo.InsertMessage(ctx, domain.WebhookMessage{
			ID: f.d.NewID(), EventSource: ev.Source, EventID: ev.ID, EventType: ev.Type, EventTime: ev.Time,
			Payload: m.Event, ReceivedAt: now,
		})
		if err != nil {
			return err
		}
		for _, e := range matches {
			d := domain.WebhookDelivery{
				ID: f.d.NewID(), EndpointID: e.ID, MessageID: msgID, Status: domain.DeliveryPending,
				WindowStartedAt: now, NextAttemptAt: &now,
			}
			if !e.Enabled {
				kind := domain.ErrorKindEndpointDisabled
				d.Status, d.NextAttemptAt, d.LastErrorKind, d.CompletedAt = domain.DeliveryDead, nil, &kind, &now
			}
			if err := f.d.Repo.InsertDelivery(ctx, d); err != nil {
				return err
			}
		}
		return nil
	}, transaction.Name("fan_out_webhook_event"))
	if err != nil {
		return fmt.Errorf("store the deliveries: %w", err)
	}
	for _, e := range matches {
		f.d.Metrics.match(ctx, OutcomeMatched)
		if !e.Enabled {
			f.d.Metrics.deadDeliveries(ctx, 1, domain.ErrorKindEndpointDisabled)
		}
	}
	if f.d.Notify != nil {
		f.d.Notify()
	}
	return nil
}

// eval runs the filter of an endpoint with the time limit. An error is a
// compile error, a run-time error, the cost limit, or the time limit.
func (f *FanOut) eval(ctx context.Context, e domain.WebhookEndpoint, vars map[string]any) (bool, error) {
	ent := f.cache.get(e, f.d.Compiler)
	if ent.err != nil {
		f.logFilterError(ctx, ent, e)
		return false, ent.err
	}
	ectx, cancel := context.WithTimeout(ctx, f.d.EvalTimeout)
	defer cancel()
	ok, err := f.d.Eval(ectx, ent.prog, vars)
	if err == nil && ectx.Err() != nil {
		// A program that ran over the time limit is an error, also if it ended.
		err = ectx.Err()
	}
	if err != nil {
		f.logFilterError(ctx, ent, e)
		return false, err
	}
	return ok, nil
}

// logFilterError writes one warn record for each cache entry and debug
// records for the next errors. The records have the endpoint ID and the
// revision only. They never have the filter, the event data, or the error text.
func (f *FanOut) logFilterError(ctx context.Context, ent *filterEntry, e domain.WebhookEndpoint) {
	if ent.warned.CompareAndSwap(false, true) {
		f.d.Log.WarnContext(ctx, "a webhook filter gives an error", "endpoint_id", e.ID, "revision", e.Revision)
		return
	}
	f.d.Log.DebugContext(ctx, "a webhook filter gives an error", "endpoint_id", e.ID, "revision", e.Revision)
}
