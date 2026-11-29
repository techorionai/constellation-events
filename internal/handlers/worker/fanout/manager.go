// Package fanout is the worker that reads the event streams of all registered
// apps for the webhook endpoints. It runs one stream consumer for each app.
package fanout

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/techorionai/constellation-platform-go/streams"
)

// Config is the config of the manager.
type Config struct {
	// Apps returns the registered apps. Each app has an event stream.
	Apps func(ctx context.Context) ([]string, error)
	// NewGroup makes the consumer group of one stream.
	NewGroup func(app string) (streams.Group, error)
	// Handler handles one message of any stream.
	Handler streams.Handler
	// Interval is the time between two reads of the apps.
	Interval time.Duration
	// Options are the options of each consumer.
	Options streams.ConsumerOptions
	Log     *slog.Logger
}

// Manager starts one consumer for each app and keeps them running.
type Manager struct {
	cfg Config

	mu      sync.Mutex
	started map[string]struct{}
	wg      sync.WaitGroup
}

// New checks the config and makes the manager.
func New(cfg Config) (*Manager, error) {
	if cfg.Apps == nil || cfg.NewGroup == nil || cfg.Handler == nil || cfg.Interval <= 0 {
		return nil, errors.New("make the fan-out manager: the apps, the group factory, the handler, and the interval are required")
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Manager{cfg: cfg, started: map[string]struct{}{}}, nil
}

// Started returns the apps that have a consumer.
func (m *Manager) Started() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.started))
	for a := range m.started {
		out = append(out, a)
	}
	return out
}

// Run discovers the apps at once and then at each interval. It returns after
// ctx ends and all consumers stopped.
func (m *Manager) Run(ctx context.Context) {
	defer m.wg.Wait()
	t := time.NewTicker(m.cfg.Interval)
	defer t.Stop()
	for {
		m.discover(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// discover starts a consumer for each app that has none.
func (m *Manager) discover(ctx context.Context) {
	apps, err := m.cfg.Apps(ctx)
	if err != nil {
		if ctx.Err() == nil {
			m.cfg.Log.WarnContext(ctx, "the fan-out cannot read the registered apps", "error_type", errType(err))
		}
		return
	}
	for _, app := range apps {
		m.mu.Lock()
		_, ok := m.started[app]
		m.mu.Unlock()
		if ok || ctx.Err() != nil {
			continue
		}
		group, err := m.cfg.NewGroup(app)
		if err != nil {
			m.cfg.Log.ErrorContext(ctx, "the fan-out cannot make the group of a stream", "app", app, "error_type", errType(err))
			continue
		}
		c, err := streams.NewConsumer(group, m.cfg.Handler, m.cfg.Options)
		if err != nil {
			m.cfg.Log.ErrorContext(ctx, "the fan-out cannot make the consumer of a stream", "app", app, "error_type", errType(err))
			continue
		}
		m.mu.Lock()
		m.started[app] = struct{}{}
		m.mu.Unlock()
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			_ = c.Run(ctx)
		}()
	}
}
