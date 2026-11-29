package fanout_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/streams"

	"github.com/techorionai/constellation-events/internal/handlers/worker/fanout"
)

type group struct {
	app string
}

func (g *group) Stream() string                                      { return g.app }
func (g *group) Name() string                                        { return "events.webhooks" }
func (g *group) Ensure(context.Context) error                        { return nil }
func (g *group) Ack(context.Context, ...string) error                { return nil }
func (g *group) Leave(context.Context) error                         { return nil }
func (g *group) Cleanup(context.Context, time.Duration) (int, error) { return 0, nil }
func (g *group) Read(ctx context.Context, _ int, block time.Duration) ([]streams.Message, error) {
	select {
	case <-ctx.Done():
	case <-time.After(block):
	}
	return nil, nil
}
func (g *group) Claim(context.Context, time.Duration, int) ([]streams.Message, []string, error) {
	return nil, nil, nil
}

// The manager starts one consumer for each app, one time, also when the apps
// change between two discoveries. It stops all consumers at the end.
func TestManager_StartsOneConsumerForEachApp(t *testing.T) {
	var mu sync.Mutex
	apps := []string{"events"}
	made := map[string]int{}
	m, err := fanout.New(fanout.Config{
		Apps: func(context.Context) ([]string, error) {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), apps...), nil
		},
		NewGroup: func(app string) (streams.Group, error) {
			mu.Lock()
			defer mu.Unlock()
			made[app]++
			if app == "bad" {
				return nil, errors.New("no group")
			}
			return &group{app: app}, nil
		},
		Handler:  func(context.Context, streams.Message) error { return nil },
		Interval: 10 * time.Millisecond,
		Options:  streams.ConsumerOptions{Block: 100 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() { m.Run(ctx); close(finished) }()
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	apps = []string{"events", "helpdesk", "bad"}
	mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for len(m.Started()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	mu.Lock()
	defer mu.Unlock()
	if made["events"] != 1 || made["helpdesk"] != 1 || len(m.Started()) != 2 || made["bad"] < 2 {
		t.Fatalf("made = %v, started = %v", made, m.Started())
	}
}

func TestManager_BadConfig(t *testing.T) {
	if _, err := fanout.New(fanout.Config{}); err == nil {
		t.Fatal("an empty config is accepted")
	}
}
