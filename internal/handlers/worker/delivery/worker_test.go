package delivery_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/handlers/worker/delivery"
)

type fake struct {
	mu       sync.Mutex
	queue    []domain.ClaimedDelivery
	open     atomic.Int32
	maxOpen  atomic.Int32
	done     atomic.Int32
	claimErr error
	hold     time.Duration
}

func (f *fake) Claim(_ context.Context, limit int) ([]domain.ClaimedDelivery, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	n := min(limit, len(f.queue))
	out := f.queue[:n]
	f.queue = f.queue[n:]
	return out, nil
}

func (f *fake) Process(ctx context.Context, _ domain.ClaimedDelivery) {
	cur := f.open.Add(1)
	for {
		m := f.maxOpen.Load()
		if cur <= m || f.maxOpen.CompareAndSwap(m, cur) {
			break
		}
	}
	select {
	case <-time.After(f.hold):
	case <-ctx.Done():
	}
	f.open.Add(-1)
	f.done.Add(1)
}

// The worker never has more open sends than Workers.
func TestWorker_LimitsOpenSends(t *testing.T) {
	f := &fake{queue: make([]domain.ClaimedDelivery, 12), hold: 30 * time.Millisecond}
	w, err := delivery.New(delivery.Config{Deliver: f, Workers: 3, Poll: 5 * time.Millisecond, StopWait: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() { w.Run(ctx); close(finished) }()
	deadline := time.Now().Add(10 * time.Second)
	for f.done.Load() < 12 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-finished
	if f.done.Load() != 12 || f.maxOpen.Load() > 3 || f.maxOpen.Load() < 2 {
		t.Fatalf("done = %d, max open = %d", f.done.Load(), f.maxOpen.Load())
	}
}

// The end of the context cancels the open sends, and Run waits for them.
func TestWorker_StopCancelsAndWaits(t *testing.T) {
	f := &fake{queue: make([]domain.ClaimedDelivery, 2), hold: time.Hour}
	w, err := delivery.New(delivery.Config{Deliver: f, Workers: 2, Poll: 5 * time.Millisecond, StopWait: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() { w.Run(ctx); close(finished) }()
	for f.open.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return")
	}
	if f.done.Load() != 2 {
		t.Fatalf("done = %d", f.done.Load())
	}
}

// A claim error does not stop the worker.
func TestWorker_ClaimError(t *testing.T) {
	f := &fake{claimErr: errors.New("down")}
	w, err := delivery.New(delivery.Config{Deliver: f, Workers: 1, Poll: 5 * time.Millisecond, StopWait: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	w.Run(ctx)
}

func TestWorker_BadConfig(t *testing.T) {
	if _, err := delivery.New(delivery.Config{}); err == nil {
		t.Fatal("an empty config is accepted")
	}
}
