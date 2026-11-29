package commands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/outbox"
	"github.com/techorionai/constellation-platform-go/transaction"
	"github.com/techorionai/constellation-platform-go/webhook"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
	"github.com/techorionai/constellation-events/internal/ports/webhooksender"
)

const (
	// leaseMargin is added to the attempt time-out to make the lease.
	leaseMargin = 30 * time.Second
	// finishTimeout is the time limit of the writes after an attempt. A stop of
	// the worker does not cancel them.
	finishTimeout = 15 * time.Second
	// secretsTimeout is the time limit to read the signing secrets. It keeps the
	// lease bound strict.
	secretsTimeout = 10 * time.Second
	// SpanDeliver is the name of the span of one delivery.
	SpanDeliver = "webhook.deliver"
)

// DeliverDeps are the dependencies of the delivery worker.
type DeliverDeps struct {
	Repo    webhookdeliveries.Repository
	Secrets webhookendpoints.Secrets
	Sender  webhooksender.Sender
	Tx      transaction.Transactor
	Writer  audit.Writer
	Events  outbox.Writer
	Metrics *WebhookMetrics
	Policy  domain.RetryPolicy
	// ServiceClientID is the actor of the audit entry and of the event of an
	// automatic disable.
	ServiceClientID string
	// EndpointConcurrency is the largest number of open sends to one endpoint.
	EndpointConcurrency int
	// AttemptTimeout is the time limit of one attempt. It sets the lease.
	AttemptTimeout time.Duration
	// Notify tells the relays that new rows exist. It runs after the commit.
	Notify func()
	Log    *slog.Logger
	Now    func() time.Time
	// Rand is the random source of the backoff. A nil value means math/rand.
	Rand   func() float64
	Tracer trace.Tracer
}

// Deliver claims due deliveries and sends them.
type Deliver struct{ d DeliverDeps }

// NewDeliver makes the delivery use cases.
func NewDeliver(d DeliverDeps) (*Deliver, error) {
	if d.Repo == nil || d.Secrets == nil || d.Sender == nil || d.Tx == nil || d.Writer == nil || d.Events == nil || d.Metrics == nil {
		return nil, errors.New("make the delivery use cases: the stores, the sender, the transactor, the writers, and the metrics are required")
	}
	if d.ServiceClientID == "" || d.EndpointConcurrency < 1 || d.AttemptTimeout <= 0 {
		return nil, errors.New("make the delivery use cases: the client ID, the endpoint concurrency, and the attempt time-out are required")
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Notify == nil {
		d.Notify = func() {}
	}
	if d.Rand == nil {
		d.Rand = rand.Float64
	}
	if d.Tracer == nil {
		d.Tracer = otel.Tracer("events")
	}
	return &Deliver{d: d}, nil
}

// Claim takes at most limit due deliveries with a lease.
func (s *Deliver) Claim(ctx context.Context, limit int) ([]domain.ClaimedDelivery, error) {
	var out []domain.ClaimedDelivery
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		var err error
		out, err = s.d.Repo.Claim(ctx, s.d.Now(), limit, s.d.EndpointConcurrency, s.d.AttemptTimeout+leaseMargin)
		return err
	}, transaction.Name("claim_webhook_deliveries"))
	if err != nil {
		return nil, fmt.Errorf("claim deliveries: %w", err)
	}
	return out, nil
}

// Process sends one claimed delivery and writes the result. A stop of ctx
// during the send gives the outcome Canceled: the delivery goes back to pending.
func (s *Deliver) Process(ctx context.Context, c domain.ClaimedDelivery) {
	ctx, span := s.d.Tracer.Start(ctx, SpanDeliver, trace.WithAttributes(
		attribute.String("constellation.webhook.endpoint_id", c.Endpoint.ID),
		attribute.String("constellation.webhook.delivery_id", c.Delivery.ID)))
	defer span.End()

	started := s.d.Now().UTC()
	var resp webhooksender.Response
	sctx, scancel := context.WithTimeout(ctx, secretsTimeout)
	secrets, err := s.loadSecrets(sctx, c, started)
	scancel()
	switch {
	case err != nil && ctx.Err() == nil:
		// The secret cannot be read. The log has no secret and no error text.
		s.d.Log.ErrorContext(ctx, "the signing secret of a webhook endpoint cannot be read",
			"endpoint_id", c.Endpoint.ID, "delivery_id", c.Delivery.ID)
		resp = webhooksender.Response{Result: webhook.Result{Outcome: webhook.Retry, ErrorKind: webhook.KindConnection}}
	case err != nil:
		resp = webhooksender.Response{Result: webhook.Result{Outcome: webhook.Canceled}}
	default:
		resp = s.d.Sender.Send(ctx, webhooksender.Request{
			URL: c.Endpoint.URL, MessageID: c.Message.WebhookID(), Body: c.Message.Payload, Secrets: secrets, Time: started,
		})
	}
	elapsed := s.d.Now().Sub(started)

	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()
	if resp.Result.Outcome == webhook.Canceled {
		s.release(fctx, c)
		span.SetAttributes(attribute.String("constellation.webhook.kind", "canceled"))
		return
	}
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode),
		attribute.String("constellation.webhook.kind", resp.Result.ErrorKind))
	if err := s.finish(fctx, c, resp, started, elapsed); err != nil {
		span.SetStatus(codes.Error, "the result is not stored")
		s.d.Log.ErrorContext(fctx, "the result of a webhook attempt is not stored",
			"endpoint_id", c.Endpoint.ID, "delivery_id", c.Delivery.ID, "error_type", fmt.Sprintf("%T", err))
	}
}

// loadSecrets returns the current secret, and the previous secret while its
// time is in the future.
func (s *Deliver) loadSecrets(ctx context.Context, c domain.ClaimedDelivery, now time.Time) ([]string, error) {
	cur, err := s.d.Secrets.Get(ctx, c.Endpoint.ID, domain.SlotCurrent)
	if err != nil {
		return nil, err
	}
	out := []string{cur}
	if exp := c.Endpoint.PreviousSecretExpiresAt; exp != nil && exp.After(now) {
		prev, err := s.d.Secrets.Get(ctx, c.Endpoint.ID, domain.SlotPrevious)
		switch {
		case err == nil:
			out = append(out, prev)
		case errors.Is(err, webhookendpoints.ErrNotFound) || errors.Is(err, webhookendpoints.ErrUnreadable):
			// The grace secret is gone. The current secret signs alone.
		default:
			return nil, err
		}
	}
	return out, nil
}

// release gives the delivery back, as if the claim did not happen. It writes
// no attempt, and it changes no counter and no endpoint.
func (s *Deliver) release(ctx context.Context, c domain.ClaimedDelivery) {
	if _, err := s.d.Repo.ReleaseLease(ctx, c, s.d.Now()); err != nil {
		s.d.Log.ErrorContext(ctx, "the lease of a webhook delivery is not released",
			"endpoint_id", c.Endpoint.ID, "delivery_id", c.Delivery.ID, "error_type", fmt.Sprintf("%T", err))
	}
}

// finish writes the attempt and the result in one transaction.
func (s *Deliver) finish(ctx context.Context, c domain.ClaimedDelivery, resp webhooksender.Response, started time.Time, elapsed time.Duration) error {
	now := s.d.Now().UTC().Truncate(time.Microsecond)
	res := resp.Result
	r := s.d.Policy.Resolve(res, c.Delivery.WindowStartedAt, c.Delivery.WindowAttempts, now, s.d.Rand)
	var statusCode *int
	if resp.StatusCode != 0 {
		sc := resp.StatusCode
		statusCode = &sc
	}
	attempt := domain.WebhookAttempt{
		DeliveryID: c.Delivery.ID, Number: c.Delivery.AttemptCount, StartedAt: started,
		DurationMs: int(elapsed.Milliseconds()), StatusCode: statusCode, Trigger: c.Trigger,
	}
	if res.Outcome == webhook.Gone {
		kind := webhook.KindHTTPStatus
		attempt.ErrorKind = &kind
	} else if res.ErrorKind != "" {
		kind := res.ErrorKind
		attempt.ErrorKind = &kind
	}

	var applied bool
	var disableReason string
	var deadened int
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.d.Repo.InsertAttempt(ctx, attempt); err != nil {
			return err
		}
		var err error
		if applied, err = s.d.Repo.WriteResult(ctx, c, r, statusCode, now); err != nil || !applied {
			return err
		}
		reason := r.DisableEndpoint
		switch {
		case r.ClearFailing:
			if err := s.d.Repo.ClearFailing(ctx, c.Endpoint.ID); err != nil {
				return err
			}
		case r.MarkFailing:
			since, err := s.d.Repo.MarkFailing(ctx, c.Endpoint.ID, now)
			if err != nil {
				return err
			}
			if s.d.Policy.ShouldDisable(since, now) {
				reason = domain.DisabledByFailing
			}
		}
		if reason == "" {
			return nil
		}
		changed, err := s.d.Repo.DisableEndpoint(ctx, c.Endpoint.ID, reason, now)
		if err != nil || !changed {
			return err
		}
		if deadened, err = s.d.Repo.DeadenOpen(ctx, c.Endpoint.ID, now); err != nil {
			return err
		}
		disableReason = reason
		return s.recordDisable(ctx, c.Endpoint.ID, reason, deadened, now)
	}, transaction.Name("write_webhook_attempt"))
	if err != nil {
		return err
	}

	outcome := string(res.Outcome)
	kind := res.ErrorKind
	if res.Outcome == webhook.Gone {
		kind = webhook.KindHTTPStatus
	}
	s.d.Metrics.attempt(ctx, outcome, kind, elapsed)
	if res.Outcome != webhook.Success {
		s.d.Log.InfoContext(ctx, "a webhook attempt failed", "endpoint_id", c.Endpoint.ID, "delivery_id", c.Delivery.ID,
			"status_code", resp.StatusCode, "kind", kind, "outcome", outcome)
	}
	if applied && r.Status == domain.DeliveryDead {
		s.d.Metrics.deadDeliveries(ctx, 1, r.ErrorKind)
		s.d.Log.WarnContext(ctx, "a webhook delivery is dead", "endpoint_id", c.Endpoint.ID, "delivery_id", c.Delivery.ID,
			"status_code", resp.StatusCode, "kind", r.ErrorKind)
	}
	if disableReason != "" {
		s.d.Metrics.deadDeliveries(ctx, deadened, domain.ErrorKindEndpointDisabled)
		s.d.Metrics.disable(ctx, disableReason)
		s.d.Log.WarnContext(ctx, "a webhook endpoint is disabled", "endpoint_id", c.Endpoint.ID, "reason", disableReason,
			"dead_deliveries", deadened)
		s.d.Notify()
	}
	return nil
}

// recordDisable writes the audit entry and the event of an automatic disable.
// The context has no principal, so the actor is the service. The entry has no
// URL.
func (s *Deliver) recordDisable(ctx context.Context, endpointID, reason string, deadened int, now time.Time) error {
	entry := audit.Entry{
		Action: ActionEndpointDisable, Result: audit.Success, Summary: "Webhook endpoint disabled by the service", Time: now,
		Target:  &audit.Target{Type: AuditTargetEndpoint, ID: endpointID},
		Details: map[string]any{"endpointId": endpointID, "reason": reason, "deadDeliveries": deadened},
	}
	if err := s.d.Writer.Write(ctx, entry); err != nil {
		return &auditWriteError{err: err}
	}
	if err := s.d.Events.Write(ctx, outbox.Event{
		Type: EventEndpointDisabled, Subject: "webhook-endpoints/" + endpointID,
		Data:  map[string]any{"endpointId": endpointID, "reason": reason},
		Actor: outbox.ServiceActor(s.d.ServiceClientID),
	}); err != nil {
		return &eventWriteError{err: err}
	}
	return nil
}
