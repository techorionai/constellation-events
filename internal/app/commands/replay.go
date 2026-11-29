package commands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/auth"
	"github.com/techorionai/constellation-platform-go/executor"
	"github.com/techorionai/constellation-platform-go/transaction"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// Audit names of the replay operations.
const (
	ActionDeliveryReplay = "events:webhook_delivery:replay"
	// AuditTargetDelivery is the target type of the audit entry of a replay of
	// one delivery.
	AuditTargetDelivery = "webhook_delivery"
)

// ReplayDelivery is the command that replays one delivery.
type ReplayDelivery struct {
	EndpointID string
	DeliveryID string
	Principal  auth.Principal
}

// ReplayDeliveryRange is the command that replays the deliveries of a range.
type ReplayDeliveryRange struct {
	EndpointID string
	From       time.Time
	To         time.Time
	// Statuses are the statuses to replay. An empty list means dead.
	Statuses  []string
	Principal auth.Principal
}

// ReplayDeps are the dependencies of the replay use cases.
type ReplayDeps struct {
	Repo      webhookdeliveries.Repository
	Endpoints webhookendpoints.Repository
	Tx        transaction.Transactor
	Writer    audit.Writer
	// Limiter limits the entries of denied and invalid requests.
	Limiter *RefusedLimiter
	// Notify tells the relays that new rows exist. It runs after the commit.
	Notify func()
	Log    *slog.Logger
	Now    func() time.Time
}

// Replay holds the replay use cases.
type Replay struct {
	d       ReplayDeps
	dropped metric.Int64Counter
}

// NewReplay makes the replay use cases.
func NewReplay(d ReplayDeps) (*Replay, error) {
	if d.Repo == nil || d.Endpoints == nil || d.Tx == nil || d.Writer == nil || d.Limiter == nil {
		return nil, errors.New("make the replay use cases: the stores, the transactor, the writer, and the limiter are required")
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
	dropped, err := otel.Meter("events").Int64Counter("constellation.events.audit.refused_dropped",
		metric.WithUnit("{entry}"),
		metric.WithDescription("Audit entries of refused registrations that the limit of each principal dropped."))
	if err != nil {
		return nil, fmt.Errorf("make the dropped counter: %w", err)
	}
	return &Replay{d: d, dropped: dropped}, nil
}

// One returns the use case that replays one delivery.
func (s *Replay) One() executor.ExecutorWithReturn[ReplayDelivery, domain.DeliveryView] {
	return executor.FuncWithReturn[ReplayDelivery, domain.DeliveryView](s.replayOne)
}

// Range returns the use case that replays a range. The result is the count of
// the deliveries that it set to pending.
func (s *Replay) Range() executor.ExecutorWithReturn[ReplayDeliveryRange, int] {
	return executor.FuncWithReturn[ReplayDeliveryRange, int](s.replayRange)
}

func (s *Replay) replayOne(ctx context.Context, c ReplayDelivery) (domain.DeliveryView, error) {
	var out domain.DeliveryView
	now := s.d.Now()
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.d.Repo.LockEndpointShared(ctx, c.EndpointID); err != nil {
			return err
		}
		v, err := s.d.Repo.ReplayOne(ctx, c.EndpointID, c.DeliveryID, now)
		if err != nil {
			return err
		}
		out = v
		if err := s.d.Writer.Write(ctx, audit.Entry{
			Action: ActionDeliveryReplay, Result: audit.Success, Summary: "Webhook delivery replayed", Time: now,
			Target:  &audit.Target{Type: AuditTargetDelivery, ID: c.DeliveryID},
			Details: map[string]any{"endpointId": c.EndpointID, "deliveryId": c.DeliveryID},
		}); err != nil {
			return &auditWriteError{err: err}
		}
		s.d.Tx.AfterCommit(ctx, func(context.Context) { s.d.Notify() })
		return nil
	}, transaction.Name("replay_webhook_delivery"))
	if err != nil {
		return domain.DeliveryView{}, s.failure(ctx, err)
	}
	return out, nil
}

func (s *Replay) replayRange(ctx context.Context, c ReplayDeliveryRange) (int, error) {
	if _, err := s.d.Endpoints.Get(ctx, c.EndpointID); err != nil {
		return 0, s.failure(ctx, mapEndpointStoreError(err))
	}
	var errs []domain.FieldError
	if fe := domain.CheckReplayRange(c.From, c.To); fe != nil {
		errs = append(errs, *fe)
	}
	statuses, fe := domain.ReplayStatuses(c.Statuses)
	if fe != nil {
		errs = append(errs, *fe)
	}
	if len(errs) > 0 {
		return 0, s.invalid(ctx, c.Principal, c.EndpointID, errs)
	}
	var count int
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.d.Repo.LockEndpointShared(ctx, c.EndpointID); err != nil {
			return err
		}
		n, err := s.d.Repo.ReplayRange(ctx, c.EndpointID, c.From, c.To, statuses, domain.MaxReplayRange, s.d.Now())
		if err != nil {
			return err
		}
		count = n
		if err := s.d.Writer.Write(ctx, audit.Entry{
			Action: ActionDeliveryReplay, Result: audit.Success, Summary: "Webhook deliveries replayed", Time: s.d.Now(),
			Target: &audit.Target{Type: AuditTargetEndpoint, ID: c.EndpointID},
			Details: map[string]any{
				"endpointId": c.EndpointID, "from": c.From.UTC().Format(time.RFC3339Nano), "to": c.To.UTC().Format(time.RFC3339Nano),
				"statuses": statuses, "count": n,
			},
		}); err != nil {
			return &auditWriteError{err: err}
		}
		s.d.Tx.AfterCommit(ctx, func(context.Context) { s.d.Notify() })
		return nil
	}, transaction.Name("replay_webhook_delivery_range"))
	if errors.Is(err, webhookdeliveries.ErrRangeTooLarge) {
		return 0, s.invalid(ctx, c.Principal, c.EndpointID, []domain.FieldError{{
			Code: domain.CodeReplayRangeTooBig, Message: fmt.Sprintf("The range has more than %d deliveries.", domain.MaxReplayRange),
		}})
	}
	if err != nil {
		return 0, s.failure(ctx, err)
	}
	return count, nil
}

// mapEndpointStoreError maps the not found error of the endpoint store to the
// error of the delivery store.
func mapEndpointStoreError(err error) error {
	if errors.Is(err, webhookendpoints.ErrNotFound) {
		return webhookdeliveries.ErrEndpointNotFound
	}
	return err
}

// failure maps an error of the stores or of the writers. It never has the text
// of an error of the writer, because the text can have data of the entry.
func (s *Replay) failure(ctx context.Context, err error) error {
	var aw *auditWriteError
	switch {
	case errors.Is(err, webhookdeliveries.ErrEndpointNotFound):
		return apperrors.NewNotFound(CodeEndpointNotFound, "The webhook endpoint does not exist.")
	case errors.Is(err, webhookdeliveries.ErrNotFound):
		return apperrors.NewNotFound(domain.CodeDeliveryNotFound, "The webhook delivery does not exist.")
	case errors.Is(err, webhookdeliveries.ErrEndpointDisabled):
		return apperrors.NewConflict(domain.CodeEndpointDisabled, "The webhook endpoint is disabled.")
	case errors.Is(err, webhookdeliveries.ErrInProgress):
		return apperrors.NewConflict(domain.CodeDeliveryInProgress, "The webhook delivery is pending or sending.")
	case errors.As(err, &aw):
		if name, rule := auditRuleError(aw.err); rule {
			s.d.Log.ErrorContext(ctx, "the audit entry of a replay is not valid", "error_type", name)
			return fmt.Errorf("write the audit entry: %s", name)
		}
		s.d.Log.ErrorContext(ctx, "the audit entry of a replay is not stored", "error_type", "database")
		return apperrors.NewUnavailable()
	case errors.Is(err, webhookdeliveries.ErrUnavailable) || errors.Is(err, webhookendpoints.ErrUnavailable) || s.d.Repo.Unavailable(err):
		return apperrors.NewUnavailable()
	}
	s.d.Log.ErrorContext(ctx, "a replay failed", "error_type", fmt.Sprintf("%T", err))
	return errors.New("replay failed")
}

// invalid writes the audit entry of a request that is not valid and returns the
// 422 error. The entry has the error code and the pointers of the fields. It
// has no value of the request.
func (s *Replay) invalid(ctx context.Context, p auth.Principal, endpointID string, errs []domain.FieldError) error {
	pointers := make([]string, 0, len(errs))
	for _, e := range errs {
		if e.Field != "" {
			pointers = append(pointers, e.Field)
		}
	}
	s.refuse(ctx, p, audit.Invalid, ActionDeliveryReplay, AuditTargetEndpoint, endpointID, errs[0].Code, pointers)
	return &apperrors.ValidationError{Code: errs[0].Code, Fields: fieldErrors(errs)}
}

// AuditDenied writes the audit entry of a replay request that the scope check
// denies. The server calls it before it sends the 403. targetType and targetID
// name the delivery for a single replay and the endpoint for a range replay.
func (s *Replay) AuditDenied(ctx context.Context, p auth.Principal, targetType, targetID string) {
	s.refuse(ctx, p, audit.Denied, ActionDeliveryReplay, targetType, targetID, CodeForbidden, nil)
}

// refuse writes the audit entry of a refused request in a short transaction of
// its own. A request over the limit of its principal writes no entry. A failed
// write gives an error log record, and the response does not change.
func (s *Replay) refuse(ctx context.Context, p auth.Principal, result audit.Result, action, targetType, targetID, code string, pointers []string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), RefusedWriteTimeout)
	defer cancel()
	if allowed, first := s.d.Limiter.Admit(p.ID); !allowed {
		s.dropped.Add(ctx, 1)
		if first {
			s.d.Log.WarnContext(ctx, "the audit entries of refused replay requests are over the limit and are dropped",
				"principal_id", p.ID, "action", action, "result", string(result))
		}
		return
	}
	entry := audit.Entry{Action: action, Result: result, Time: s.d.Now(), Summary: "Webhook replay request refused"}
	if result == audit.Denied {
		entry.Summary = "Webhook replay request denied"
	}
	details := map[string]any{"code": code}
	if len(pointers) > 0 {
		details["fields"] = pointers
	}
	if domain.ValidResourceID(targetID) {
		entry.Target = &audit.Target{Type: targetType, ID: targetID}
	} else {
		details["targetValid"] = false
	}
	entry.Details = details
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.d.Writer.Write(ctx, entry); err != nil {
			return err
		}
		s.d.Tx.AfterCommit(ctx, func(context.Context) { s.d.Notify() })
		return nil
	}, transaction.Name("audit_refused_webhook_replay"))
	if err != nil {
		name, rule := auditRuleError(err)
		if !rule {
			name = "database"
		}
		s.d.Log.ErrorContext(ctx, "the audit entry of a refused replay request is not written", "error_type", name, "result", string(result))
	}
}
