package commands

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/auth"
	"github.com/techorionai/constellation-platform-go/executor"
	"github.com/techorionai/constellation-platform-go/outbox"
	"github.com/techorionai/constellation-platform-go/transaction"
	"github.com/techorionai/constellation-platform-go/webhook"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// Audit actions of the webhook endpoint operations.
const (
	ActionEndpointCreate       = "events:webhook_endpoint:create"
	ActionEndpointUpdate       = "events:webhook_endpoint:update"
	ActionEndpointDelete       = "events:webhook_endpoint:delete"
	ActionEndpointEnable       = "events:webhook_endpoint:enable"
	ActionEndpointDisable      = "events:webhook_endpoint:disable"
	ActionEndpointRotateSecret = "events:webhook_endpoint:rotate_secret" //nolint:gosec // An action name, not a credential.
	// AuditTargetEndpoint is the target type of the audit entries of an endpoint.
	AuditTargetEndpoint = "webhook_endpoint"
)

// Event types that the endpoint operations publish.
const (
	EventEndpointCreated       = "events.webhook_endpoint.created"
	EventEndpointUpdated       = "events.webhook_endpoint.updated"
	EventEndpointDeleted       = "events.webhook_endpoint.deleted"
	EventEndpointEnabled       = "events.webhook_endpoint.enabled"
	EventEndpointDisabled      = "events.webhook_endpoint.disabled"
	EventEndpointSecretRotated = "events.webhook_endpoint.secret_rotated" //nolint:gosec // An event type, not a credential.
)

// CodeEndpointNotFound is the code of the 404 error of an endpoint.
const CodeEndpointNotFound = "webhook_endpoint_not_found"

// Patch is a field of an update request. Set is true if the body has the
// field. Null is true if the value of the field is null.
type Patch[T any] struct {
	Set   bool
	Null  bool
	Value T
}

// CreateWebhookEndpoint is the command that creates an endpoint.
type CreateWebhookEndpoint struct {
	URL         string
	Description *string
	EventTypes  []string
	Filter      *string
	Principal   auth.Principal
}

// WebhookEndpointWithSecret is the result of a create or a rotation. Secret is
// the only copy of the plain secret that the service gives.
type WebhookEndpointWithSecret struct {
	Endpoint domain.WebhookEndpoint
	Secret   string
}

// UpdateWebhookEndpoint is the command that changes an endpoint.
type UpdateWebhookEndpoint struct {
	ID          string
	URL         Patch[string]
	Description Patch[string]
	EventTypes  Patch[[]string]
	Filter      Patch[string]
	Principal   auth.Principal
}

// EndpointRef is the command of the operations that need an endpoint ID only:
// delete, enable, disable, and rotate.
type EndpointRef struct {
	ID        string
	Principal auth.Principal
}

// OpenDeliveries sets the open deliveries of an endpoint to dead.
type OpenDeliveries interface {
	// DeadenOpen sets the pending and sending deliveries of the endpoint to
	// dead, with the kind endpoint_disabled. It returns the count.
	DeadenOpen(ctx context.Context, endpointID string, now time.Time) (int, error)
}

// WebhookEndpointsDeps are the dependencies of the endpoint use cases.
type WebhookEndpointsDeps struct {
	Repo    webhookendpoints.Repository
	Secrets webhookendpoints.Secrets
	Tx      transaction.Transactor
	Writer  audit.Writer
	Events  outbox.Writer
	Rules   *domain.EndpointRules
	// Deliveries stops the open deliveries of an endpoint that an admin
	// disables. A nil value means no delivery store.
	Deliveries OpenDeliveries
	// Limiter limits the entries of denied and invalid requests.
	Limiter *RefusedLimiter
	// MaxEndpoints is the largest number of endpoints.
	MaxEndpoints int
	// SecretGrace is the validity of the previous secret after a rotation.
	SecretGrace time.Duration
	// Notify tells the relays that new rows exist. It runs after the commit.
	Notify func()
	Log    *slog.Logger
	Now    func() time.Time
	// NewSecret makes a secret. A nil value means webhook.GenerateSecret.
	NewSecret func() string
	// NewID makes an endpoint ID. A nil value makes a random UUID.
	NewID func() string
}

// WebhookEndpoints holds the use cases of the endpoint operations.
type WebhookEndpoints struct {
	d       WebhookEndpointsDeps
	dropped metric.Int64Counter
}

// NewWebhookEndpoints makes the use cases.
func NewWebhookEndpoints(d WebhookEndpointsDeps) (*WebhookEndpoints, error) {
	if d.Repo == nil || d.Secrets == nil || d.Tx == nil || d.Writer == nil || d.Events == nil || d.Rules == nil || d.Limiter == nil {
		return nil, errors.New("make the endpoint use cases: the stores, the transactor, the writers, the rules, and the limiter are required")
	}
	if d.MaxEndpoints < 1 {
		return nil, errors.New("make the endpoint use cases: the maximum of endpoints must be 1 or more")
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
	if d.NewSecret == nil {
		d.NewSecret = webhook.GenerateSecret
	}
	if d.NewID == nil {
		d.NewID = newUUID
	}
	dropped, err := otel.Meter("events").Int64Counter("constellation.events.audit.refused_dropped",
		metric.WithUnit("{entry}"),
		metric.WithDescription("Audit entries of refused registrations that the limit of each principal dropped."))
	if err != nil {
		return nil, fmt.Errorf("make the dropped counter: %w", err)
	}
	return &WebhookEndpoints{d: d, dropped: dropped}, nil
}

func newUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // The system random source does not fail.
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// Create returns the create use case.
func (s *WebhookEndpoints) Create() executor.ExecutorWithReturn[CreateWebhookEndpoint, WebhookEndpointWithSecret] {
	return executor.FuncWithReturn[CreateWebhookEndpoint, WebhookEndpointWithSecret](s.create)
}

// Update returns the update use case.
func (s *WebhookEndpoints) Update() executor.ExecutorWithReturn[UpdateWebhookEndpoint, domain.WebhookEndpoint] {
	return executor.FuncWithReturn[UpdateWebhookEndpoint, domain.WebhookEndpoint](s.update)
}

// Delete returns the delete use case.
func (s *WebhookEndpoints) Delete() executor.ExecutorWithReturn[EndpointRef, struct{}] {
	return executor.FuncWithReturn[EndpointRef, struct{}](s.delete)
}

// Enable returns the enable use case.
func (s *WebhookEndpoints) Enable() executor.ExecutorWithReturn[EndpointRef, domain.WebhookEndpoint] {
	return executor.FuncWithReturn[EndpointRef, domain.WebhookEndpoint](func(ctx context.Context, c EndpointRef) (domain.WebhookEndpoint, error) {
		return s.setEnabled(ctx, c, true)
	})
}

// Disable returns the disable use case.
func (s *WebhookEndpoints) Disable() executor.ExecutorWithReturn[EndpointRef, domain.WebhookEndpoint] {
	return executor.FuncWithReturn[EndpointRef, domain.WebhookEndpoint](func(ctx context.Context, c EndpointRef) (domain.WebhookEndpoint, error) {
		return s.setEnabled(ctx, c, false)
	})
}

// RotateSecret returns the rotation use case.
func (s *WebhookEndpoints) RotateSecret() executor.ExecutorWithReturn[EndpointRef, WebhookEndpointWithSecret] {
	return executor.FuncWithReturn[EndpointRef, WebhookEndpointWithSecret](s.rotate)
}

func notFound() error {
	return apperrors.NewNotFound(CodeEndpointNotFound, "The webhook endpoint does not exist.")
}

// fieldErrors maps the domain errors.
func fieldErrors(errs []domain.FieldError) []apperrors.FieldError {
	out := make([]apperrors.FieldError, 0, len(errs))
	for _, e := range errs {
		out = append(out, apperrors.FieldError{Field: e.Field, Code: e.Code, Message: e.Message})
	}
	return out
}

// checkTypes checks the shape of the list and the catalog. It returns the field
// errors.
func (s *WebhookEndpoints) checkTypes(ctx context.Context, types []string) ([]domain.FieldError, error) {
	errs := s.d.Rules.CheckEventTypes(types)
	if len(errs) > 0 {
		return errs, nil
	}
	unknown, err := s.d.Repo.UnknownTypes(ctx, types)
	if err != nil {
		return nil, err
	}
	if len(unknown) == 0 {
		return nil, nil
	}
	bad := make(map[string]struct{}, len(unknown))
	for _, u := range unknown {
		bad[u] = struct{}{}
	}
	for i, t := range types {
		if _, ok := bad[t]; ok {
			errs = append(errs, domain.FieldError{Field: fmt.Sprintf("/eventTypes/%d", i), Code: domain.CodeUnknownEventType,
				Message: "The event type is not in the catalog, or the catalog marks it as removed."})
		}
	}
	return errs, nil
}

func (s *WebhookEndpoints) create(ctx context.Context, c CreateWebhookEndpoint) (WebhookEndpointWithSecret, error) {
	var errs []domain.FieldError
	if fe := s.d.Rules.CheckURL(c.URL); fe != nil {
		errs = append(errs, *fe)
	}
	if c.Description != nil {
		if fe := s.d.Rules.CheckDescription(*c.Description); fe != nil {
			errs = append(errs, *fe)
		}
	}
	typeErrs, err := s.checkTypes(ctx, c.EventTypes)
	if err != nil {
		return WebhookEndpointWithSecret{}, s.failure(ctx, err)
	}
	errs = append(errs, typeErrs...)
	if c.Filter != nil {
		if fe := s.d.Rules.CheckFilter(*c.Filter); fe != nil {
			errs = append(errs, *fe)
		}
	}
	if len(errs) > 0 {
		return WebhookEndpointWithSecret{}, s.invalid(ctx, c.Principal, ActionEndpointCreate, "", errs)
	}

	now := s.d.Now().UTC().Truncate(time.Microsecond)
	e := domain.WebhookEndpoint{
		ID: s.d.NewID(), URL: c.URL, Description: c.Description, EventTypes: slices.Clone(c.EventTypes), Filter: c.Filter,
		Enabled: true, Revision: 1, CreatedAt: now, CreatedBy: c.Principal.ID, UpdatedAt: now,
	}
	secret := s.d.NewSecret()
	err = s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.d.Repo.Insert(ctx, e, s.d.MaxEndpoints); err != nil {
			return err
		}
		if err := s.d.Secrets.Put(ctx, e.ID, domain.SlotCurrent, secret); err != nil {
			return err
		}
		return s.record(ctx, c.Principal, ActionEndpointCreate, "Webhook endpoint created", e,
			map[string]any{"endpointId": e.ID, "eventTypes": e.EventTypes, "url": domain.SafeURL(e.URL)},
			EventEndpointCreated, map[string]any{"endpointId": e.ID})
	}, transaction.Name("create_webhook_endpoint"))
	switch {
	case errors.Is(err, webhookendpoints.ErrLimitExceeded):
		return WebhookEndpointWithSecret{}, s.invalid(ctx, c.Principal, ActionEndpointCreate, "", []domain.FieldError{{
			Code: domain.CodeLimitExceeded, Message: fmt.Sprintf("The service has the maximum of %d webhook endpoints.", s.d.MaxEndpoints),
		}})
	case err != nil:
		return WebhookEndpointWithSecret{}, s.failure(ctx, err)
	}
	return WebhookEndpointWithSecret{Endpoint: e, Secret: secret}, nil
}

func (s *WebhookEndpoints) update(ctx context.Context, c UpdateWebhookEndpoint) (domain.WebhookEndpoint, error) {
	if _, err := s.d.Repo.Get(ctx, c.ID); err != nil {
		return domain.WebhookEndpoint{}, s.failure(ctx, err)
	}
	var errs []domain.FieldError
	null := func(field string) domain.FieldError {
		return domain.FieldError{Field: field, Code: domain.CodeValidationFailed, Message: "The field cannot be null."}
	}
	if c.URL.Set {
		if c.URL.Null {
			errs = append(errs, null("/url"))
		} else if fe := s.d.Rules.CheckURL(c.URL.Value); fe != nil {
			errs = append(errs, *fe)
		}
	}
	if c.Description.Set && !c.Description.Null {
		if fe := s.d.Rules.CheckDescription(c.Description.Value); fe != nil {
			errs = append(errs, *fe)
		}
	}
	if c.EventTypes.Set {
		if c.EventTypes.Null {
			errs = append(errs, null("/eventTypes"))
		} else {
			typeErrs, err := s.checkTypes(ctx, c.EventTypes.Value)
			if err != nil {
				return domain.WebhookEndpoint{}, s.failure(ctx, err)
			}
			errs = append(errs, typeErrs...)
		}
	}
	if c.Filter.Set && !c.Filter.Null {
		if fe := s.d.Rules.CheckFilter(c.Filter.Value); fe != nil {
			errs = append(errs, *fe)
		}
	}
	if len(errs) > 0 {
		return domain.WebhookEndpoint{}, s.invalid(ctx, c.Principal, ActionEndpointUpdate, c.ID, errs)
	}

	var out domain.WebhookEndpoint
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		cur, err := s.d.Repo.GetForUpdate(ctx, c.ID)
		if err != nil {
			return err
		}
		next, changed := applyPatch(cur, c)
		if len(changed) == 0 {
			out = cur
			return nil
		}
		next.UpdatedAt = s.d.Now().UTC().Truncate(time.Microsecond)
		if out, err = s.d.Repo.Update(ctx, next); err != nil {
			return err
		}
		details := map[string]any{"endpointId": out.ID, "changedFields": changed}
		if slices.Contains(changed, "url") {
			details["url"] = domain.SafeURL(out.URL)
		}
		if slices.Contains(changed, "eventTypes") {
			details["eventTypes"] = out.EventTypes
		}
		return s.record(ctx, c.Principal, ActionEndpointUpdate, "Webhook endpoint changed", out, details,
			EventEndpointUpdated, map[string]any{"endpointId": out.ID, "changedFields": changed})
	}, transaction.Name("update_webhook_endpoint"))
	if err != nil {
		return domain.WebhookEndpoint{}, s.failure(ctx, err)
	}
	return out, nil
}

// applyPatch returns the endpoint with the changes of the command and the names
// of the fields that changed, in the order url, description, eventTypes,
// filter.
func applyPatch(cur domain.WebhookEndpoint, c UpdateWebhookEndpoint) (domain.WebhookEndpoint, []string) {
	next := cur
	changed := []string{}
	if c.URL.Set && c.URL.Value != cur.URL {
		next.URL = c.URL.Value
		changed = append(changed, "url")
	}
	if c.Description.Set {
		switch {
		case c.Description.Null && cur.Description != nil:
			next.Description = nil
			changed = append(changed, "description")
		case !c.Description.Null && (cur.Description == nil || *cur.Description != c.Description.Value):
			v := c.Description.Value
			next.Description = &v
			changed = append(changed, "description")
		}
	}
	if c.EventTypes.Set && !sameSet(c.EventTypes.Value, cur.EventTypes) {
		next.EventTypes = slices.Clone(c.EventTypes.Value)
		changed = append(changed, "eventTypes")
	}
	if c.Filter.Set {
		switch {
		case c.Filter.Null && cur.Filter != nil:
			next.Filter = nil
			changed = append(changed, "filter")
		case !c.Filter.Null && (cur.Filter == nil || *cur.Filter != c.Filter.Value):
			v := c.Filter.Value
			next.Filter = &v
			changed = append(changed, "filter")
		}
	}
	return next, changed
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

func (s *WebhookEndpoints) delete(ctx context.Context, c EndpointRef) (struct{}, error) {
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		cur, err := s.d.Repo.GetForUpdate(ctx, c.ID)
		if err != nil {
			return err
		}
		if err := s.d.Repo.Delete(ctx, c.ID); err != nil {
			return err
		}
		for _, slot := range []string{domain.SlotCurrent, domain.SlotPrevious} {
			if err := s.d.Secrets.Delete(ctx, c.ID, slot); err != nil {
				return err
			}
		}
		return s.record(ctx, c.Principal, ActionEndpointDelete, "Webhook endpoint deleted", cur,
			map[string]any{"endpointId": cur.ID, "eventTypes": cur.EventTypes, "url": domain.SafeURL(cur.URL)},
			EventEndpointDeleted, map[string]any{"endpointId": cur.ID})
	}, transaction.Name("delete_webhook_endpoint"))
	if err != nil {
		return struct{}{}, s.failure(ctx, err)
	}
	return struct{}{}, nil
}

func (s *WebhookEndpoints) setEnabled(ctx context.Context, c EndpointRef, enable bool) (domain.WebhookEndpoint, error) {
	var out domain.WebhookEndpoint
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		cur, err := s.d.Repo.GetForUpdate(ctx, c.ID)
		if err != nil {
			return err
		}
		if cur.Enabled == enable {
			out = cur
			return nil
		}
		next := cur
		next.UpdatedAt = s.d.Now().UTC().Truncate(time.Microsecond)
		details := map[string]any{"endpointId": cur.ID}
		action, summary, eventType, data := ActionEndpointEnable, "Webhook endpoint enabled", EventEndpointEnabled, map[string]any{"endpointId": cur.ID}
		if enable {
			next.Enabled, next.DisabledReason, next.DisabledAt, next.FailingSince = true, nil, nil, nil
		} else {
			reason, at := domain.DisabledByAdmin, next.UpdatedAt
			next.Enabled, next.DisabledReason, next.DisabledAt = false, &reason, &at
			details["reason"] = reason
			if s.d.Deliveries != nil {
				n, err := s.d.Deliveries.DeadenOpen(ctx, cur.ID, next.UpdatedAt)
				if err != nil {
					return err
				}
				details["deadDeliveries"] = n
			}
			action, summary, eventType = ActionEndpointDisable, "Webhook endpoint disabled", EventEndpointDisabled
			data = map[string]any{"endpointId": cur.ID, "reason": reason}
		}
		if out, err = s.d.Repo.Update(ctx, next); err != nil {
			return err
		}
		return s.record(ctx, c.Principal, action, summary, out, details, eventType, data)
	}, transaction.Name("set_webhook_endpoint_enabled"))
	if err != nil {
		return domain.WebhookEndpoint{}, s.failure(ctx, err)
	}
	return out, nil
}

func (s *WebhookEndpoints) rotate(ctx context.Context, c EndpointRef) (WebhookEndpointWithSecret, error) {
	secret := s.d.NewSecret()
	var out domain.WebhookEndpoint
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		cur, err := s.d.Repo.GetForUpdate(ctx, c.ID)
		if err != nil {
			return err
		}
		next := cur
		now := s.d.Now().UTC().Truncate(time.Microsecond)
		next.UpdatedAt, next.SecretRotatedAt = now, &now
		old, err := s.d.Secrets.Get(ctx, c.ID, domain.SlotCurrent)
		switch {
		case err != nil && !errors.Is(err, webhookendpoints.ErrNotFound) && !errors.Is(err, webhookendpoints.ErrUnreadable):
			return err
		case err != nil:
			if errors.Is(err, webhookendpoints.ErrUnreadable) {
				// The secret cannot be opened, for example after the removal of an
				// old master key. The rotation skips the previous slot. The log has
				// no secret and no text of the error.
				s.d.Log.WarnContext(ctx, "webhook endpoint secret cannot be opened, the rotation skips the previous secret", "endpointId", c.ID)
			}
			if err := s.d.Secrets.Delete(ctx, c.ID, domain.SlotPrevious); err != nil {
				return err
			}
			next.PreviousSecretExpiresAt = nil
		case err == nil && s.d.SecretGrace > 0:
			if err := s.d.Secrets.Put(ctx, c.ID, domain.SlotPrevious, old); err != nil {
				return err
			}
			exp := now.Add(s.d.SecretGrace)
			next.PreviousSecretExpiresAt = &exp
		default:
			if err := s.d.Secrets.Delete(ctx, c.ID, domain.SlotPrevious); err != nil {
				return err
			}
			next.PreviousSecretExpiresAt = nil
		}
		if err := s.d.Secrets.Put(ctx, c.ID, domain.SlotCurrent, secret); err != nil {
			return err
		}
		if out, err = s.d.Repo.Update(ctx, next); err != nil {
			return err
		}
		return s.record(ctx, c.Principal, ActionEndpointRotateSecret, "Webhook endpoint secret rotated", out,
			map[string]any{"endpointId": out.ID}, EventEndpointSecretRotated, map[string]any{"endpointId": out.ID})
	}, transaction.Name("rotate_webhook_endpoint_secret"))
	if err != nil {
		return WebhookEndpointWithSecret{}, s.failure(ctx, err)
	}
	return WebhookEndpointWithSecret{Endpoint: out, Secret: secret}, nil
}

// record writes the audit entry and the event of a change in the transaction
// of the context.
func (s *WebhookEndpoints) record(ctx context.Context, p auth.Principal, action, summary string, e domain.WebhookEndpoint,
	details map[string]any, eventType string, data map[string]any) error {
	entry := audit.Entry{
		Action: action, Result: audit.Success, Summary: summary, Details: details, Time: s.d.Now(),
		Target: &audit.Target{Type: AuditTargetEndpoint, ID: e.ID},
	}
	if err := s.d.Writer.Write(ctx, entry); err != nil {
		return &auditWriteError{err: err}
	}
	if err := s.d.Events.Write(ctx, outbox.Event{
		Type: eventType, Subject: EndpointSubject(e.ID), Data: data, Actor: outbox.ActorFromPrincipal(p),
	}); err != nil {
		return &eventWriteError{err: err}
	}
	s.d.Tx.AfterCommit(ctx, func(context.Context) { s.d.Notify() })
	return nil
}

// eventWriteError marks an error of the event writer.
type eventWriteError struct{ err error }

func (e *eventWriteError) Error() string { return "write the event: " + e.err.Error() }
func (e *eventWriteError) Unwrap() error { return e.err }

// failure maps an error of the stores or of the writers. It never has the text
// of an error of the writers, because the text can have data of the entry.
func (s *WebhookEndpoints) failure(ctx context.Context, err error) error {
	var aw *auditWriteError
	var ew *eventWriteError
	switch {
	case errors.Is(err, webhookendpoints.ErrNotFound):
		return notFound()
	case errors.As(err, &aw):
		if name, rule := auditRuleError(aw.err); rule {
			s.d.Log.ErrorContext(ctx, "the audit entry of an endpoint change is not valid", "error_type", name)
			return fmt.Errorf("write the audit entry: %s", name)
		}
		s.d.Log.ErrorContext(ctx, "the audit entry of an endpoint change is not stored", "error_type", "database")
		return apperrors.NewUnavailable()
	case errors.As(err, &ew):
		if s.d.Repo.Unavailable(ew.err) {
			return apperrors.NewUnavailable()
		}
		s.d.Log.ErrorContext(ctx, "the event of an endpoint change is not stored")
		return errors.New("write the event failed")
	case errors.Is(err, webhookendpoints.ErrUnavailable) || s.d.Repo.Unavailable(err):
		return apperrors.NewUnavailable()
	}
	s.d.Log.ErrorContext(ctx, "an endpoint operation failed", "error_type", fmt.Sprintf("%T", err))
	return errors.New("endpoint operation failed")
}

// invalid writes the audit entry of a request that is not valid and returns the
// 422 error. The entry has the error code and the pointers of the fields. It
// has no value of the request.
func (s *WebhookEndpoints) invalid(ctx context.Context, p auth.Principal, action, targetID string, errs []domain.FieldError) error {
	pointers := make([]string, 0, len(errs))
	for _, e := range errs {
		if e.Field != "" {
			pointers = append(pointers, e.Field)
		}
	}
	s.refuse(ctx, p, audit.Invalid, action, targetID, errs[0].Code, pointers)
	return &apperrors.ValidationError{Code: errs[0].Code, Fields: fieldErrors(errs)}
}

// AuditDenied writes the audit entry of a request that the scope check
// denies. The server calls it before it sends the 403.
func (s *WebhookEndpoints) AuditDenied(ctx context.Context, p auth.Principal, action, targetID string) {
	s.refuse(ctx, p, audit.Denied, action, targetID, CodeForbidden, nil)
}

// refuse writes the audit entry of a refused request in a short transaction of
// its own. A request over the limit of its principal writes no entry. A
// failed write gives an error log record, and the response does not change.
func (s *WebhookEndpoints) refuse(ctx context.Context, p auth.Principal, result audit.Result, action, targetID, code string, pointers []string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), RefusedWriteTimeout)
	defer cancel()
	if allowed, first := s.d.Limiter.Admit(p.ID); !allowed {
		s.dropped.Add(ctx, 1)
		if first {
			s.d.Log.WarnContext(ctx, "the audit entries of refused endpoint requests are over the limit and are dropped",
				"principal_id", p.ID, "action", action, "result", string(result))
		}
		return
	}
	entry := audit.Entry{
		Action: action, Result: result, Time: s.d.Now(),
		Summary: "Webhook endpoint request refused",
	}
	if result == audit.Denied {
		entry.Summary = "Webhook endpoint request denied"
	}
	details := map[string]any{"code": code}
	if len(pointers) > 0 {
		details["fields"] = pointers
	}
	if targetID != "" {
		if domain.ValidResourceID(targetID) {
			entry.Target = &audit.Target{Type: AuditTargetEndpoint, ID: targetID}
		} else {
			details["targetValid"] = false
		}
	}
	entry.Details = details
	err := s.d.Tx.WithinTx(ctx, func(ctx context.Context) error {
		if err := s.d.Writer.Write(ctx, entry); err != nil {
			return err
		}
		s.d.Tx.AfterCommit(ctx, func(context.Context) { s.d.Notify() })
		return nil
	}, transaction.Name("audit_refused_webhook_endpoint"))
	if err != nil {
		name, rule := auditRuleError(err)
		if !rule {
			name = "database"
		}
		s.d.Log.ErrorContext(ctx, "the audit entry of a refused endpoint request is not written", "error_type", name, "result", string(result))
	}
}

// EndpointSubject returns the subject of an event about the webhook endpoint
// with the given ID. The contract gives the form webhook-endpoints/<id>.
func EndpointSubject(id string) string {
	return "webhook-endpoints/" + id
}
