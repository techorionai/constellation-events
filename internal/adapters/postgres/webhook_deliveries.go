package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	clientpg "github.com/techorionai/constellation-platform-go/clients/postgres"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
)

// WebhookDeliveries is the PostgreSQL repository of the webhook messages, the
// deliveries, and the attempts.
type WebhookDeliveries struct {
	pool *pgxpool.Pool
}

var _ webhookdeliveries.Repository = (*WebhookDeliveries)(nil)

// NewWebhookDeliveries makes the repository.
func NewWebhookDeliveries(pool *pgxpool.Pool) *WebhookDeliveries {
	return &WebhookDeliveries{pool: pool}
}

func wrapDelivery(op string, err error) error {
	if err == nil {
		return nil
	}
	if !unavailable(err) {
		return fmt.Errorf("%s: %w", op, err)
	}
	return fmt.Errorf("%s: %w: %w", op, webhookdeliveries.ErrUnavailable, err)
}

// Unavailable tells whether err means that the store cannot serve requests.
func (r *WebhookDeliveries) Unavailable(err error) bool { return unavailable(err) }

// EndpointsForType returns the endpoints that have the type.
func (r *WebhookDeliveries) EndpointsForType(ctx context.Context, eventType string) ([]domain.WebhookEndpoint, error) {
	rows, err := clientpg.Conn(ctx, r.pool).Query(ctx,
		`SELECT `+endpointColumns+` FROM webhook_endpoints WHERE event_types @> ARRAY[$1]::text[] ORDER BY created_at, id`, eventType)
	if err != nil {
		return nil, wrapDelivery("list endpoints of a type", err)
	}
	defer rows.Close()
	var out []domain.WebhookEndpoint
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, wrapDelivery("scan endpoint", err)
		}
		out = append(out, e)
	}
	return out, wrapDelivery("list endpoints of a type", rows.Err())
}

// InsertMessage stores a message and returns the stored ID.
func (r *WebhookDeliveries) InsertMessage(ctx context.Context, m domain.WebhookMessage) (string, error) {
	var id string
	err := clientpg.Conn(ctx, r.pool).QueryRow(ctx, `
		INSERT INTO webhook_messages (id, event_source, event_id, event_type, event_time, payload, received_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (event_source, event_id) DO UPDATE SET event_id = EXCLUDED.event_id
		RETURNING id::text`,
		m.ID, m.EventSource, m.EventID, m.EventType, m.EventTime.UTC().Truncate(time.Microsecond), m.Payload,
		m.ReceivedAt.UTC().Truncate(time.Microsecond)).Scan(&id)
	return id, wrapDelivery("insert message", err)
}

// InsertDelivery stores a delivery.
func (r *WebhookDeliveries) InsertDelivery(ctx context.Context, d domain.WebhookDelivery) error {
	_, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `
		INSERT INTO webhook_deliveries (id, endpoint_id, message_id, status, attempt_count, window_started_at,
			next_attempt_at, last_error_kind, created_at, updated_at, completed_at)
		VALUES ($1, $2, $3, $4, 0, $5, $6, $7, $5, $5, $8)
		ON CONFLICT (endpoint_id, message_id) DO NOTHING`,
		d.ID, d.EndpointID, d.MessageID, d.Status, d.WindowStartedAt.UTC().Truncate(time.Microsecond),
		d.NextAttemptAt, d.LastErrorKind, d.CompletedAt)
	return wrapDelivery("insert delivery", err)
}

const deliveryColumns = `d.id::text, d.endpoint_id::text, d.message_id::text, d.status, d.attempt_count, d.window_attempts,
	d.replay_pending, d.window_started_at, d.next_attempt_at, d.lease_until, d.last_status_code, d.last_error_kind,
	d.created_at, d.updated_at, d.completed_at`

func scanDelivery(row pgx.Row, extra ...any) (domain.WebhookDelivery, error) {
	var d domain.WebhookDelivery
	dest := append([]any{&d.ID, &d.EndpointID, &d.MessageID, &d.Status, &d.AttemptCount, &d.WindowAttempts,
		&d.ReplayPending, &d.WindowStartedAt, &d.NextAttemptAt, &d.LeaseUntil, &d.LastStatusCode, &d.LastErrorKind,
		&d.CreatedAt, &d.UpdatedAt, &d.CompletedAt}, extra...)
	if err := row.Scan(dest...); err != nil {
		return domain.WebhookDelivery{}, err
	}
	d.WindowStartedAt, d.CreatedAt, d.UpdatedAt = d.WindowStartedAt.UTC(), d.CreatedAt.UTC(), d.UpdatedAt.UTC()
	for _, p := range []**time.Time{&d.NextAttemptAt, &d.LeaseUntil, &d.CompletedAt} {
		if *p != nil {
			v := (*p).UTC()
			*p = &v
		}
	}
	return d, nil
}

// Claim takes due deliveries with a lease.
func (r *WebhookDeliveries) Claim(ctx context.Context, now time.Time, limit, perEndpoint int, lease time.Duration) ([]domain.ClaimedDelivery, error) {
	q := clientpg.Conn(ctx, r.pool)
	now = now.UTC().Truncate(time.Microsecond)
	rows, err := q.Query(ctx, `
		SELECT e.id::text FROM webhook_endpoints e
		WHERE e.enabled AND EXISTS (
			SELECT 1 FROM webhook_deliveries d
			WHERE d.endpoint_id = e.id AND ((d.status = 'pending' AND d.next_attempt_at <= $1)
				OR (d.status = 'sending' AND d.lease_until <= $1)))
		ORDER BY e.id
		LIMIT $2
		FOR NO KEY UPDATE OF e SKIP LOCKED`, now, limit)
	if err != nil {
		return nil, wrapDelivery("lock endpoints", err)
	}
	var endpointIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, wrapDelivery("scan endpoint ID", err)
		}
		endpointIDs = append(endpointIDs, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, wrapDelivery("lock endpoints", err)
	}

	leaseUntil := now.Add(lease)
	var claimed []domain.WebhookDelivery
	var triggers []string
	for _, eid := range endpointIDs {
		remaining := limit - len(claimed)
		if remaining <= 0 {
			break
		}
		var open int
		if err := q.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries
			WHERE endpoint_id = $1 AND status = 'sending' AND lease_until > $2`, eid, now).Scan(&open); err != nil {
			return nil, wrapDelivery("count open sends", err)
		}
		room := min(perEndpoint-open, remaining)
		if room <= 0 {
			continue
		}
		crows, err := q.Query(ctx, `
			WITH due AS (
				SELECT id, status AS old_status FROM webhook_deliveries
				WHERE endpoint_id = $1 AND ((status = 'pending' AND next_attempt_at <= $2)
					OR (status = 'sending' AND lease_until <= $2))
				ORDER BY COALESCE(next_attempt_at, lease_until), id
				LIMIT $3
				FOR UPDATE SKIP LOCKED)
			UPDATE webhook_deliveries d SET status = 'sending', attempt_count = d.attempt_count + 1,
				window_attempts = d.window_attempts + 1, lease_until = $4, updated_at = $2
			FROM due WHERE d.id = due.id
			RETURNING `+deliveryColumns+`, due.old_status`, eid, now, room, leaseUntil)
		if err != nil {
			return nil, wrapDelivery("claim deliveries", err)
		}
		for crows.Next() {
			var old string
			d, err := scanDelivery(crows, &old)
			if err != nil {
				crows.Close()
				return nil, wrapDelivery("scan claimed delivery", err)
			}
			trigger := domain.TriggerAuto
			if d.ReplayPending && old == domain.DeliveryPending {
				trigger = domain.TriggerReplay
			}
			claimed = append(claimed, d)
			triggers = append(triggers, trigger)
		}
		crows.Close()
		if err := crows.Err(); err != nil {
			return nil, wrapDelivery("claim deliveries", err)
		}
	}
	if len(claimed) == 0 {
		return nil, nil
	}

	msgIDs := make([]string, 0, len(claimed))
	epIDs := make([]string, 0, len(claimed))
	for _, d := range claimed {
		msgIDs = append(msgIDs, d.MessageID)
		epIDs = append(epIDs, d.EndpointID)
	}
	messages, err := r.messagesByID(ctx, msgIDs)
	if err != nil {
		return nil, err
	}
	endpoints, err := r.endpointsByID(ctx, epIDs)
	if err != nil {
		return nil, err
	}
	out := make([]domain.ClaimedDelivery, 0, len(claimed))
	for i, d := range claimed {
		m, okM := messages[d.MessageID]
		e, okE := endpoints[d.EndpointID]
		if !okM || !okE {
			return nil, fmt.Errorf("claim deliveries: a claimed delivery has no message or no endpoint")
		}
		out = append(out, domain.ClaimedDelivery{Delivery: d, Message: m, Endpoint: e, Trigger: triggers[i]})
	}
	return out, nil
}

func (r *WebhookDeliveries) messagesByID(ctx context.Context, ids []string) (map[string]domain.WebhookMessage, error) {
	rows, err := clientpg.Conn(ctx, r.pool).Query(ctx, `
		SELECT id::text, event_source, event_id, event_type, event_time, payload, received_at
		FROM webhook_messages WHERE id = ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, wrapDelivery("read messages", err)
	}
	defer rows.Close()
	out := map[string]domain.WebhookMessage{}
	for rows.Next() {
		var m domain.WebhookMessage
		if err := rows.Scan(&m.ID, &m.EventSource, &m.EventID, &m.EventType, &m.EventTime, &m.Payload, &m.ReceivedAt); err != nil {
			return nil, wrapDelivery("scan message", err)
		}
		m.EventTime, m.ReceivedAt = m.EventTime.UTC(), m.ReceivedAt.UTC()
		out[m.ID] = m
	}
	return out, wrapDelivery("read messages", rows.Err())
}

func (r *WebhookDeliveries) endpointsByID(ctx context.Context, ids []string) (map[string]domain.WebhookEndpoint, error) {
	rows, err := clientpg.Conn(ctx, r.pool).Query(ctx,
		`SELECT `+endpointColumns+` FROM webhook_endpoints WHERE id = ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, wrapDelivery("read endpoints", err)
	}
	defer rows.Close()
	out := map[string]domain.WebhookEndpoint{}
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, wrapDelivery("scan endpoint", err)
		}
		out[e.ID] = e
	}
	return out, wrapDelivery("read endpoints", rows.Err())
}

// InsertAttempt stores an attempt.
func (r *WebhookDeliveries) InsertAttempt(ctx context.Context, a domain.WebhookAttempt) error {
	_, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `
		INSERT INTO webhook_attempts (delivery_id, number, started_at, duration_ms, status_code, error_kind, trigger)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (delivery_id, number) DO NOTHING`,
		a.DeliveryID, a.Number, a.StartedAt.UTC().Truncate(time.Microsecond), a.DurationMs, a.StatusCode, a.ErrorKind, a.Trigger)
	return wrapDelivery("insert attempt", err)
}

// WriteResult sets the result of an attempt if the claim still holds the
// delivery.
func (r *WebhookDeliveries) WriteResult(ctx context.Context, c domain.ClaimedDelivery, res domain.Resolution, statusCode *int, now time.Time) (bool, error) {
	now = now.UTC().Truncate(time.Microsecond)
	var kind *string
	if res.ErrorKind != "" {
		kind = &res.ErrorKind
	}
	var next *time.Time
	if res.NextAttemptAt != nil {
		v := res.NextAttemptAt.UTC().Truncate(time.Microsecond)
		next = &v
	}
	var completed *time.Time
	if res.Completed {
		completed = &now
	}
	tag, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `
		UPDATE webhook_deliveries SET status = $3, next_attempt_at = $4, lease_until = NULL, last_status_code = $5,
			last_error_kind = $6, replay_pending = false, updated_at = $7, completed_at = $8
		WHERE id = $1 AND status = 'sending' AND attempt_count = $2`,
		c.Delivery.ID, c.Delivery.AttemptCount, res.Status, next, statusCode, kind, now, completed)
	if err != nil {
		return false, wrapDelivery("write result", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ReleaseLease gives the delivery back, as if the claim did not happen.
func (r *WebhookDeliveries) ReleaseLease(ctx context.Context, c domain.ClaimedDelivery, now time.Time) (bool, error) {
	now = now.UTC().Truncate(time.Microsecond)
	tag, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `
		UPDATE webhook_deliveries SET status = 'pending', next_attempt_at = $3, lease_until = NULL,
			attempt_count = attempt_count - 1, window_attempts = window_attempts - 1, replay_pending = $4, updated_at = $3
		WHERE id = $1 AND status = 'sending' AND attempt_count = $2`,
		c.Delivery.ID, c.Delivery.AttemptCount, now, c.Delivery.ReplayPending)
	if err != nil {
		return false, wrapDelivery("release lease", err)
	}
	return tag.RowsAffected() == 1, nil
}

// MarkFailing sets failing_since of an enabled endpoint if it is empty.
func (r *WebhookDeliveries) MarkFailing(ctx context.Context, endpointID string, now time.Time) (*time.Time, error) {
	var since *time.Time
	err := clientpg.Conn(ctx, r.pool).QueryRow(ctx, `
		UPDATE webhook_endpoints SET failing_since = COALESCE(failing_since, $2)
		WHERE id = $1 AND enabled RETURNING failing_since`, endpointID, now.UTC().Truncate(time.Microsecond)).Scan(&since)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, wrapDelivery("mark failing", err)
	}
	if since != nil {
		v := since.UTC()
		since = &v
	}
	return since, nil
}

// ClearFailing clears failing_since.
func (r *WebhookDeliveries) ClearFailing(ctx context.Context, endpointID string) error {
	_, err := clientpg.Conn(ctx, r.pool).Exec(ctx,
		`UPDATE webhook_endpoints SET failing_since = NULL WHERE id = $1 AND failing_since IS NOT NULL`, endpointID)
	return wrapDelivery("clear failing", err)
}

// DisableEndpoint disables the endpoint if it is enabled.
func (r *WebhookDeliveries) DisableEndpoint(ctx context.Context, endpointID, reason string, now time.Time) (bool, error) {
	now = now.UTC().Truncate(time.Microsecond)
	tag, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `
		UPDATE webhook_endpoints SET enabled = false, disabled_reason = $2, disabled_at = $3, updated_at = $3,
			revision = revision + 1
		WHERE id = $1 AND enabled`, endpointID, reason, now)
	if err != nil {
		return false, wrapDelivery("disable endpoint", err)
	}
	return tag.RowsAffected() == 1, nil
}

// DeadenOpen sets the open deliveries of the endpoint to dead.
func (r *WebhookDeliveries) DeadenOpen(ctx context.Context, endpointID string, now time.Time) (int, error) {
	if !domain.ValidResourceID(endpointID) {
		return 0, nil
	}
	tag, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `
		UPDATE webhook_deliveries SET status = 'dead', last_error_kind = $3, next_attempt_at = NULL, lease_until = NULL,
			completed_at = $2, updated_at = $2
		WHERE endpoint_id = $1 AND status IN ('pending', 'sending')`,
		endpointID, now.UTC().Truncate(time.Microsecond), domain.ErrorKindEndpointDisabled)
	if err != nil {
		return 0, wrapDelivery("set open deliveries to dead", err)
	}
	return int(tag.RowsAffected()), nil
}

// OldestDue returns the due time of the oldest due delivery.
func (r *WebhookDeliveries) OldestDue(ctx context.Context, now time.Time) (*time.Time, error) {
	var t *time.Time
	err := clientpg.Conn(ctx, r.pool).QueryRow(ctx, `
		SELECT min(CASE WHEN status = 'pending' THEN next_attempt_at ELSE lease_until END)
		FROM webhook_deliveries
		WHERE (status = 'pending' AND next_attempt_at <= $1) OR (status = 'sending' AND lease_until <= $1)`,
		now.UTC().Truncate(time.Microsecond)).Scan(&t)
	if err != nil {
		return nil, wrapDelivery("read the oldest due delivery", err)
	}
	if t != nil {
		v := t.UTC()
		t = &v
	}
	return t, nil
}

const viewColumns = deliveryColumns + `, m.event_source, m.event_id, m.event_type, m.event_time`

func scanView(row pgx.Row, withPayload bool) (domain.DeliveryView, error) {
	var v domain.DeliveryView
	var payload []byte
	dest := []any{&v.EventSource, &v.EventID, &v.EventType, &v.EventTime}
	if withPayload {
		dest = append(dest, &payload)
	}
	d, err := scanDelivery(row, dest...)
	if err != nil {
		return domain.DeliveryView{}, err
	}
	v.WebhookDelivery = d
	v.EventTime = v.EventTime.UTC()
	v.Payload = payload
	return v, nil
}

// List returns at most limit deliveries of the endpoint after the cursor.
func (r *WebhookDeliveries) List(ctx context.Context, endpointID string, f webhookdeliveries.ListFilter, after *webhookdeliveries.Cursor, limit int) ([]domain.DeliveryView, error) {
	if !domain.ValidResourceID(endpointID) {
		return nil, nil
	}
	var conds []string
	args := []any{endpointID}
	add := func(cond string, v any) {
		args = append(args, v)
		conds = append(conds, strings.ReplaceAll(cond, "?", fmt.Sprintf("$%d", len(args))))
	}
	if f.Status != nil {
		add("d.status = ?", *f.Status)
	}
	if f.From != nil {
		add("d.created_at >= ?", f.From.UTC())
	}
	if f.To != nil {
		add("d.created_at < ?", f.To.UTC())
	}
	if after != nil {
		args = append(args, after.CreatedAt, after.ID)
		conds = append(conds, fmt.Sprintf("(d.created_at, d.id) < ($%d, $%d::uuid)", len(args)-1, len(args)))
	}
	args = append(args, limit)
	where := ""
	if len(conds) > 0 {
		where = " AND " + strings.Join(conds, " AND ")
	}
	rows, err := clientpg.Conn(ctx, r.pool).Query(ctx, `SELECT `+viewColumns+`
		FROM webhook_deliveries d JOIN webhook_messages m ON m.id = d.message_id
		WHERE d.endpoint_id = $1`+where+fmt.Sprintf(`
		ORDER BY d.created_at DESC, d.id DESC LIMIT $%d`, len(args)), args...)
	if err != nil {
		return nil, wrapDelivery("list deliveries", err)
	}
	defer rows.Close()
	var out []domain.DeliveryView
	for rows.Next() {
		v, err := scanView(rows, false)
		if err != nil {
			return nil, wrapDelivery("scan delivery", err)
		}
		out = append(out, v)
	}
	return out, wrapDelivery("list deliveries", rows.Err())
}

// Get returns one delivery with its message and its last attempts.
func (r *WebhookDeliveries) Get(ctx context.Context, endpointID, deliveryID string) (webhookdeliveries.Detail, error) {
	if !domain.ValidResourceID(endpointID) || !domain.ValidResourceID(deliveryID) {
		return webhookdeliveries.Detail{}, webhookdeliveries.ErrNotFound
	}
	q := clientpg.Conn(ctx, r.pool)
	v, err := scanView(q.QueryRow(ctx, `SELECT `+viewColumns+`, m.payload
		FROM webhook_deliveries d JOIN webhook_messages m ON m.id = d.message_id
		WHERE d.id = $1 AND d.endpoint_id = $2`, deliveryID, endpointID), true)
	if errors.Is(err, pgx.ErrNoRows) {
		return webhookdeliveries.Detail{}, webhookdeliveries.ErrNotFound
	}
	if err != nil {
		return webhookdeliveries.Detail{}, wrapDelivery("get delivery", err)
	}
	rows, err := q.Query(ctx, `
		SELECT delivery_id::text, number, started_at, duration_ms, status_code, error_kind, trigger
		FROM webhook_attempts WHERE delivery_id = $1 ORDER BY number DESC LIMIT $2`, deliveryID, domain.MaxAttemptsShown)
	if err != nil {
		return webhookdeliveries.Detail{}, wrapDelivery("read attempts", err)
	}
	defer rows.Close()
	var attempts []domain.WebhookAttempt
	for rows.Next() {
		var a domain.WebhookAttempt
		if err := rows.Scan(&a.DeliveryID, &a.Number, &a.StartedAt, &a.DurationMs, &a.StatusCode, &a.ErrorKind, &a.Trigger); err != nil {
			return webhookdeliveries.Detail{}, wrapDelivery("scan attempt", err)
		}
		a.StartedAt = a.StartedAt.UTC()
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return webhookdeliveries.Detail{}, wrapDelivery("read attempts", err)
	}
	slices.Reverse(attempts)
	return webhookdeliveries.Detail{Delivery: v, Attempts: attempts}, nil
}

// LockEndpointShared locks the row of the endpoint with FOR SHARE.
func (r *WebhookDeliveries) LockEndpointShared(ctx context.Context, endpointID string) error {
	if !domain.ValidResourceID(endpointID) {
		return webhookdeliveries.ErrEndpointNotFound
	}
	var enabled bool
	err := clientpg.Conn(ctx, r.pool).QueryRow(ctx,
		`SELECT enabled FROM webhook_endpoints WHERE id = $1 FOR SHARE`, endpointID).Scan(&enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return webhookdeliveries.ErrEndpointNotFound
	}
	if err != nil {
		return wrapDelivery("lock endpoint", err)
	}
	if !enabled {
		return webhookdeliveries.ErrEndpointDisabled
	}
	return nil
}

// ReplayOne sets one delivery to pending.
func (r *WebhookDeliveries) ReplayOne(ctx context.Context, endpointID, deliveryID string, now time.Time) (domain.DeliveryView, error) {
	if !domain.ValidResourceID(deliveryID) {
		return domain.DeliveryView{}, webhookdeliveries.ErrNotFound
	}
	q := clientpg.Conn(ctx, r.pool)
	var status string
	err := q.QueryRow(ctx, `SELECT status FROM webhook_deliveries WHERE id = $1 AND endpoint_id = $2 FOR UPDATE`,
		deliveryID, endpointID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.DeliveryView{}, webhookdeliveries.ErrNotFound
	}
	if err != nil {
		return domain.DeliveryView{}, wrapDelivery("lock delivery", err)
	}
	if status == domain.DeliveryPending || status == domain.DeliverySending {
		return domain.DeliveryView{}, webhookdeliveries.ErrInProgress
	}
	now = now.UTC().Truncate(time.Microsecond)
	if _, err := q.Exec(ctx, `
		UPDATE webhook_deliveries SET status = 'pending', next_attempt_at = $2, window_started_at = $2,
			window_attempts = 0, replay_pending = true, lease_until = NULL, completed_at = NULL, updated_at = $2
		WHERE id = $1`, deliveryID, now); err != nil {
		return domain.DeliveryView{}, wrapDelivery("replay delivery", err)
	}
	v, err := scanView(q.QueryRow(ctx, `SELECT `+viewColumns+`
		FROM webhook_deliveries d JOIN webhook_messages m ON m.id = d.message_id WHERE d.id = $1`, deliveryID), false)
	if err != nil {
		return domain.DeliveryView{}, wrapDelivery("read delivery", err)
	}
	return v, nil
}

// ReplayRange sets the deliveries of a range to pending.
func (r *WebhookDeliveries) ReplayRange(ctx context.Context, endpointID string, from, to time.Time, statuses []string, maxCount int, now time.Time) (int, error) {
	q := clientpg.Conn(ctx, r.pool)
	var n int
	if err := q.QueryRow(ctx, `
		SELECT count(*) FROM webhook_deliveries
		WHERE endpoint_id = $1 AND created_at >= $2 AND created_at < $3 AND status = ANY($4)`,
		endpointID, from.UTC(), to.UTC(), statuses).Scan(&n); err != nil {
		return 0, wrapDelivery("count deliveries of the range", err)
	}
	if n > maxCount {
		return 0, webhookdeliveries.ErrRangeTooLarge
	}
	now = now.UTC().Truncate(time.Microsecond)
	tag, err := q.Exec(ctx, `
		UPDATE webhook_deliveries SET status = 'pending', next_attempt_at = $5, window_started_at = $5,
			window_attempts = 0, replay_pending = true, lease_until = NULL, completed_at = NULL, updated_at = $5
		WHERE endpoint_id = $1 AND created_at >= $2 AND created_at < $3 AND status = ANY($4)`,
		endpointID, from.UTC(), to.UTC(), statuses, now)
	if err != nil {
		return 0, wrapDelivery("replay deliveries", err)
	}
	if int(tag.RowsAffected()) > maxCount {
		return 0, webhookdeliveries.ErrRangeTooLarge
	}
	return int(tag.RowsAffected()), nil
}
