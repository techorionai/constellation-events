package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	clientpg "github.com/techorionai/constellation-platform-go/clients/postgres"

	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// endpointLockKey is the key of the advisory lock that makes the count and the
// insert of an endpoint one step.
const endpointLockKey int64 = 0x7765626b // "webk"

// WebhookEndpoints is the PostgreSQL repository of the webhook endpoints.
type WebhookEndpoints struct {
	pool *pgxpool.Pool
}

var _ webhookendpoints.Repository = (*WebhookEndpoints)(nil)

// NewWebhookEndpoints makes the repository.
func NewWebhookEndpoints(pool *pgxpool.Pool) *WebhookEndpoints { return &WebhookEndpoints{pool: pool} }

// wrapEndpoint maps an error of the driver.
func wrapEndpoint(op string, err error) error {
	if err == nil {
		return nil
	}
	if !unavailable(err) {
		return fmt.Errorf("%s: %w", op, err)
	}
	return fmt.Errorf("%s: %w: %w", op, webhookendpoints.ErrUnavailable, err)
}

// Unavailable tells whether err means that the store cannot serve requests.
func (r *WebhookEndpoints) Unavailable(err error) bool { return unavailable(err) }

const endpointColumns = `id::text, url, description, event_types, filter, enabled, disabled_reason, disabled_at,
	failing_since, secret_rotated_at, previous_secret_expires_at, revision, created_at, created_by, updated_at`

func scanEndpoint(row pgx.Row) (domain.WebhookEndpoint, error) {
	var e domain.WebhookEndpoint
	err := row.Scan(&e.ID, &e.URL, &e.Description, &e.EventTypes, &e.Filter, &e.Enabled, &e.DisabledReason,
		&e.DisabledAt, &e.FailingSince, &e.SecretRotatedAt, &e.PreviousSecretExpiresAt, &e.Revision,
		&e.CreatedAt, &e.CreatedBy, &e.UpdatedAt)
	if err != nil {
		return domain.WebhookEndpoint{}, err
	}
	e.CreatedAt, e.UpdatedAt = e.CreatedAt.UTC(), e.UpdatedAt.UTC()
	for _, p := range []**time.Time{&e.DisabledAt, &e.FailingSince, &e.SecretRotatedAt, &e.PreviousSecretExpiresAt} {
		if *p != nil {
			v := (*p).UTC()
			*p = &v
		}
	}
	return e, nil
}

// Insert adds an endpoint under the lock that serializes the creations.
func (r *WebhookEndpoints) Insert(ctx context.Context, e domain.WebhookEndpoint, limit int) error {
	tx := clientpg.Conn(ctx, r.pool)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, endpointLockKey); err != nil {
		return wrapEndpoint("lock endpoints", err)
	}
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM webhook_endpoints`).Scan(&n); err != nil {
		return wrapEndpoint("count endpoints", err)
	}
	if n >= limit {
		return webhookendpoints.ErrLimitExceeded
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO webhook_endpoints (id, url, description, event_types, filter, enabled, revision, created_at, created_by, updated_at)
		VALUES ($1, $2, $3, $4, $5, true, 1, $6, $7, $6)`,
		e.ID, e.URL, e.Description, e.EventTypes, e.Filter, e.CreatedAt.UTC().Truncate(time.Microsecond), e.CreatedBy)
	return wrapEndpoint("insert endpoint", err)
}

// Get returns one endpoint.
func (r *WebhookEndpoints) Get(ctx context.Context, id string) (domain.WebhookEndpoint, error) {
	return r.get(ctx, id, "")
}

// GetForUpdate returns one endpoint and locks its row.
func (r *WebhookEndpoints) GetForUpdate(ctx context.Context, id string) (domain.WebhookEndpoint, error) {
	return r.get(ctx, id, " FOR UPDATE")
}

func (r *WebhookEndpoints) get(ctx context.Context, id, lock string) (domain.WebhookEndpoint, error) {
	if !domain.ValidResourceID(id) {
		return domain.WebhookEndpoint{}, webhookendpoints.ErrNotFound
	}
	e, err := scanEndpoint(clientpg.Conn(ctx, r.pool).QueryRow(ctx,
		`SELECT `+endpointColumns+` FROM webhook_endpoints WHERE id = $1`+lock, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.WebhookEndpoint{}, webhookendpoints.ErrNotFound
	}
	if err != nil {
		return domain.WebhookEndpoint{}, wrapEndpoint("get endpoint", err)
	}
	return e, nil
}

// Update writes all fields of the endpoint.
func (r *WebhookEndpoints) Update(ctx context.Context, e domain.WebhookEndpoint) (domain.WebhookEndpoint, error) {
	out, err := scanEndpoint(clientpg.Conn(ctx, r.pool).QueryRow(ctx, `
		UPDATE webhook_endpoints SET url = $2, description = $3, event_types = $4, filter = $5, enabled = $6,
			disabled_reason = $7, disabled_at = $8, failing_since = $9, secret_rotated_at = $10,
			previous_secret_expires_at = $11, revision = revision + 1, updated_at = $12
		WHERE id = $1
		RETURNING `+endpointColumns,
		e.ID, e.URL, e.Description, e.EventTypes, e.Filter, e.Enabled, e.DisabledReason, e.DisabledAt,
		e.FailingSince, e.SecretRotatedAt, e.PreviousSecretExpiresAt, e.UpdatedAt.UTC().Truncate(time.Microsecond)))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.WebhookEndpoint{}, webhookendpoints.ErrNotFound
	}
	if err != nil {
		return domain.WebhookEndpoint{}, wrapEndpoint("update endpoint", err)
	}
	return out, nil
}

// Delete deletes the endpoint.
func (r *WebhookEndpoints) Delete(ctx context.Context, id string) error {
	if !domain.ValidResourceID(id) {
		return webhookendpoints.ErrNotFound
	}
	tag, err := clientpg.Conn(ctx, r.pool).Exec(ctx, `DELETE FROM webhook_endpoints WHERE id = $1`, id)
	if err != nil {
		return wrapEndpoint("delete endpoint", err)
	}
	if tag.RowsAffected() == 0 {
		return webhookendpoints.ErrNotFound
	}
	return nil
}

// List returns at most limit endpoints after the cursor.
func (r *WebhookEndpoints) List(ctx context.Context, after *webhookendpoints.Cursor, limit int) ([]domain.WebhookEndpoint, error) {
	var (
		rows pgx.Rows
		err  error
	)
	q := clientpg.Conn(ctx, r.pool)
	if after == nil {
		rows, err = q.Query(ctx, `SELECT `+endpointColumns+` FROM webhook_endpoints
			ORDER BY created_at DESC, id DESC LIMIT $1`, limit)
	} else {
		rows, err = q.Query(ctx, `SELECT `+endpointColumns+` FROM webhook_endpoints
			WHERE (created_at, id) < ($1, $2::uuid)
			ORDER BY created_at DESC, id DESC LIMIT $3`, after.CreatedAt, after.ID, limit)
	}
	if err != nil {
		return nil, wrapEndpoint("list endpoints", err)
	}
	defer rows.Close()
	var out []domain.WebhookEndpoint
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, wrapEndpoint("scan endpoint", err)
		}
		out = append(out, e)
	}
	return out, wrapEndpoint("list endpoints", rows.Err())
}

// UnknownTypes returns the names that are not active types of the catalog.
func (r *WebhookEndpoints) UnknownTypes(ctx context.Context, names []string) ([]string, error) {
	rows, err := clientpg.Conn(ctx, r.pool).Query(ctx, `
		SELECT n FROM unnest($1::text[]) AS n
		WHERE NOT EXISTS (SELECT 1 FROM event_types t WHERE t.type = n AND t.removed_at IS NULL)`, names)
	if err != nil {
		return nil, wrapEndpoint("check types", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, wrapEndpoint("scan type", err)
		}
		out = append(out, n)
	}
	return out, wrapEndpoint("check types", rows.Err())
}

// CountByState returns the number of enabled and disabled endpoints.
func (r *WebhookEndpoints) CountByState(ctx context.Context) (enabled, disabled int, err error) {
	err = clientpg.Conn(ctx, r.pool).QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE enabled), count(*) FILTER (WHERE NOT enabled) FROM webhook_endpoints`).
		Scan(&enabled, &disabled)
	return enabled, disabled, wrapEndpoint("count endpoints", err)
}
