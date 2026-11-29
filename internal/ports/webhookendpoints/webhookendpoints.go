// Package webhookendpoints is the port of the webhook endpoint store and of
// the store of the signing secrets.
package webhookendpoints

import (
	"context"
	"errors"
	"time"

	"github.com/techorionai/constellation-events/internal/domain"
)

// Errors of the stores.
var (
	// ErrNotFound means that the endpoint does not exist.
	ErrNotFound = errors.New("the endpoint does not exist")
	// ErrLimitExceeded means that the store has the maximum number of endpoints.
	ErrLimitExceeded = errors.New("too many endpoints")
	// ErrUnavailable means that a store did not answer.
	ErrUnavailable = errors.New("the store is not available")
	// ErrUnreadable means that a stored secret cannot be opened, for example
	// because its master key is not in the key ring.
	ErrUnreadable = errors.New("the secret cannot be opened")
)

// Cursor is the position of a page in the list. The list is in the order of
// the creation time descending, then the ID descending.
type Cursor struct {
	CreatedAt time.Time
	ID        string
}

// Repository stores the endpoints. Each method joins the transaction in the
// context.
type Repository interface {
	// Insert adds an endpoint. It counts the endpoints under a lock and returns
	// ErrLimitExceeded if the count is not below max.
	Insert(ctx context.Context, e domain.WebhookEndpoint, max int) error
	// Get returns one endpoint, or ErrNotFound.
	Get(ctx context.Context, id string) (domain.WebhookEndpoint, error)
	// GetForUpdate is Get with a row lock. It needs a transaction.
	GetForUpdate(ctx context.Context, id string) (domain.WebhookEndpoint, error)
	// Update writes all fields of the endpoint. It adds 1 to the revision and
	// returns the stored endpoint.
	Update(ctx context.Context, e domain.WebhookEndpoint) (domain.WebhookEndpoint, error)
	// Delete deletes the endpoint, or returns ErrNotFound.
	Delete(ctx context.Context, id string) error
	// List returns at most limit endpoints after the cursor. A nil cursor
	// means the first page.
	List(ctx context.Context, after *Cursor, limit int) ([]domain.WebhookEndpoint, error)
	// UnknownTypes returns the names that are not types of the catalog, or that
	// have a removal time.
	UnknownTypes(ctx context.Context, names []string) ([]string, error)
	// CountByState returns the number of enabled and disabled endpoints.
	CountByState(ctx context.Context) (enabled, disabled int, err error)
	// Unavailable tells whether err means that a store cannot serve requests.
	Unavailable(err error) bool
}

// Secrets stores the signing secrets in the envelope store. Each method joins
// the transaction in the context.
type Secrets interface {
	// Put stores the secret of the slot of the endpoint.
	Put(ctx context.Context, endpointID, slot, secret string) error
	// Get returns the secret of the slot, or ErrNotFound.
	Get(ctx context.Context, endpointID, slot string) (string, error)
	// Delete deletes the secret of the slot. A missing secret is no error.
	Delete(ctx context.Context, endpointID, slot string) error
}
