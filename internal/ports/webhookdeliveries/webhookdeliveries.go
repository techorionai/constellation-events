// Package webhookdeliveries is the port of the store of the webhook messages,
// the deliveries, and the attempts.
package webhookdeliveries

import (
	"context"
	"errors"
	"time"

	"github.com/techorionai/constellation-events/internal/domain"
)

// Errors of the store.
var (
	// ErrEndpointNotFound means that the endpoint does not exist.
	ErrEndpointNotFound = errors.New("the endpoint does not exist")
	// ErrNotFound means that the delivery does not exist for the endpoint.
	ErrNotFound = errors.New("the delivery does not exist")
	// ErrEndpointDisabled means that the endpoint is disabled.
	ErrEndpointDisabled = errors.New("the endpoint is disabled")
	// ErrInProgress means that the delivery is pending or sending.
	ErrInProgress = errors.New("the delivery is in progress")
	// ErrRangeTooLarge means that a range replay matches too many deliveries.
	ErrRangeTooLarge = errors.New("the range has too many deliveries")
	// ErrUnavailable means that the store did not answer.
	ErrUnavailable = errors.New("the store is not available")
)

// Cursor is the position of a page of the list. The list is in the order of the
// creation time descending, then the ID descending.
type Cursor struct {
	CreatedAt time.Time
	ID        string
}

// ListFilter selects the deliveries of a list. A nil field selects all.
type ListFilter struct {
	Status *string
	// From is inclusive and To is exclusive. They filter the creation time.
	From *time.Time
	To   *time.Time
}

// Detail is one delivery with its message and its last attempts.
type Detail struct {
	Delivery domain.DeliveryView
	Attempts []domain.WebhookAttempt
}

// Repository stores the messages, the deliveries, and the attempts. Each method
// joins the transaction in the context.
type Repository interface {
	// EndpointsForType returns the endpoints, enabled or not, that have the type
	// in their list of types.
	EndpointsForType(ctx context.Context, eventType string) ([]domain.WebhookEndpoint, error)
	// InsertMessage stores a message. If the message with the same source and ID
	// exists, it returns the ID of the stored message.
	InsertMessage(ctx context.Context, m domain.WebhookMessage) (string, error)
	// InsertDelivery stores a delivery. A delivery for the same endpoint and
	// message is not changed.
	InsertDelivery(ctx context.Context, d domain.WebhookDelivery) error

	// Claim takes due deliveries with a lease. It locks the rows of the enabled
	// endpoints that have due deliveries (SKIP LOCKED), counts the open sends of
	// each locked endpoint, and claims at most perEndpoint minus that count for
	// each endpoint, and limit in all. It needs a transaction.
	Claim(ctx context.Context, now time.Time, limit, perEndpoint int, lease time.Duration) ([]domain.ClaimedDelivery, error)
	// InsertAttempt stores an attempt. An attempt with the same delivery and
	// number is not changed.
	InsertAttempt(ctx context.Context, a domain.WebhookAttempt) error
	// WriteResult sets the result of an attempt on the delivery. It changes the
	// delivery only if its status is sending and its attempt count is the count
	// of the claim. It returns false if no row changed.
	WriteResult(ctx context.Context, c domain.ClaimedDelivery, r domain.Resolution, statusCode *int, now time.Time) (bool, error)
	// ReleaseLease sets the delivery to pending at now, with the counts of
	// before the claim, if the claim still holds it. It returns false if no row
	// changed.
	ReleaseLease(ctx context.Context, c domain.ClaimedDelivery, now time.Time) (bool, error)
	// MarkFailing sets failing_since of an enabled endpoint if it is empty. It
	// returns the value of failing_since, or nil if the endpoint is disabled or
	// does not exist.
	MarkFailing(ctx context.Context, endpointID string, now time.Time) (*time.Time, error)
	// ClearFailing clears failing_since of the endpoint.
	ClearFailing(ctx context.Context, endpointID string) error
	// DisableEndpoint disables the endpoint only if it is enabled. It returns
	// true if it changed the row. Only then must the caller write the audit
	// entry and the event.
	DisableEndpoint(ctx context.Context, endpointID, reason string, now time.Time) (bool, error)
	// DeadenOpen sets the open deliveries (pending and sending) of the endpoint
	// to dead with the kind endpoint_disabled. It returns the count.
	DeadenOpen(ctx context.Context, endpointID string, now time.Time) (int, error)
	// OldestDue returns the due time of the oldest due delivery, or nil.
	OldestDue(ctx context.Context, now time.Time) (*time.Time, error)

	// List returns at most limit deliveries of the endpoint after the cursor.
	List(ctx context.Context, endpointID string, f ListFilter, after *Cursor, limit int) ([]domain.DeliveryView, error)
	// Get returns one delivery of the endpoint with its message and the last
	// attempts, or ErrNotFound.
	Get(ctx context.Context, endpointID, deliveryID string) (Detail, error)
	// LockEndpointShared locks the row of the endpoint with FOR SHARE. It
	// returns ErrEndpointNotFound or ErrEndpointDisabled. It needs a
	// transaction.
	LockEndpointShared(ctx context.Context, endpointID string) error
	// ReplayOne sets a delivery to pending. It returns ErrNotFound or
	// ErrInProgress. It needs a transaction.
	ReplayOne(ctx context.Context, endpointID, deliveryID string, now time.Time) (domain.DeliveryView, error)
	// ReplayRange sets the deliveries of the range to pending and returns the
	// count. It returns ErrRangeTooLarge, and changes nothing, if more than max
	// deliveries match. It needs a transaction.
	ReplayRange(ctx context.Context, endpointID string, from, to time.Time, statuses []string, max int, now time.Time) (int, error)
	// Unavailable tells whether err means that the store cannot serve requests.
	Unavailable(err error) bool
}
