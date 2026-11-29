package queries

import (
	"context"
	"errors"

	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// Page limits of the delivery list.
const (
	DefaultDeliveryPageSize = 50
	MaxDeliveryPageSize     = 200
)

// CodeDeliveryNotFound is the code of the 404 error of a delivery.
const CodeDeliveryNotFound = domain.CodeDeliveryNotFound

func mapDeliveryError(err error, repo webhookdeliveries.Repository) error {
	switch {
	case errors.Is(err, webhookdeliveries.ErrEndpointNotFound) || errors.Is(err, webhookendpoints.ErrNotFound):
		return endpointNotFound()
	case errors.Is(err, webhookdeliveries.ErrNotFound):
		return apperrors.NewNotFound(CodeDeliveryNotFound, "The webhook delivery does not exist.")
	case errors.Is(err, webhookdeliveries.ErrUnavailable) || errors.Is(err, webhookendpoints.ErrUnavailable) || repo.Unavailable(err):
		return apperrors.NewUnavailable()
	}
	return err
}

// ListWebhookDeliveries lists the deliveries of an endpoint.
type ListWebhookDeliveries struct {
	EndpointID string
	Filter     webhookdeliveries.ListFilter
	After      *webhookdeliveries.Cursor
	PageSize   int
}

// ListWebhookDeliveriesResult is a page of deliveries. More is true when more
// deliveries follow.
type ListWebhookDeliveriesResult struct {
	Items []domain.DeliveryView
	More  bool
}

// ListWebhookDeliveriesHandler runs ListWebhookDeliveries.
type ListWebhookDeliveriesHandler struct {
	repo      webhookdeliveries.Repository
	endpoints webhookendpoints.Repository
}

// NewListWebhookDeliveries makes the handler.
func NewListWebhookDeliveries(repo webhookdeliveries.Repository, endpoints webhookendpoints.Repository) *ListWebhookDeliveriesHandler {
	return &ListWebhookDeliveriesHandler{repo: repo, endpoints: endpoints}
}

func deliverySize(v domain.DeliveryView) int {
	return 512 + len(v.EventSource) + len(v.EventID) + len(v.EventType)
}

// Execute returns one page. A missing endpoint gives the 404 problem
// webhook_endpoint_not_found.
func (h *ListWebhookDeliveriesHandler) Execute(ctx context.Context, q ListWebhookDeliveries) (ListWebhookDeliveriesResult, error) {
	if _, err := h.endpoints.Get(ctx, q.EndpointID); err != nil {
		return ListWebhookDeliveriesResult{}, mapDeliveryError(err, h.repo)
	}
	size := q.PageSize
	if size <= 0 {
		size = DefaultDeliveryPageSize
	}
	items, err := h.repo.List(ctx, q.EndpointID, q.Filter, q.After, size+1)
	if err != nil {
		return ListWebhookDeliveriesResult{}, mapDeliveryError(err, h.repo)
	}
	page, more := BuildPage(items, size, deliverySize)
	return ListWebhookDeliveriesResult{Items: page, More: more}, nil
}

// GetWebhookDelivery reads one delivery of an endpoint.
type GetWebhookDelivery struct {
	EndpointID string
	DeliveryID string
}

// GetWebhookDeliveryHandler runs GetWebhookDelivery.
type GetWebhookDeliveryHandler struct {
	repo      webhookdeliveries.Repository
	endpoints webhookendpoints.Repository
}

// NewGetWebhookDelivery makes the handler.
func NewGetWebhookDelivery(repo webhookdeliveries.Repository, endpoints webhookendpoints.Repository) *GetWebhookDeliveryHandler {
	return &GetWebhookDeliveryHandler{repo: repo, endpoints: endpoints}
}

// Execute returns the delivery with its attempts and its event. A delivery of
// another endpoint gives the 404 problem webhook_delivery_not_found.
func (h *GetWebhookDeliveryHandler) Execute(ctx context.Context, q GetWebhookDelivery) (webhookdeliveries.Detail, error) {
	if _, err := h.endpoints.Get(ctx, q.EndpointID); err != nil {
		return webhookdeliveries.Detail{}, mapDeliveryError(err, h.repo)
	}
	d, err := h.repo.Get(ctx, q.EndpointID, q.DeliveryID)
	if err != nil {
		return webhookdeliveries.Detail{}, mapDeliveryError(err, h.repo)
	}
	return d, nil
}
