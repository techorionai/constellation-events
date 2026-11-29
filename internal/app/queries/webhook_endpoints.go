package queries

import (
	"context"
	"errors"

	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// Page limits of the endpoint list.
const (
	DefaultEndpointPageSize = 50
	MaxEndpointPageSize     = 200
)

// CodeEndpointNotFound is the code of the 404 error of an endpoint.
const CodeEndpointNotFound = "webhook_endpoint_not_found"

func endpointNotFound() error {
	return apperrors.NewNotFound(CodeEndpointNotFound, "The webhook endpoint does not exist.")
}

func mapEndpointError(err error, repo webhookendpoints.Repository) error {
	switch {
	case errors.Is(err, webhookendpoints.ErrNotFound):
		return endpointNotFound()
	case errors.Is(err, webhookendpoints.ErrUnavailable) || repo.Unavailable(err):
		return apperrors.NewUnavailable()
	}
	return err
}

// GetWebhookEndpoint reads one endpoint.
type GetWebhookEndpoint struct{ ID string }

// GetWebhookEndpointHandler runs GetWebhookEndpoint.
type GetWebhookEndpointHandler struct{ repo webhookendpoints.Repository }

// NewGetWebhookEndpoint makes the handler.
func NewGetWebhookEndpoint(repo webhookendpoints.Repository) *GetWebhookEndpointHandler {
	return &GetWebhookEndpointHandler{repo: repo}
}

// Execute returns the endpoint, or the 404 problem webhook_endpoint_not_found.
func (h *GetWebhookEndpointHandler) Execute(ctx context.Context, q GetWebhookEndpoint) (domain.WebhookEndpoint, error) {
	e, err := h.repo.Get(ctx, q.ID)
	if err != nil {
		return domain.WebhookEndpoint{}, mapEndpointError(err, h.repo)
	}
	return e, nil
}

// ListWebhookEndpoints lists the endpoints.
type ListWebhookEndpoints struct {
	After    *webhookendpoints.Cursor
	PageSize int
}

// ListWebhookEndpointsResult is a page of endpoints. More is true when more
// endpoints follow.
type ListWebhookEndpointsResult struct {
	Items []domain.WebhookEndpoint
	More  bool
}

// ListWebhookEndpointsHandler runs ListWebhookEndpoints.
type ListWebhookEndpointsHandler struct{ repo webhookendpoints.Repository }

// NewListWebhookEndpoints makes the handler.
func NewListWebhookEndpoints(repo webhookendpoints.Repository) *ListWebhookEndpointsHandler {
	return &ListWebhookEndpointsHandler{repo: repo}
}

func endpointSize(e domain.WebhookEndpoint) int {
	n := 512 + len(e.URL) + len(e.CreatedBy)
	if e.Description != nil {
		n += len(*e.Description)
	}
	if e.Filter != nil {
		n += len(*e.Filter)
	}
	for _, t := range e.EventTypes {
		n += len(t) + 4
	}
	return n
}

// Execute returns one page.
func (h *ListWebhookEndpointsHandler) Execute(ctx context.Context, q ListWebhookEndpoints) (ListWebhookEndpointsResult, error) {
	size := q.PageSize
	if size <= 0 {
		size = DefaultEndpointPageSize
	}
	items, err := h.repo.List(ctx, q.After, size+1)
	if err != nil {
		return ListWebhookEndpointsResult{}, mapEndpointError(err, h.repo)
	}
	page, more := BuildPage(items, size, endpointSize)
	return ListWebhookEndpointsResult{Items: page, More: more}, nil
}
