// Package selfregister registers the event types of the events service in its
// own catalog. The events service is the catalog, so it does not call itself
// over HTTP. The adapter calls the registration use case with the service
// principal of the own client. The rules and the audit entry are the same as
// for other apps.
package selfregister

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/techorionai/constellation-platform-go/auth"
	"github.com/techorionai/constellation-platform-go/eventtypes"
	"github.com/techorionai/constellation-platform-go/executor"

	"github.com/techorionai/constellation-events/internal/app/commands"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
)

// Registry implements eventtypes.Registry on the registration use case. The
// use case is set after the migrations. Until then, Register returns an error
// that the publisher retries.
type Registry struct {
	principal auth.Principal
	exec      atomic.Pointer[executor.ExecutorWithReturn[commands.RegisterEventTypes, domain.Result]]
}

var _ eventtypes.Registry = (*Registry)(nil)

// New makes a registry. clientID is the client ID of the own service client and
// app is the app key of the service.
func New(clientID, app string) *Registry {
	return &Registry{principal: auth.Principal{ID: clientID, Type: auth.PrincipalService, App: app}}
}

// Set sets the use case.
func (r *Registry) Set(e executor.ExecutorWithReturn[commands.RegisterEventTypes, domain.Result]) {
	r.exec.Store(&e)
}

// Register stores the registration in the catalog.
func (r *Registry) Register(ctx context.Context, reg eventtypes.Registration) (eventtypes.Result, error) {
	e := r.exec.Load()
	if e == nil {
		return eventtypes.Result{}, errors.New("the registration use case is not ready")
	}
	dr := domain.Registration{Source: reg.Source, App: reg.App, EventTypes: make([]domain.EventTypeDefinition, 0, len(reg.EventTypes))}
	for _, t := range reg.EventTypes {
		dr.EventTypes = append(dr.EventTypes, domain.EventTypeDefinition{
			Type: t.Type, Description: t.Description, DataSchema: t.DataSchema, Deprecated: t.Deprecated,
		})
	}
	res, err := (*e).Execute(ctx, commands.RegisterEventTypes{PathApp: reg.App, Registration: dr, Principal: r.principal})
	if err != nil {
		if _, ok := apperrors.AsValidationError(err); ok {
			return eventtypes.Result{}, fmt.Errorf("the own registration is not valid: %w", eventtypes.ErrRejected)
		}
		return eventtypes.Result{}, err
	}
	return eventtypes.Result{App: res.App, Version: res.Version, RegisteredAt: res.RegisteredAt, EventTypeCount: res.EventTypeCount}, nil
}
