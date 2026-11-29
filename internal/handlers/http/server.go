// Package httpapi holds the HTTP handlers of the events service. They are the
// primary adapters. They call internal/app only.
package httpapi

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/techorionai/constellation-platform-go/auth"
	"github.com/techorionai/constellation-platform-go/executor"
	"github.com/techorionai/constellation-platform-go/requestid"
	"go.opentelemetry.io/otel/trace"

	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/app/queries"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/handlers/http/gen"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
)

// registerPattern is the route pattern of the register operation.
const registerPattern = "PUT /v1/event-type-registrations/{app}"

// Server implements the generated strict server interface.
type Server struct {
	d      Deps
	log    *slog.Logger
	authMW func(http.Handler) http.Handler
}

var _ gen.StrictServerInterface = (*Server)(nil)

// Deps are the use cases that the handlers call, and the token check of /v1.
type Deps struct {
	Register          executor.ExecutorWithReturn[commands.RegisterEventTypes, domain.Result]
	ListEventTypes    executor.ExecutorWithReturn[queries.ListEventTypes, queries.ListEventTypesResult]
	GetEventType      executor.ExecutorWithReturn[queries.GetEventType, domain.StoredType]
	ListRegistrations executor.ExecutorWithReturn[queries.ListRegistrations, queries.ListRegistrationsResult]
	GetRegistration   executor.ExecutorWithReturn[queries.GetRegistration, domain.StoredRegistration]
	CreateEndpoint    executor.ExecutorWithReturn[commands.CreateWebhookEndpoint, commands.WebhookEndpointWithSecret]
	UpdateEndpoint    executor.ExecutorWithReturn[commands.UpdateWebhookEndpoint, domain.WebhookEndpoint]
	DeleteEndpoint    executor.ExecutorWithReturn[commands.EndpointRef, struct{}]
	EnableEndpoint    executor.ExecutorWithReturn[commands.EndpointRef, domain.WebhookEndpoint]
	DisableEndpoint   executor.ExecutorWithReturn[commands.EndpointRef, domain.WebhookEndpoint]
	RotateEndpoint    executor.ExecutorWithReturn[commands.EndpointRef, commands.WebhookEndpointWithSecret]
	GetEndpoint       executor.ExecutorWithReturn[queries.GetWebhookEndpoint, domain.WebhookEndpoint]
	ListEndpoints     executor.ExecutorWithReturn[queries.ListWebhookEndpoints, queries.ListWebhookEndpointsResult]
	ListDeliveries    executor.ExecutorWithReturn[queries.ListWebhookDeliveries, queries.ListWebhookDeliveriesResult]
	GetDelivery       executor.ExecutorWithReturn[queries.GetWebhookDelivery, webhookdeliveries.Detail]
	ReplayDelivery    executor.ExecutorWithReturn[commands.ReplayDelivery, domain.DeliveryView]
	ReplayRange       executor.ExecutorWithReturn[commands.ReplayDeliveryRange, int]
	// MaxBodyBytes is the largest body of a registration.
	MaxBodyBytes int64
	// Verifier checks the bearer token of each /v1 request. Scopes gives the
	// scopes of each /v1 operation. Without them, each /v1 request fails with
	// a 500 Problem, because the service fails closed.
	Verifier auth.Verifier
	Scopes   ScopeTable
	Log      *slog.Logger
	// AuditDenied writes the audit entry of a registration that the scope check
	// denies. The server calls it before RequireScopes sends the 403. A nil
	// value writes no entry.
	AuditDenied func(ctx context.Context, p auth.Principal, app string)
	// AuditDeniedEndpoint writes the audit entry of a write request on an
	// endpoint route that the scope check denies. The target is the path ID. A
	// nil value writes no entry.
	AuditDeniedEndpoint func(ctx context.Context, p auth.Principal, action, targetID string)
	// AuditDeniedReplay writes the audit entry of a replay request that the
	// scope check denies. targetType and targetID name the delivery for a single
	// replay and the endpoint for a range replay. A nil value writes no entry.
	AuditDeniedReplay func(ctx context.Context, p auth.Principal, targetType, targetID string)
}

// New makes the server.
func New(d Deps) *Server {
	log := d.Log
	if log == nil {
		log = slog.Default()
	}
	s := &Server{d: d, log: log}
	if d.Verifier != nil {
		s.authMW = auth.Middleware(d.Verifier)
	}
	return s
}

// Handler returns the router of all operations of the contract, with the
// error handlers that write Problem bodies. The chain of each /v1 route is
// auth.Middleware, then auth.RequireScopes with the scopes of the operation,
// then the handler.
func (s *Server) Handler() http.Handler {
	strict := gen.NewStrictHandlerWithOptions(s, nil, gen.StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  s.requestError,
		ResponseErrorHandlerFunc: s.responseError,
	})
	router := gen.HandlerWithOptions(strict, gen.StdHTTPServerOptions{
		ErrorHandlerFunc: s.requestError,
		Middlewares:      []gen.MiddlewareFunc{s.protect},
	})
	return noStore(router)
}

// protect runs the token check on the /v1 routes. The route pattern gives the
// scopes. A route with no entry in the scope table is an error of the service,
// and the request fails (fail closed).
func (s *Server) protect(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1/") {
			next.ServeHTTP(w, r)
			return
		}
		scopes, ok := s.d.Scopes[r.Pattern]
		if !ok || s.authMW == nil {
			s.log.ErrorContext(r.Context(), "a /v1 route has no scope table entry or the service has no verifier", "pattern", r.Pattern)
			s.writeProblem(w, r, http.StatusInternalServerError, "auth_not_configured", "Authentication not configured", "The server has an internal error.")
			return
		}
		inner := auth.RequireScopes(scopes...)(next)
		if action, ok := endpointActions[r.Pattern]; ok {
			inner = s.auditDeniedEndpoint(scopes, action, auth.RequireScopes(scopes...)(s.readEndpointBody(r.Pattern, next)))
		}
		if _, ok := replayTargets[r.Pattern]; ok {
			body := next
			if r.Pattern == replayRangePattern {
				body = s.limitBody(maxReplayBody, next)
			}
			inner = s.auditDeniedReplay(scopes, r.Pattern, auth.RequireScopes(scopes...)(body))
		}
		if r.Pattern == registerPattern {
			inner = s.auditDenied(scopes, auth.RequireScopes(scopes...)(s.decodeRegisterBody(next)))
		}
		s.authMW(inner).ServeHTTP(w, r)
	})
}

// auditDenied writes the audit entry of a registration of a principal that
// has not all scopes. It runs after the token check and before RequireScopes,
// so the entry does not depend on the response status or on the connection of
// the client. RequireScopes then sends the 403.
func (s *Server) auditDenied(scopes []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p, ok := auth.PrincipalFromContext(r.Context()); ok && s.d.AuditDenied != nil && len(p.MissingScopes(scopes...)) > 0 {
			s.d.AuditDenied(r.Context(), p, r.PathValue("app"))
		}
		next.ServeHTTP(w, r)
	})
}

// pageSize checks the pageSize parameter. A missing value gives the default.
func pageSize(v *int32, def, maxSize int) (int, error) {
	if v == nil {
		return def, nil
	}
	if int(*v) < 1 || int(*v) > maxSize {
		return 0, apperrors.NewProblem(http.StatusBadRequest, "invalid_parameter", "The pageSize is not valid.")
	}
	return int(*v), nil
}

func (s *Server) requestError(w http.ResponseWriter, r *http.Request, _ error) {
	s.writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "The request is not valid.")
}

func (s *Server) responseError(w http.ResponseWriter, r *http.Request, err error) {
	if ve, ok := apperrors.AsValidationError(err); ok {
		s.writeValidation(w, r, ve)
		return
	}
	if pe, ok := apperrors.AsProblem(err); ok {
		if pe.RetryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int((pe.RetryAfter+time.Second-1)/time.Second)))
		}
		s.writeProblem(w, r, pe.Status, pe.Code, http.StatusText(pe.Status), pe.Detail)
		return
	}
	// The error text can hold internal data. It goes to the log only.
	s.log.ErrorContext(r.Context(), "request failed", "error", err)
	s.writeProblem(w, r, http.StatusInternalServerError, "internal_error", "Internal error", "The server has an internal error.")
}

func (s *Server) problem(r *http.Request, status int, code, title, detail string) gen.Problem {
	p := gen.Problem{
		Type:   "about:blank",
		Title:  title,
		Status: int32(status), //nolint:gosec // The status is a small constant.
		Code:   code,
		Detail: &detail,
	}
	if id := requestid.FromContext(r.Context()); id != "" {
		p.RequestId = &id
	}
	if sc := trace.SpanContextFromContext(r.Context()); sc.HasTraceID() {
		t := sc.TraceID().String()
		p.TraceId = &t
	}
	return p
}

func (s *Server) writeProblem(w http.ResponseWriter, r *http.Request, status int, code, title, detail string) {
	p := s.problem(r, status, code, title, detail)
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(p)
}

// writeValidation writes a 422 Problem with the field errors. The code of the
// Problem is the code of the first field error, or the code of the error.
func (s *Server) writeValidation(w http.ResponseWriter, r *http.Request, ve *apperrors.ValidationError) {
	p := s.problem(r, http.StatusUnprocessableEntity, ve.Code, "Unprocessable content", "The content of the request is not valid.")
	if len(ve.Fields) > 0 {
		fields := make([]gen.FieldError, 0, len(ve.Fields))
		for _, f := range ve.Fields {
			fields = append(fields, gen.FieldError{Code: f.Code, Field: f.Field, Message: f.Message})
		}
		p.Errors = &fields
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(http.StatusUnprocessableEntity)
	_ = json.NewEncoder(w).Encode(p)
}
