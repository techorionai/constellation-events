package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/oapi-codegen/runtime/types"
	"github.com/techorionai/constellation-platform-go/auth"

	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/app/queries"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/handlers/http/gen"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

const (
	endpointsPath = "/v1/webhook-endpoints"
	// maxEndpointBody is the largest body of a create or an update request.
	maxEndpointBody = 1 << 20
	updatePattern   = "PATCH " + endpointsPath + "/{id}"
)

// endpointActions gives the audit action of each write route. The key is the
// route pattern.
var endpointActions = map[string]string{
	"POST " + endpointsPath:                         commands.ActionEndpointCreate,
	updatePattern:                                   commands.ActionEndpointUpdate,
	"DELETE " + endpointsPath + "/{id}":             commands.ActionEndpointDelete,
	"POST " + endpointsPath + "/{id}/enable":        commands.ActionEndpointEnable,
	"POST " + endpointsPath + "/{id}/disable":       commands.ActionEndpointDisable,
	"POST " + endpointsPath + "/{id}/rotate-secret": commands.ActionEndpointRotateSecret,
}

// isEndpointRoute tells whether the method and the path name one of the 8
// operations of the endpoint resource. The routes of the deliveries are not
// in the set.
func isEndpointRoute(method, path string) bool {
	rest, ok := strings.CutPrefix(path, endpointsPath)
	if !ok {
		return false
	}
	if rest == "" {
		return method == http.MethodGet || method == http.MethodPost
	}
	if !strings.HasPrefix(rest, "/") {
		return false
	}
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	switch len(parts) {
	case 1:
		return method == http.MethodGet || method == http.MethodPatch || method == http.MethodDelete
	case 2:
		return method == http.MethodPost && (parts[1] == "enable" || parts[1] == "disable" || parts[1] == "rotate-secret")
	}
	return false
}

// noStore sets the cache headers on each response of the 8 endpoint
// operations. It runs before the router, so also the error of the parameter
// parse and the error of the token check have the headers.
func noStore(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isEndpointRoute(r.Method, r.URL.Path) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Pragma", "no-cache")
		}
		next.ServeHTTP(w, r)
	})
}

type patchKey struct{}

// patchPresence tells which members the body of an update has, and which of
// them are null. The generated code cannot tell a missing member from null.
type patchPresence struct {
	set  map[string]bool
	null map[string]bool
}

// readEndpointBody limits the body of a create or an update. For an update it
// also records the members of the body in the context. The generated code
// reads the body again.
func (s *Server) readEndpointBody(pattern string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxEndpointBody))
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeProblem(w, r, http.StatusRequestEntityTooLarge, "content_too_large", "Content too large", "The request body is larger than the limit of the service.")
			return
		}
		if err != nil {
			s.writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "The request is not valid.")
			return
		}
		if pattern == updatePattern {
			var members map[string]json.RawMessage
			if json.Unmarshal(data, &members) == nil {
				for k := range members {
					switch k {
					case "url", "description", "eventTypes", "filter":
					default:
						s.writeProblem(w, r, http.StatusBadRequest, "invalid_request", "Invalid request", "The request is not valid.")
						return
					}
				}
				p := patchPresence{set: map[string]bool{}, null: map[string]bool{}}
				for k, v := range members {
					p.set[k] = true
					p.null[k] = bytes.Equal(bytes.TrimSpace(v), []byte("null"))
				}
				r = r.WithContext(context.WithValue(r.Context(), patchKey{}, p))
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(data))
		next.ServeHTTP(w, r)
	})
}

// auditDeniedEndpoint writes the audit entry of a request of a principal that
// has not all scopes. It runs after the token check and before RequireScopes.
func (s *Server) auditDeniedEndpoint(scopes []string, action string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p, ok := auth.PrincipalFromContext(r.Context()); ok && s.d.AuditDeniedEndpoint != nil && len(p.MissingScopes(scopes...)) > 0 {
			s.d.AuditDeniedEndpoint(r.Context(), p, action, r.PathValue("id"))
		}
		next.ServeHTTP(w, r)
	})
}

type endpointCursor struct {
	T string `json:"t"`
	I string `json:"i"`
}

func encodeEndpointToken(e domain.WebhookEndpoint) string {
	b, _ := json.Marshal(endpointCursor{T: e.CreatedAt.UTC().Format(time.RFC3339Nano), I: e.ID})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeEndpointToken(token string) (*webhookendpoints.Cursor, error) {
	if token == "" {
		return nil, nil
	}
	if len(token) > maxTokenLength {
		return nil, errInvalidToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, errInvalidToken
	}
	var c endpointCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, errInvalidToken
	}
	t, err := time.Parse(time.RFC3339Nano, c.T)
	if err != nil || !domain.ValidResourceID(c.I) {
		return nil, errInvalidToken
	}
	return &webhookendpoints.Cursor{CreatedAt: t, ID: c.I}, nil
}

func parseUUID(s string) types.UUID {
	var u types.UUID
	_ = u.UnmarshalText([]byte(s))
	return u
}

func toGenEndpoint(e domain.WebhookEndpoint) gen.WebhookEndpoint {
	out := gen.WebhookEndpoint{
		Id: parseUUID(e.ID), Url: e.URL, Description: e.Description, EventTypes: append([]string{}, e.EventTypes...),
		Filter: e.Filter, Enabled: e.Enabled, DisabledAt: e.DisabledAt, FailingSince: e.FailingSince,
		SecretRotatedAt: e.SecretRotatedAt, PreviousSecretExpiresAt: e.PreviousSecretExpiresAt,
		Revision:  int32(e.Revision), //nolint:gosec // A small count.
		CreatedAt: e.CreatedAt, UpdatedAt: e.UpdatedAt,
	}
	if e.DisabledReason != nil {
		r := gen.WebhookDisabledReason(*e.DisabledReason)
		out.DisabledReason = &r
	}
	return out
}

func toGenWithSecret(e domain.WebhookEndpoint, secret string) gen.WebhookEndpointWithSecret {
	b := toGenEndpoint(e)
	return gen.WebhookEndpointWithSecret{
		Id: b.Id, Url: b.Url, Description: b.Description, EventTypes: b.EventTypes, Filter: b.Filter,
		Enabled: b.Enabled, DisabledReason: b.DisabledReason, DisabledAt: b.DisabledAt, FailingSince: b.FailingSince,
		SecretRotatedAt: b.SecretRotatedAt, PreviousSecretExpiresAt: b.PreviousSecretExpiresAt,
		Revision: b.Revision, CreatedAt: b.CreatedAt, UpdatedAt: b.UpdatedAt, Secret: secret,
	}
}

// WebhookEndpointsCreate creates an endpoint.
func (s *Server) WebhookEndpointsCreate(ctx context.Context, req gen.WebhookEndpointsCreateRequestObject) (gen.WebhookEndpointsCreateResponseObject, error) {
	if req.Body == nil {
		return nil, errors.New("the body is missing")
	}
	p, _ := auth.PrincipalFromContext(ctx)
	res, err := s.d.CreateEndpoint.Execute(ctx, commands.CreateWebhookEndpoint{
		URL: req.Body.Url, Description: req.Body.Description, EventTypes: req.Body.EventTypes, Filter: req.Body.Filter, Principal: p,
	})
	if err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsCreate201JSONResponse{
		Body: toGenWithSecret(res.Endpoint, res.Secret), Headers: gen.WebhookEndpointsCreate201ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookEndpointsList lists the endpoints.
func (s *Server) WebhookEndpointsList(ctx context.Context, req gen.WebhookEndpointsListRequestObject) (gen.WebhookEndpointsListResponseObject, error) {
	size, err := pageSize(req.Params.PageSize, queries.DefaultEndpointPageSize, queries.MaxEndpointPageSize)
	if err != nil {
		return nil, err
	}
	var token string
	if req.Params.PageToken != nil {
		token = *req.Params.PageToken
	}
	after, err := decodeEndpointToken(token)
	if err != nil {
		return nil, err
	}
	res, err := s.d.ListEndpoints.Execute(ctx, queries.ListWebhookEndpoints{After: after, PageSize: size})
	if err != nil {
		return nil, err
	}
	page := gen.WebhookEndpointPage{Items: make([]gen.WebhookEndpoint, 0, len(res.Items))}
	for _, e := range res.Items {
		page.Items = append(page.Items, toGenEndpoint(e))
	}
	if res.More && len(res.Items) > 0 {
		t := encodeEndpointToken(res.Items[len(res.Items)-1])
		page.NextPageToken = &t
	}
	return gen.WebhookEndpointsList200JSONResponse{
		Body: page, Headers: gen.WebhookEndpointsList200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookEndpointsGet reads one endpoint.
func (s *Server) WebhookEndpointsGet(ctx context.Context, req gen.WebhookEndpointsGetRequestObject) (gen.WebhookEndpointsGetResponseObject, error) {
	e, err := s.d.GetEndpoint.Execute(ctx, queries.GetWebhookEndpoint{ID: req.Id.String()})
	if err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsGet200JSONResponse{
		Body: toGenEndpoint(e), Headers: gen.WebhookEndpointsGet200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

func patchOf[T any](pr patchPresence, key string, v *T) commands.Patch[T] {
	if !pr.set[key] {
		return commands.Patch[T]{}
	}
	p := commands.Patch[T]{Set: true, Null: pr.null[key]}
	if v != nil {
		p.Value = *v
	}
	return p
}

// WebhookEndpointsUpdate changes an endpoint.
func (s *Server) WebhookEndpointsUpdate(ctx context.Context, req gen.WebhookEndpointsUpdateRequestObject) (gen.WebhookEndpointsUpdateResponseObject, error) {
	if req.Body == nil {
		return nil, errors.New("the body is missing")
	}
	pr, ok := ctx.Value(patchKey{}).(patchPresence)
	if !ok {
		return nil, errors.New("the update body is not in the context")
	}
	p, _ := auth.PrincipalFromContext(ctx)
	e, err := s.d.UpdateEndpoint.Execute(ctx, commands.UpdateWebhookEndpoint{
		ID:          req.Id.String(),
		URL:         patchOf(pr, "url", req.Body.Url),
		Description: patchOf(pr, "description", req.Body.Description),
		EventTypes:  patchOf(pr, "eventTypes", req.Body.EventTypes),
		Filter:      patchOf(pr, "filter", req.Body.Filter),
		Principal:   p,
	})
	if err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsUpdate200JSONResponse{
		Body: toGenEndpoint(e), Headers: gen.WebhookEndpointsUpdate200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookEndpointsDelete deletes an endpoint.
func (s *Server) WebhookEndpointsDelete(ctx context.Context, req gen.WebhookEndpointsDeleteRequestObject) (gen.WebhookEndpointsDeleteResponseObject, error) {
	p, _ := auth.PrincipalFromContext(ctx)
	if _, err := s.d.DeleteEndpoint.Execute(ctx, commands.EndpointRef{ID: req.Id.String(), Principal: p}); err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsDelete204Response{Headers: gen.WebhookEndpointsDelete204ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"}}, nil
}

// WebhookEndpointsEnable enables an endpoint.
func (s *Server) WebhookEndpointsEnable(ctx context.Context, req gen.WebhookEndpointsEnableRequestObject) (gen.WebhookEndpointsEnableResponseObject, error) {
	p, _ := auth.PrincipalFromContext(ctx)
	e, err := s.d.EnableEndpoint.Execute(ctx, commands.EndpointRef{ID: req.Id.String(), Principal: p})
	if err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsEnable200JSONResponse{
		Body: toGenEndpoint(e), Headers: gen.WebhookEndpointsEnable200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookEndpointsDisable disables an endpoint.
func (s *Server) WebhookEndpointsDisable(ctx context.Context, req gen.WebhookEndpointsDisableRequestObject) (gen.WebhookEndpointsDisableResponseObject, error) {
	p, _ := auth.PrincipalFromContext(ctx)
	e, err := s.d.DisableEndpoint.Execute(ctx, commands.EndpointRef{ID: req.Id.String(), Principal: p})
	if err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsDisable200JSONResponse{
		Body: toGenEndpoint(e), Headers: gen.WebhookEndpointsDisable200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookEndpointsRotateSecret makes a new secret for an endpoint.
func (s *Server) WebhookEndpointsRotateSecret(ctx context.Context, req gen.WebhookEndpointsRotateSecretRequestObject) (gen.WebhookEndpointsRotateSecretResponseObject, error) {
	p, _ := auth.PrincipalFromContext(ctx)
	res, err := s.d.RotateEndpoint.Execute(ctx, commands.EndpointRef{ID: req.Id.String(), Principal: p})
	if err != nil {
		return nil, err
	}
	return gen.WebhookEndpointsRotateSecret200JSONResponse{
		Body: toGenWithSecret(res.Endpoint, res.Secret), Headers: gen.WebhookEndpointsRotateSecret200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

var errNotImplemented = apperrors.NewProblem(http.StatusNotImplemented, "not_implemented", "The operation is not implemented.")

// WebhookDeliveriesList is not implemented in this version.
func (s *Server) WebhookDeliveriesList(context.Context, gen.WebhookDeliveriesListRequestObject) (gen.WebhookDeliveriesListResponseObject, error) {
	return nil, errNotImplemented
}

// WebhookDeliveriesReplayRange is not implemented in this version.
func (s *Server) WebhookDeliveriesReplayRange(context.Context, gen.WebhookDeliveriesReplayRangeRequestObject) (gen.WebhookDeliveriesReplayRangeResponseObject, error) {
	return nil, errNotImplemented
}

// WebhookDeliveriesGet is not implemented in this version.
func (s *Server) WebhookDeliveriesGet(context.Context, gen.WebhookDeliveriesGetRequestObject) (gen.WebhookDeliveriesGetResponseObject, error) {
	return nil, errNotImplemented
}

// WebhookDeliveriesReplay is not implemented in this version.
func (s *Server) WebhookDeliveriesReplay(context.Context, gen.WebhookDeliveriesReplayRequestObject) (gen.WebhookDeliveriesReplayResponseObject, error) {
	return nil, errNotImplemented
}
