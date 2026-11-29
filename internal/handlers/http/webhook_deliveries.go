package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/techorionai/constellation-platform-go/auth"

	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/app/queries"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/handlers/http/gen"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
)

const (
	replayOnePattern   = "POST " + endpointsPath + "/{id}/deliveries/{deliveryId}/replay"
	replayRangePattern = "POST " + endpointsPath + "/{id}/deliveries/replay"
	// maxReplayBody is the largest body of a range replay.
	maxReplayBody = 64 << 10
)

// replayTarget gives the target type and the name of the path value of the
// target of the audit entry of a denied replay request.
var replayTargets = map[string]struct{ typ, pathValue string }{
	replayOnePattern:   {commands.AuditTargetDelivery, "deliveryId"},
	replayRangePattern: {commands.AuditTargetEndpoint, "id"},
}

// auditDeniedReplay writes the audit entry of a replay request of a principal
// that has not all scopes. It runs after the token check and before
// RequireScopes.
func (s *Server) auditDeniedReplay(scopes []string, pattern string, next http.Handler) http.Handler {
	t := replayTargets[pattern]
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p, ok := auth.PrincipalFromContext(r.Context()); ok && s.d.AuditDeniedReplay != nil && len(p.MissingScopes(scopes...)) > 0 {
			s.d.AuditDeniedReplay(r.Context(), p, t.typ, r.PathValue(t.pathValue))
		}
		next.ServeHTTP(w, r)
	})
}

// limitBody limits the size of the body of a replay request.
func (s *Server) limitBody(max int64, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, max)
		next.ServeHTTP(w, r)
	})
}

type deliveryCursor struct {
	T string `json:"t"`
	I string `json:"i"`
}

func encodeDeliveryToken(v domain.DeliveryView) string {
	b, _ := json.Marshal(deliveryCursor{T: v.CreatedAt.UTC().Format(time.RFC3339Nano), I: v.ID})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeDeliveryToken(token string) (*webhookdeliveries.Cursor, error) {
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
	var c deliveryCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, errInvalidToken
	}
	t, err := time.Parse(time.RFC3339Nano, c.T)
	if err != nil || !domain.ValidResourceID(c.I) {
		return nil, errInvalidToken
	}
	return &webhookdeliveries.Cursor{CreatedAt: t, ID: c.I}, nil
}

func int32p(v *int) *int32 {
	if v == nil {
		return nil
	}
	x := int32(*v) //nolint:gosec // An HTTP status code.
	return &x
}

func errorKind(v *string) *gen.WebhookErrorKind {
	if v == nil {
		return nil
	}
	k := gen.WebhookErrorKind(*v)
	return &k
}

func toGenDelivery(v domain.DeliveryView) gen.WebhookDelivery {
	out := gen.WebhookDelivery{
		AttemptCount: int32(v.AttemptCount), //nolint:gosec // A small count.
		CompletedAt:  v.CompletedAt, CreatedAt: v.CreatedAt, EndpointId: parseUUID(v.EndpointID),
		EventId: v.EventID, EventSource: v.EventSource, EventTime: v.EventTime, EventType: v.EventType,
		Id: parseUUID(v.ID), LastErrorKind: errorKind(v.LastErrorKind), LastStatusCode: int32p(v.LastStatusCode),
		MessageId: v.WebhookIDOf(), Status: gen.WebhookDeliveryStatus(v.Status),
	}
	if v.Status == domain.DeliveryPending {
		out.NextAttemptAt = v.NextAttemptAt
	}
	return out
}

func toGenAttempt(a domain.WebhookAttempt) gen.WebhookAttempt {
	return gen.WebhookAttempt{
		DurationMs: int32(a.DurationMs),                             //nolint:gosec // A small count.
		ErrorKind:  errorKind(a.ErrorKind), Number: int32(a.Number), //nolint:gosec // A small count.
		StartedAt: a.StartedAt, StatusCode: int32p(a.StatusCode), Trigger: gen.WebhookAttemptTrigger(a.Trigger),
	}
}

var errInvalidFilter = apperrors.NewProblem(http.StatusBadRequest, "invalid_parameter", "A filter is not valid.")

// WebhookDeliveriesList lists the deliveries of an endpoint.
func (s *Server) WebhookDeliveriesList(ctx context.Context, req gen.WebhookDeliveriesListRequestObject) (gen.WebhookDeliveriesListResponseObject, error) {
	size, err := pageSize(req.Params.PageSize, queries.DefaultDeliveryPageSize, queries.MaxDeliveryPageSize)
	if err != nil {
		return nil, err
	}
	var token string
	if req.Params.PageToken != nil {
		token = *req.Params.PageToken
	}
	after, err := decodeDeliveryToken(token)
	if err != nil {
		return nil, err
	}
	var f webhookdeliveries.ListFilter
	if st := req.Params.Status; st != nil {
		if !st.Valid() {
			return nil, errInvalidFilter
		}
		v := string(*st)
		f.Status = &v
	}
	f.From, f.To = req.Params.From, req.Params.To
	if f.From != nil && f.To != nil && !f.From.Before(*f.To) {
		return nil, errInvalidFilter
	}
	res, err := s.d.ListDeliveries.Execute(ctx, queries.ListWebhookDeliveries{
		EndpointID: req.Id.String(), Filter: f, After: after, PageSize: size,
	})
	if err != nil {
		return nil, err
	}
	page := gen.WebhookDeliveryPage{Items: make([]gen.WebhookDelivery, 0, len(res.Items))}
	for _, v := range res.Items {
		page.Items = append(page.Items, toGenDelivery(v))
	}
	if res.More && len(res.Items) > 0 {
		t := encodeDeliveryToken(res.Items[len(res.Items)-1])
		page.NextPageToken = &t
	}
	return gen.WebhookDeliveriesList200JSONResponse{
		Body: page, Headers: gen.WebhookDeliveriesList200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookDeliveriesGet reads one delivery.
func (s *Server) WebhookDeliveriesGet(ctx context.Context, req gen.WebhookDeliveriesGetRequestObject) (gen.WebhookDeliveriesGetResponseObject, error) {
	d, err := s.d.GetDelivery.Execute(ctx, queries.GetWebhookDelivery{EndpointID: req.Id.String(), DeliveryID: req.DeliveryId.String()})
	if err != nil {
		return nil, err
	}
	var event gen.CloudEventEnvelope
	if err := json.Unmarshal(d.Delivery.Payload, &event); err != nil {
		return nil, errors.New("the stored event is not valid")
	}
	b := toGenDelivery(d.Delivery)
	attempts := make([]gen.WebhookAttempt, 0, len(d.Attempts))
	for _, a := range d.Attempts {
		attempts = append(attempts, toGenAttempt(a))
	}
	return gen.WebhookDeliveriesGet200JSONResponse{
		Body: gen.WebhookDeliveryDetail{
			AttemptCount: b.AttemptCount, Attempts: attempts, CompletedAt: b.CompletedAt, CreatedAt: b.CreatedAt,
			EndpointId: b.EndpointId, Event: event, EventId: b.EventId, EventSource: b.EventSource, EventTime: b.EventTime,
			EventType: b.EventType, Id: b.Id, LastErrorKind: b.LastErrorKind, LastStatusCode: b.LastStatusCode,
			MessageId: b.MessageId, NextAttemptAt: b.NextAttemptAt, Status: b.Status,
		},
		Headers: gen.WebhookDeliveriesGet200ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookDeliveriesReplay replays one delivery.
func (s *Server) WebhookDeliveriesReplay(ctx context.Context, req gen.WebhookDeliveriesReplayRequestObject) (gen.WebhookDeliveriesReplayResponseObject, error) {
	p, _ := auth.PrincipalFromContext(ctx)
	v, err := s.d.ReplayDelivery.Execute(ctx, commands.ReplayDelivery{
		EndpointID: req.Id.String(), DeliveryID: req.DeliveryId.String(), Principal: p,
	})
	if err != nil {
		return nil, err
	}
	return gen.WebhookDeliveriesReplay202JSONResponse{
		Body: toGenDelivery(v), Headers: gen.WebhookDeliveriesReplay202ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}

// WebhookDeliveriesReplayRange replays the deliveries of a time range.
func (s *Server) WebhookDeliveriesReplayRange(ctx context.Context, req gen.WebhookDeliveriesReplayRangeRequestObject) (gen.WebhookDeliveriesReplayRangeResponseObject, error) {
	if req.Body == nil {
		return nil, errors.New("the body is missing")
	}
	p, _ := auth.PrincipalFromContext(ctx)
	cmd := commands.ReplayDeliveryRange{EndpointID: req.Id.String(), From: req.Body.From, To: req.Body.To, Principal: p}
	if req.Body.Statuses != nil {
		for _, st := range *req.Body.Statuses {
			cmd.Statuses = append(cmd.Statuses, string(st))
		}
	}
	n, err := s.d.ReplayRange.Execute(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return gen.WebhookDeliveriesReplayRange202JSONResponse{
		Body:    gen.WebhookReplayResult{Count: int32(n)}, //nolint:gosec // At most 10000.
		Headers: gen.WebhookDeliveriesReplayRange202ResponseHeaders{CacheControl: "no-store", Pragma: "no-cache"},
	}, nil
}
