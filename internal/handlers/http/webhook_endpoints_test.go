package httpapi_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/techorionai/constellation-platform-go/auth"
	"github.com/techorionai/constellation-platform-go/egress"

	"github.com/techorionai/constellation-events/api/openapi"
	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/app/queries"
	"github.com/techorionai/constellation-events/internal/domain"
	httpapi "github.com/techorionai/constellation-events/internal/handlers/http"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
	"github.com/techorionai/constellation-events/resources/test/mock"
)

const (
	testID    = "00000000-0000-4000-8000-000000000001"
	writeS    = "events:webhook_endpoint:write"
	readS     = "events:webhook_endpoint:read"
	unknownID = "00000000-0000-4000-8000-0000000000ff"
)

type endpointEnv struct {
	h     http.Handler
	repo  *mock.Endpoints
	audit *mock.AuditWriter
}

func newEndpointEnv(t *testing.T) *endpointEnv {
	t.Helper()
	scopes, err := httpapi.NewScopeTable(openapi.Spec)
	if err != nil {
		t.Fatal(err)
	}
	rules, err := domain.NewEndpointRules(egress.Policy{}, false)
	if err != nil {
		t.Fatal(err)
	}
	env := &endpointEnv{repo: &mock.Endpoints{}, audit: &mock.AuditWriter{}}
	svc, err := commands.NewWebhookEndpoints(commands.WebhookEndpointsDeps{
		Repo: env.repo, Secrets: &mock.SecretStore{}, Tx: &mock.Transactor{}, Writer: env.audit, Events: &mock.EventWriter{},
		Rules: rules, Limiter: commands.NewRefusedLimiter(100, nil), MaxEndpoints: 100, NewID: func() string { return testID },
	})
	if err != nil {
		t.Fatal(err)
	}
	env.h = httpapi.New(httpapi.Deps{
		CreateEndpoint: svc.Create(), UpdateEndpoint: svc.Update(), DeleteEndpoint: svc.Delete(), EnableEndpoint: svc.Enable(),
		DisableEndpoint: svc.Disable(), RotateEndpoint: svc.RotateSecret(),
		GetEndpoint: queries.NewGetWebhookEndpoint(env.repo), ListEndpoints: queries.NewListWebhookEndpoints(env.repo),
		AuditDeniedEndpoint: svc.AuditDenied,
		MaxBodyBytes:        4 << 20,
		Scopes:              scopes,
		Verifier: fakeVerifier{
			"admin":  {ID: "a1", Type: auth.PrincipalUser, Scopes: []string{writeS, readS}},
			"reader": {ID: "r1", Type: auth.PrincipalUser, Scopes: []string{readS}},
			"none":   {ID: "n1", Type: auth.PrincipalUser},
		},
	}).Handler()
	return env
}

const createBody = `{"url":"https://hooks.example/h","eventTypes":["helpdesk.ticket.created"]}`

func (e *endpointEnv) seed(t *testing.T) {
	t.Helper()
	if rec := do(e.h, http.MethodPost, "/v1/webhook-endpoints", "admin", createBody); rec.Code != http.StatusCreated {
		t.Fatalf("seed: %d %s", rec.Code, rec.Body.String())
	}
}

type op struct {
	name, method, path, body string
	write                    bool
	hasID                    bool
	okStatus                 int
}

var endpointOps = []op{
	{"create", http.MethodPost, "/v1/webhook-endpoints", createBody, true, false, http.StatusCreated},
	{"list", http.MethodGet, "/v1/webhook-endpoints", "", false, false, http.StatusOK},
	{"get", http.MethodGet, "/v1/webhook-endpoints/{id}", "", false, true, http.StatusOK},
	{"update", http.MethodPatch, "/v1/webhook-endpoints/{id}", `{"description":"d"}`, true, true, http.StatusOK},
	{"delete", http.MethodDelete, "/v1/webhook-endpoints/{id}", "", true, true, http.StatusNoContent},
	{"enable", http.MethodPost, "/v1/webhook-endpoints/{id}/enable", "", true, true, http.StatusOK},
	{"disable", http.MethodPost, "/v1/webhook-endpoints/{id}/disable", "", true, true, http.StatusOK},
	{"rotate", http.MethodPost, "/v1/webhook-endpoints/{id}/rotate-secret", "", true, true, http.StatusOK},
}

func noStoreHeaders(t *testing.T, name string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Pragma") != "no-cache" {
		t.Errorf("%s: status %d: Cache-Control = %q, Pragma = %q", name, rec.Code,
			rec.Header().Get("Cache-Control"), rec.Header().Get("Pragma"))
	}
}

// U15: each of the 8 endpoint operations has the no-store headers on a success
// and on each error.
func TestU15_NoStoreHeaders(t *testing.T) {
	for _, o := range endpointOps {
		path := strings.ReplaceAll(o.path, "{id}", testID)
		t.Run(o.name+"/success", func(t *testing.T) {
			e := newEndpointEnv(t)
			e.seed(t)
			rec := do(e.h, o.method, path, "admin", o.body)
			if rec.Code != o.okStatus {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			noStoreHeaders(t, o.name, rec)
		})
		t.Run(o.name+"/401", func(t *testing.T) {
			e := newEndpointEnv(t)
			rec := do(e.h, o.method, path, "", o.body)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d", rec.Code)
			}
			noStoreHeaders(t, o.name, rec)
		})
		t.Run(o.name+"/403", func(t *testing.T) {
			e := newEndpointEnv(t)
			rec := do(e.h, o.method, path, "none", o.body)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d", rec.Code)
			}
			noStoreHeaders(t, o.name, rec)
		})
		t.Run(o.name+"/400", func(t *testing.T) {
			e := newEndpointEnv(t)
			var rec *httptest.ResponseRecorder
			switch {
			case o.hasID:
				rec = do(e.h, o.method, strings.ReplaceAll(o.path, "{id}", "not-a-uuid"), "admin", o.body)
			case o.method == http.MethodPost:
				rec = do(e.h, o.method, path, "admin", "{not json")
			default:
				rec = do(e.h, o.method, path+"?pageSize=0", "admin", "")
			}
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			noStoreHeaders(t, o.name, rec)
		})
		t.Run(o.name+"/503", func(t *testing.T) {
			e := newEndpointEnv(t)
			e.repo.Err = webhookendpoints.ErrUnavailable
			rec := do(e.h, o.method, path, "admin", o.body)
			if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
				t.Fatalf("status = %d", rec.Code)
			}
			noStoreHeaders(t, o.name, rec)
		})
		if o.hasID {
			t.Run(o.name+"/404", func(t *testing.T) {
				e := newEndpointEnv(t)
				rec := do(e.h, o.method, strings.ReplaceAll(o.path, "{id}", unknownID), "admin", o.body)
				if rec.Code != http.StatusNotFound || code(t, rec) != "webhook_endpoint_not_found" {
					t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
				}
				noStoreHeaders(t, o.name, rec)
			})
		}
	}
	for _, tc := range []struct{ name, method, path, body string }{
		{"create 422", http.MethodPost, "/v1/webhook-endpoints", `{"url":"http://hooks.example/h","eventTypes":["helpdesk.ticket.created"]}`},
		{"update 422", http.MethodPatch, "/v1/webhook-endpoints/" + testID, `{"url":"https://127.0.0.1/h"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEndpointEnv(t)
			e.seed(t)
			rec := do(e.h, tc.method, tc.path, "admin", tc.body)
			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			noStoreHeaders(t, tc.name, rec)
		})
	}
	// The 500 of a route with no scope table entry has the headers too.
	h := httpapi.New(httpapi.Deps{Scopes: httpapi.ScopeTable{}, Verifier: fakeVerifier{"admin": {ID: "a"}}}).Handler()
	rec := do(h, http.MethodGet, "/v1/webhook-endpoints", "admin", "")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	noStoreHeaders(t, "500", rec)
}

// The 6 write routes write one denied entry for a token with the read scope only.
func TestDeniedEntries(t *testing.T) {
	for _, o := range endpointOps {
		if !o.write {
			continue
		}
		t.Run(o.name, func(t *testing.T) {
			e := newEndpointEnv(t)
			e.seed(t)
			before := len(e.audit.Entries())
			rec := do(e.h, o.method, strings.ReplaceAll(o.path, "{id}", testID), "reader", o.body)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d", rec.Code)
			}
			entries := e.audit.Entries()
			if len(entries) != before+1 || string(entries[before].Result) != "denied" {
				t.Fatalf("entries = %+v", entries)
			}
			if o.hasID && (entries[before].Target == nil || entries[before].Target.ID != testID || entries[before].Target.Type != "webhook_endpoint") {
				t.Fatalf("target = %+v", entries[before].Target)
			}
		})
	}
	// A read route writes no entry.
	e := newEndpointEnv(t)
	if rec := do(e.h, http.MethodGet, "/v1/webhook-endpoints/"+testID, "none", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d", rec.Code)
	}
	if n := len(e.audit.Entries()); n != 0 {
		t.Fatalf("entries = %d", n)
	}
}

// An update with null deletes the description and the filter.
func TestUpdateNull(t *testing.T) {
	e := newEndpointEnv(t)
	body := `{"url":"https://hooks.example/h","description":"d","eventTypes":["helpdesk.ticket.created"],"filter":"event.type == 'x.y.z'"}`
	if rec := do(e.h, http.MethodPost, "/v1/webhook-endpoints", "admin", body); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body.String())
	}
	rec := do(e.h, http.MethodPatch, "/v1/webhook-endpoints/"+testID, "admin", `{"description":null,"filter":null}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("update: %d %s", rec.Code, rec.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["description"]; ok {
		t.Errorf("description = %v", got["description"])
	}
	if _, ok := got["filter"]; ok {
		t.Errorf("filter = %v", got["filter"])
	}
	if _, ok := got["secret"]; ok {
		t.Error("an update response has a secret")
	}
	// A url that is null is not valid.
	rec = do(e.h, http.MethodPatch, "/v1/webhook-endpoints/"+testID, "admin", `{"url":null}`)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("url null: %d", rec.Code)
	}
}

// U16: the 4 delivery operations give 501.
func TestU16_DeliveriesNotImplemented(t *testing.T) {
	h := httpapi.New(httpapi.Deps{
		MaxBodyBytes: 1 << 20,
		Scopes: httpapi.ScopeTable{
			"GET /v1/webhook-endpoints/{id}/deliveries":                      {"events:webhook_delivery:read"},
			"GET /v1/webhook-endpoints/{id}/deliveries/{deliveryId}":         {"events:webhook_delivery:read"},
			"POST /v1/webhook-endpoints/{id}/deliveries/{deliveryId}/replay": {"events:webhook_delivery:replay"},
			"POST /v1/webhook-endpoints/{id}/deliveries/replay":              {"events:webhook_delivery:replay"},
		},
		Verifier: fakeVerifier{"d": {ID: "d1", Type: auth.PrincipalUser, Scopes: []string{"events:webhook_delivery:read", "events:webhook_delivery:replay"}}},
	}).Handler()
	for _, r := range [][2]string{
		{http.MethodGet, "/v1/webhook-endpoints/" + testID + "/deliveries"},
		{http.MethodGet, "/v1/webhook-endpoints/" + testID + "/deliveries/" + unknownID},
		{http.MethodPost, "/v1/webhook-endpoints/" + testID + "/deliveries/" + unknownID + "/replay"},
		{http.MethodPost, "/v1/webhook-endpoints/" + testID + "/deliveries/replay"},
	} {
		body := ""
		if strings.HasSuffix(r[1], "/deliveries/replay") {
			body = `{"from":"2026-01-01T00:00:00Z","to":"2026-01-02T00:00:00Z"}`
		}
		rec := do(h, r[0], r[1], "d", body)
		if rec.Code != http.StatusNotImplemented || code(t, rec) != "not_implemented" {
			t.Errorf("%s %s: status = %d, body = %s", r[0], r[1], rec.Code, rec.Body.String())
		}
	}
}

// R4: a key with another case or an unknown key gives 400 and no change.
func TestUpdateKeyCase(t *testing.T) {
	for _, body := range []string{`{"Filter":null}`, `{"URL":"https://hooks.example/x"}`, `{"other":1}`} {
		e := newEndpointEnv(t)
		e.seed(t)
		before := len(e.audit.Entries())
		rec := do(e.h, http.MethodPatch, "/v1/webhook-endpoints/"+testID, "admin", body)
		if rec.Code != http.StatusBadRequest || code(t, rec) != "invalid_request" {
			t.Fatalf("%s: status = %d, body = %s", body, rec.Code, rec.Body.String())
		}
		if len(e.audit.Entries()) != before {
			t.Fatalf("%s: the request wrote an audit entry", body)
		}
	}
}

// R6: a body of more than 1 MiB gives 413.
func TestEndpointBodyTooLarge(t *testing.T) {
	e := newEndpointEnv(t)
	body := `{"url":"https://hooks.example/h","description":"` + strings.Repeat("a", 2<<20) + `"}`
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/v1/webhook-endpoints"},
		{http.MethodPatch, "/v1/webhook-endpoints/" + testID},
	} {
		rec := do(e.h, tc.method, tc.path, "admin", body)
		if rec.Code != http.StatusRequestEntityTooLarge || code(t, rec) != "content_too_large" {
			t.Fatalf("%s: status = %d, body = %.200s", tc.method, rec.Code, rec.Body.String())
		}
	}
}
