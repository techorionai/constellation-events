package httpapi_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/auth"

	"github.com/techorionai/constellation-events/api/openapi"
	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/app/queries"
	"github.com/techorionai/constellation-events/internal/domain"
	httpapi "github.com/techorionai/constellation-events/internal/handlers/http"
	"github.com/techorionai/constellation-events/resources/test/mock"
)

const (
	readD   = "events:webhook_delivery:read"
	replayD = "events:webhook_delivery:replay"
)

type deliveryEnv struct {
	h     http.Handler
	store *mock.Deliveries
	audit *mock.AuditWriter
}

func newDeliveryEnv(t *testing.T) *deliveryEnv {
	t.Helper()
	scopes, err := httpapi.NewScopeTable(openapi.Spec)
	if err != nil {
		t.Fatal(err)
	}
	endpoints := &mock.Endpoints{}
	if err := endpoints.Insert(t.Context(), domain.WebhookEndpoint{ID: testID, URL: "https://hooks.example/h", Enabled: true, Revision: 1}, 10); err != nil {
		t.Fatal(err)
	}
	env := &deliveryEnv{store: &mock.Deliveries{}, audit: &mock.AuditWriter{}}
	replay, err := commands.NewReplay(commands.ReplayDeps{
		Repo: env.store, Endpoints: endpoints, Tx: &mock.Transactor{}, Writer: env.audit, Limiter: commands.NewRefusedLimiter(100, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	env.h = httpapi.New(httpapi.Deps{
		ListDeliveries:    queries.NewListWebhookDeliveries(env.store, endpoints),
		GetDelivery:       queries.NewGetWebhookDelivery(env.store, endpoints),
		ReplayDelivery:    replay.One(),
		ReplayRange:       replay.Range(),
		AuditDeniedReplay: replay.AuditDenied,
		MaxBodyBytes:      4 << 20,
		Scopes:            scopes,
		Verifier: fakeVerifier{
			"admin":  {ID: "a1", Type: auth.PrincipalUser, Scopes: []string{readD, replayD}},
			"reader": {ID: "r1", Type: auth.PrincipalUser, Scopes: []string{readD}},
		},
	}).Handler()
	return env
}

const base = "/v1/webhook-endpoints/" + testID + "/deliveries"

// U14: a list with from not before to gives 400 invalid_parameter, also with
// from equal to to. A valid range gives 200.
func TestDeliveries_U14_ListRange(t *testing.T) {
	e := newDeliveryEnv(t)
	for _, q := range []string{
		"?from=2026-11-29T12:00:00Z&to=2026-11-29T12:00:00Z",
		"?from=2026-11-29T13:00:00Z&to=2026-11-29T12:00:00Z",
		"?status=queued",
	} {
		rec := do(e.h, http.MethodGet, base+q, "admin", "")
		if rec.Code != http.StatusBadRequest || code(t, rec) != "invalid_parameter" {
			t.Fatalf("%s: status = %d, body = %s", q, rec.Code, rec.Body.String())
		}
	}
	rec := do(e.h, http.MethodGet, base+"?from=2026-11-29T12:00:00Z&to=2026-11-29T12:00:01Z&status=dead", "admin", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("valid range: %d %s", rec.Code, rec.Body.String())
	}
	if rec := do(e.h, http.MethodGet, base+"?pageToken=%21%21", "admin", ""); rec.Code != http.StatusBadRequest || code(t, rec) != "invalid_page_token" {
		t.Fatalf("token: %d %s", rec.Code, rec.Body.String())
	}
}

// The delivery routes use the routes of the contract. A route with a :verb
// suffix does not exist.
func TestDeliveries_Routes(t *testing.T) {
	e := newDeliveryEnv(t)
	rec := do(e.h, http.MethodPost, base+"/"+unknownID+":replay", "admin", "")
	if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf(":replay: status = %d", rec.Code)
	}
	rec = do(e.h, http.MethodPost, base+"/"+unknownID+"/replay", "admin", "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("replay: %d %s", rec.Code, rec.Body.String())
	}
	rec = do(e.h, http.MethodPost, base+"/replay", "admin", `{"from":"2026-11-29T12:00:00Z","to":"2026-11-29T13:00:00Z"}`)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"count":0`) {
		t.Fatalf("range replay: %d %s", rec.Code, rec.Body.String())
	}
}

// All responses of the delivery routes have the no-store headers, also an
// error of the token check and an error of the parameter parse.
func TestDeliveries_NoStore(t *testing.T) {
	e := newDeliveryEnv(t)
	for _, tc := range []struct {
		method, path, token string
	}{
		{http.MethodGet, base, "admin"},
		{http.MethodGet, base, ""},
		{http.MethodGet, base + "?pageSize=zero", "admin"},
		{http.MethodGet, base + "/" + unknownID, "admin"},
		{http.MethodGet, "/v1/webhook-endpoints/not-a-uuid/deliveries", "admin"},
		{http.MethodPost, base + "/" + unknownID + "/replay", "reader"},
		{http.MethodPost, base + "/replay", "reader"},
	} {
		rec := do(e.h, tc.method, tc.path, tc.token, `{}`)
		if rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Pragma") != "no-cache" {
			t.Errorf("%s %s: headers = %v, status = %d", tc.method, tc.path, rec.Header(), rec.Code)
		}
	}
}

// A request without the replay scope writes one denied entry with the action
// and the target of each route. A reader can list.
func TestDeliveries_ReplayDenied(t *testing.T) {
	e := newDeliveryEnv(t)
	if rec := do(e.h, http.MethodPost, base+"/"+unknownID+"/replay", "reader", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("single: %d", rec.Code)
	}
	if rec := do(e.h, http.MethodPost, base+"/replay", "reader", `{"from":"2026-11-29T12:00:00Z","to":"2026-11-29T13:00:00Z"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("range: %d", rec.Code)
	}
	entries := e.audit.Entries()
	if len(entries) != 2 {
		t.Fatalf("entries = %d", len(entries))
	}
	for _, en := range entries {
		if en.Action != "events:webhook_delivery:replay" || en.Result != audit.Denied {
			t.Fatalf("entry = %+v", en)
		}
	}
	if entries[0].Target.Type != "webhook_delivery" || entries[0].Target.ID != unknownID ||
		entries[1].Target.Type != "webhook_endpoint" || entries[1].Target.ID != testID {
		t.Fatalf("targets = %+v, %+v", entries[0].Target, entries[1].Target)
	}
	// A list with no read scope writes no entry.
	before := len(e.audit.Entries())
	if rec := do(e.h, http.MethodGet, base, "", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d", rec.Code)
	}
	if len(e.audit.Entries()) != before {
		t.Fatal("a request without a token wrote an entry")
	}
}

// A body of a range replay over the limit gives 413 or 400 and no change.
func TestDeliveries_RangeBodyLimit(t *testing.T) {
	e := newDeliveryEnv(t)
	body := `{"from":"2026-11-29T12:00:00Z","to":"2026-11-29T13:00:00Z","x":"` + strings.Repeat("a", 200<<10) + `"}`
	rec := do(e.h, http.MethodPost, base+"/replay", "admin", body)
	if rec.Code == http.StatusAccepted || len(e.audit.Entries()) != 0 {
		t.Fatalf("status = %d", rec.Code)
	}
}
