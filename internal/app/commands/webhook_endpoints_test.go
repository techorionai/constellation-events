package commands_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/auth"
	"github.com/techorionai/constellation-platform-go/egress"

	"github.com/techorionai/constellation-events/internal/app/commands"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
	"github.com/techorionai/constellation-events/resources/test/mock"
)

type epFixture struct {
	svc     *commands.WebhookEndpoints
	repo    *mock.Endpoints
	secrets *mock.SecretStore
	audit   *mock.AuditWriter
	events  *mock.EventWriter
}

func newEPFixture(t *testing.T) *epFixture {
	t.Helper()
	rules, err := domain.NewEndpointRules(egress.Policy{}, false)
	if err != nil {
		t.Fatal(err)
	}
	f := &epFixture{repo: &mock.Endpoints{}, secrets: &mock.SecretStore{}, audit: &mock.AuditWriter{}, events: &mock.EventWriter{}}
	n := 0
	secretN := 0
	f.svc, err = commands.NewWebhookEndpoints(commands.WebhookEndpointsDeps{
		Repo: f.repo, Secrets: f.secrets, Tx: &mock.Transactor{}, Writer: f.audit, Events: f.events, Rules: rules,
		Limiter: commands.NewRefusedLimiter(100, nil), MaxEndpoints: 100, SecretGrace: 24 * time.Hour,
		Now: func() time.Time { return time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC) },
		NewID: func() string {
			n++
			return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
		},
		NewSecret: func() string { secretN++; return fmt.Sprintf("whsec_secret%d", secretN) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

var admin = auth.Principal{ID: "admin-1", Type: auth.PrincipalUser, Scopes: []string{"events:webhook_endpoint:write"}}

func (f *epFixture) create(t *testing.T, url string) commands.WebhookEndpointWithSecret {
	t.Helper()
	res, err := f.svc.Create().Execute(context.Background(), commands.CreateWebhookEndpoint{
		URL: url, EventTypes: []string{"helpdesk.ticket.created"}, Principal: admin,
	})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// U11: a failing secrets port gives an error, no event, and no audit entry.
func TestU11_CreateSecretFails(t *testing.T) {
	f := newEPFixture(t)
	f.secrets.PutErr = errors.New("secrets down")
	_, err := f.svc.Create().Execute(context.Background(), commands.CreateWebhookEndpoint{
		URL: "https://hooks.example/h", EventTypes: []string{"helpdesk.ticket.created"}, Principal: admin,
	})
	if err == nil {
		t.Fatal("want an error")
	}
	if len(f.events.Events()) != 0 || len(f.audit.Entries()) != 0 {
		t.Fatalf("events = %d, entries = %d", len(f.events.Events()), len(f.audit.Entries()))
	}
}

// U9: an update with the same values changes nothing and writes nothing.
func TestU9_UpdateNoChange(t *testing.T) {
	f := newEPFixture(t)
	e := f.create(t, "https://hooks.example/h").Endpoint
	before := len(f.audit.Entries())
	got, err := f.svc.Update().Execute(context.Background(), commands.UpdateWebhookEndpoint{
		ID: e.ID, URL: commands.Patch[string]{Set: true, Value: e.URL},
		EventTypes: commands.Patch[[]string]{Set: true, Value: e.EventTypes}, Principal: admin,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != e.Revision || len(f.audit.Entries()) != before || len(f.events.Events()) != 1 {
		t.Fatalf("revision = %d, entries = %d, events = %d", got.Revision, len(f.audit.Entries()), len(f.events.Events()))
	}
}

// U10: enable of an enabled endpoint changes nothing.
func TestU10_EnableEnabled(t *testing.T) {
	f := newEPFixture(t)
	e := f.create(t, "https://hooks.example/h").Endpoint
	got, err := f.svc.Enable().Execute(context.Background(), commands.EndpointRef{ID: e.ID, Principal: admin})
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != e.Revision || len(f.events.Events()) != 1 || len(f.audit.Entries()) != 1 {
		t.Fatalf("revision = %d, events = %d, entries = %d", got.Revision, len(f.events.Events()), len(f.audit.Entries()))
	}
	// Two disable calls write one event.
	for range 2 {
		if _, err := f.svc.Disable().Execute(context.Background(), commands.EndpointRef{ID: e.ID, Principal: admin}); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.events.Events()) != 2 {
		t.Fatalf("events = %d", len(f.events.Events()))
	}
}

// U12: an update with a new URL and the same filter names the URL only.
func TestU12_ChangedFields(t *testing.T) {
	f := newEPFixture(t)
	filter := `event.type == "x.y.z"`
	res, err := f.svc.Create().Execute(context.Background(), commands.CreateWebhookEndpoint{
		URL: "https://hooks.example/h", EventTypes: []string{"helpdesk.ticket.created"}, Filter: &filter, Principal: admin,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Update().Execute(context.Background(), commands.UpdateWebhookEndpoint{
		ID: res.Endpoint.ID, URL: commands.Patch[string]{Set: true, Value: "https://other.example/h"},
		Filter: commands.Patch[string]{Set: true, Value: filter}, Principal: admin,
	}); err != nil {
		t.Fatal(err)
	}
	ev := f.events.Events()
	data, _ := json.Marshal(ev[len(ev)-1].Data)
	if string(data) != `{"changedFields":["url"],"endpointId":"`+res.Endpoint.ID+`"}` {
		t.Fatalf("data = %s", data)
	}
	if ev[len(ev)-1].Type != commands.EventEndpointUpdated {
		t.Fatalf("type = %s", ev[len(ev)-1].Type)
	}
}

// U13: no audit entry has the user info or the query of a URL.
func TestU13_AuditHasNoQuery(t *testing.T) {
	f := newEPFixture(t)
	_, err := f.svc.Create().Execute(context.Background(), commands.CreateWebhookEndpoint{ //nolint:gosec // The test URL has fake user info.
		URL: "https://u:p@h/x?token=abc", EventTypes: []string{"helpdesk.ticket.created"}, Principal: admin,
	})
	if _, ok := apperrors.AsValidationError(err); !ok {
		t.Fatalf("err = %v", err)
	}
	f.create(t, "https://h/x?token=abc")
	entries := f.audit.Entries()
	if len(entries) != 2 || entries[0].Result != audit.Invalid || entries[1].Result != audit.Success {
		t.Fatalf("entries = %+v", entries)
	}
	if entries[1].Details["url"] != "https://h" {
		t.Fatalf("url = %v", entries[1].Details["url"])
	}
	all, _ := json.Marshal(entries)
	for _, bad := range []string{"token=abc", "u:p", "?"} {
		if strings.Contains(string(all), bad) {
			t.Errorf("the entries have %q: %s", bad, all)
		}
	}
}

// U14: two rotations in the grace time keep the secret of the first rotation
// as the previous secret.
func TestU14_RotateTwice(t *testing.T) {
	f := newEPFixture(t)
	created := f.create(t, "https://hooks.example/h")
	r1, err := f.svc.RotateSecret().Execute(context.Background(), commands.EndpointRef{ID: created.Endpoint.ID, Principal: admin})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := f.svc.RotateSecret().Execute(context.Background(), commands.EndpointRef{ID: created.Endpoint.ID, Principal: admin})
	if err != nil {
		t.Fatal(err)
	}
	prev, _ := f.secrets.Get(context.Background(), created.Endpoint.ID, domain.SlotPrevious)
	cur, _ := f.secrets.Get(context.Background(), created.Endpoint.ID, domain.SlotCurrent)
	if prev != r1.Secret || cur != r2.Secret || r1.Secret == created.Secret || r1.Secret == r2.Secret {
		t.Fatalf("previous = %q, current = %q, r1 = %q, r2 = %q", prev, cur, r1.Secret, r2.Secret)
	}
	want := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	if r2.Endpoint.PreviousSecretExpiresAt == nil || !r2.Endpoint.PreviousSecretExpiresAt.Equal(want) {
		t.Fatalf("expires = %v", r2.Endpoint.PreviousSecretExpiresAt)
	}
}

// Delete removes the row and both secrets. An unknown ID gives the 404 problem.
func TestDeleteAndNotFound(t *testing.T) {
	f := newEPFixture(t)
	c := f.create(t, "https://hooks.example/h")
	if _, err := f.svc.RotateSecret().Execute(context.Background(), commands.EndpointRef{ID: c.Endpoint.ID, Principal: admin}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Delete().Execute(context.Background(), commands.EndpointRef{ID: c.Endpoint.ID, Principal: admin}); err != nil {
		t.Fatal(err)
	}
	for _, slot := range []string{domain.SlotCurrent, domain.SlotPrevious} {
		if _, err := f.secrets.Get(context.Background(), c.Endpoint.ID, slot); !errors.Is(err, webhookendpoints.ErrNotFound) {
			t.Fatalf("slot %s: %v", slot, err)
		}
	}
	before := len(f.audit.Entries())
	_, err := f.svc.Delete().Execute(context.Background(), commands.EndpointRef{ID: c.Endpoint.ID, Principal: admin})
	if pe, ok := apperrors.AsProblem(err); !ok || pe.Status != 404 || pe.Code != "webhook_endpoint_not_found" {
		t.Fatalf("err = %v", err)
	}
	if len(f.audit.Entries()) != before {
		t.Fatal("a 404 wrote an entry")
	}
}

// The limit gives 422 limit_exceeded and an invalid entry.
func TestCreateLimit(t *testing.T) {
	rules, _ := domain.NewEndpointRules(egress.Policy{}, false)
	w := &mock.AuditWriter{}
	svc, err := commands.NewWebhookEndpoints(commands.WebhookEndpointsDeps{
		Repo: &mock.Endpoints{}, Secrets: &mock.SecretStore{}, Tx: &mock.Transactor{}, Writer: w, Events: &mock.EventWriter{}, Rules: rules,
		Limiter: commands.NewRefusedLimiter(100, nil), MaxEndpoints: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := commands.CreateWebhookEndpoint{URL: "https://hooks.example/h", EventTypes: []string{"helpdesk.ticket.created"}, Principal: admin}
	if _, err := svc.Create().Execute(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	_, err = svc.Create().Execute(context.Background(), cmd)
	ve, ok := apperrors.AsValidationError(err)
	if !ok || ve.Code != "limit_exceeded" {
		t.Fatalf("err = %v", err)
	}
	if e := w.Entries(); len(e) != 2 || e[1].Result != audit.Invalid {
		t.Fatalf("entries = %+v", e)
	}
}

// A type that the catalog does not know gives one field error for each type.
func TestCreateUnknownTypes(t *testing.T) {
	f := newEPFixture(t)
	f.repo.Unknown = map[string]bool{"a.b.c": true, "d.e.f": true}
	_, err := f.svc.Create().Execute(context.Background(), commands.CreateWebhookEndpoint{
		URL: "https://hooks.example/h", EventTypes: []string{"a.b.c", "x.y.z", "d.e.f"}, Principal: admin,
	})
	ve, ok := apperrors.AsValidationError(err)
	if !ok || ve.Code != "unknown_event_type" || len(ve.Fields) != 2 || ve.Fields[0].Field != "/eventTypes/0" || ve.Fields[1].Field != "/eventTypes/2" {
		t.Fatalf("err = %#v", ve)
	}
}

// A store that is not available gives the 503 problem.
func TestUnavailable(t *testing.T) {
	f := newEPFixture(t)
	f.repo.Err = webhookendpoints.ErrUnavailable
	_, err := f.svc.Update().Execute(context.Background(), commands.UpdateWebhookEndpoint{ID: "00000000-0000-4000-8000-000000000001", Principal: admin})
	if pe, ok := apperrors.AsProblem(err); !ok || pe.Status != 503 {
		t.Fatalf("err = %v", err)
	}
}

// R8: a rotation succeeds if the current secret cannot be opened. It skips the
// previous slot and stores the new secret.
func TestRotateUnreadableSecret(t *testing.T) {
	f := newEPFixture(t)
	c := f.create(t, "https://hooks.example/h")
	f.secrets.GetErr = webhookendpoints.ErrUnreadable
	res, err := f.svc.RotateSecret().Execute(context.Background(), commands.EndpointRef{ID: c.Endpoint.ID, Principal: admin})
	if err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if res.Secret == "" || res.Secret == c.Secret || res.Endpoint.PreviousSecretExpiresAt != nil {
		t.Fatalf("result = %+v", res)
	}
	f.secrets.GetErr = nil
	if cur, err := f.secrets.Get(context.Background(), c.Endpoint.ID, domain.SlotCurrent); err != nil || cur != res.Secret {
		t.Fatalf("current = %q, err = %v", cur, err)
	}
	// Another error of the store still fails the rotation.
	f.secrets.GetErr = webhookendpoints.ErrUnavailable
	if _, err := f.svc.RotateSecret().Execute(context.Background(), commands.EndpointRef{ID: c.Endpoint.ID, Principal: admin}); err == nil {
		t.Fatal("rotate with an unavailable store gave no error")
	}
}
