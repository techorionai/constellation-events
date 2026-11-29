//go:build integration

package services_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	platformconfig "github.com/techorionai/constellation-platform-go/config"
	"github.com/techorionai/constellation-platform-go/migrate"
	migratepg "github.com/techorionai/constellation-platform-go/migrate/postgres"
	"github.com/techorionai/constellation-platform-go/retention"
	"github.com/techorionai/constellation-platform-go/secrets"
	secretspg "github.com/techorionai/constellation-platform-go/secrets/postgres"
	valkeygo "github.com/valkey-io/valkey-go"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/internal/services"
	"github.com/techorionai/constellation-events/migrations"
	"github.com/techorionai/constellation-events/resources/test/testserver"
)

const (
	eventStream  = "events.stream:events"
	writeScope   = "events:webhook_endpoint:write"
	readEPScope  = "events:webhook_endpoint:read"
	whClient     = "webhook-admin-svc"
	hookURL      = "https://hooks.example/h"
	endpointsURL = "/v1/webhook-endpoints"
)

// streamEvent is the CloudEvent of a stream entry.
type streamEvent struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Subject   string          `json:"subject"`
	Actor     string          `json:"actor"`
	ActorType string          `json:"actortype"`
	Data      json.RawMessage `json:"data"`
	streamID  string
}

// eventReader reads the entries of the event stream after its start.
type eventReader struct {
	t      *testing.T
	client valkeygo.Client
	after  string
}

func newEventReader(t *testing.T) *eventReader {
	t.Helper()
	c := env.ValkeyAdmin(t)
	r := &eventReader{t: t, client: c, after: "0-0"}
	res, err := c.Do(context.Background(), c.B().Xrevrange().Key(eventStream).End("+").Start("-").Count(1).Build()).AsXRange()
	if err == nil && len(res) == 1 {
		r.after = res[0].ID
	}
	return r
}

func (r *eventReader) read() []streamEvent {
	r.t.Helper()
	entries, err := r.client.Do(context.Background(),
		r.client.B().Xrange().Key(eventStream).Start("("+r.after).End("+").Build()).AsXRange()
	if err != nil && !valkeygo.IsValkeyNil(err) {
		r.t.Fatalf("read the event stream: %v", err)
	}
	var out []streamEvent
	for _, e := range entries {
		var ev streamEvent
		if err := json.Unmarshal([]byte(e.FieldValues["event"]), &ev); err != nil {
			r.t.Fatalf("event %q is not JSON: %v", e.FieldValues["event"], err)
		}
		ev.streamID = e.ID
		out = append(out, ev)
	}
	return out
}

func (r *eventReader) wait(n int) []streamEvent {
	r.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := r.read()
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("the event stream has %d events after 30 seconds, want %d", len(got), n)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (r *eventReader) settle() []streamEvent {
	time.Sleep(1500 * time.Millisecond)
	return r.read()
}

// whServer starts a service and registers two types of the app helpdesk.
func whServer(t *testing.T, opts ...testserver.Option) *testserver.Server {
	t.Helper()
	srv := started(t, opts...)
	registerOK(t, srv, "helpdesk-svc", "helpdesk", newType("helpdesk.ticket.created"), newType("helpdesk.ticket.closed"))
	return srv
}

// wh sends a request with a token of the webhook admin client. Without scopes,
// the token has the read and the write scope.
func wh(t *testing.T, srv *testserver.Server, method, path string, body any, scopes ...string) testserver.Response {
	t.Helper()
	if len(scopes) == 0 {
		scopes = []string{writeScope, readEPScope}
	}
	var data []byte
	switch b := body.(type) {
	case nil:
	case string:
		data = []byte(b)
	default:
		var err error
		if data, err = json.Marshal(b); err != nil {
			t.Fatal(err)
		}
	}
	return srv.Do(t, method, path, env.Token(t, whClient, "events", scopes...), data)
}

type endpointBody struct {
	ID                      string     `json:"id"`
	URL                     string     `json:"url"`
	Description             *string    `json:"description"`
	EventTypes              []string   `json:"eventTypes"`
	Filter                  *string    `json:"filter"`
	Enabled                 bool       `json:"enabled"`
	DisabledReason          *string    `json:"disabledReason"`
	SecretRotatedAt         *time.Time `json:"secretRotatedAt"`
	PreviousSecretExpiresAt *time.Time `json:"previousSecretExpiresAt"`
	Revision                int        `json:"revision"`
	Secret                  string     `json:"secret"`
}

func createBody(extra map[string]any) map[string]any {
	b := map[string]any{"url": hookURL, "eventTypes": []string{"helpdesk.ticket.created"}}
	for k, v := range extra {
		b[k] = v
	}
	return b
}

func createEndpoint(t *testing.T, srv *testserver.Server, extra map[string]any) endpointBody {
	t.Helper()
	resp := wh(t, srv, http.MethodPost, endpointsURL, createBody(extra))
	if resp.Status != http.StatusCreated {
		t.Fatalf("create: status = %d, body = %s", resp.Status, resp.Body)
	}
	var e endpointBody
	resp.JSON(t, &e)
	return e
}

func pool(t *testing.T, srv *testserver.Server) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(context.Background(), srv.DB.URL.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func count(t *testing.T, srv *testserver.Server, query string, args ...any) int {
	t.Helper()
	var n int
	conn := connect(t, srv)
	defer func() { _ = conn.Close(context.Background()) }()
	if err := conn.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func secretService(t *testing.T, srv *testserver.Server) *secrets.Service {
	t.Helper()
	ring, err := secrets.NewKeyRing(srv.Config.Secrets)
	if err != nil {
		t.Fatal(err)
	}
	return secrets.NewService(ring, secretspg.NewRepository(pool(t, srv)))
}

// I1: PostgreSQL connections that stop during use give 503 with Retry-After.
func TestWH_I1_ConnectionClosed(t *testing.T) {
	srv := whServer(t)
	admin := connect(t, srv)
	got503 := false
	for range 10 {
		if _, err := admin.Exec(context.Background(),
			`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`, srv.DB.Name); err != nil {
			t.Fatal(err)
		}
		resp := wh(t, srv, http.MethodGet, endpointsURL, nil)
		if resp.Status == http.StatusServiceUnavailable {
			if resp.Code(t) != "unavailable" || resp.Header.Get("Retry-After") == "" {
				t.Fatalf("body = %s, Retry-After = %q", resp.Body, resp.Header.Get("Retry-After"))
			}
			got503 = true
			break
		}
	}
	if !got503 {
		t.Fatal("no request gave 503 after the connections stopped")
	}
}

// I2: the migrations run over the data of the version v0.2.1 and keep it.
func TestWH_I2_MigrationsKeepData(t *testing.T) {
	db := env.NewDB(t)
	ctx := context.Background()
	p, err := pgxpool.New(ctx, db.URL.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	old := fstest.MapFS{}
	for _, name := range []string{"0001_event_catalog.up.sql", "0001_event_catalog.down.sql"} {
		data, err := fs.ReadFile(migrations.Files, name)
		if err != nil {
			t.Fatal(err)
		}
		old[name] = &fstest.MapFile{Data: data}
	}
	m, err := migratepg.NewMigrator(p, old, migratepg.MigratorOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migrate.Run(ctx, migratepg.NewLocker(p, ""), m, migrate.Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, `INSERT INTO registrations (app, source, version, hash, registered_at, registered_by)
		VALUES ('old', '/old', 3, '\x00', now(), 'old-client')`); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, `INSERT INTO event_types (type, app, description, data_schema, deprecated, created_at, updated_at)
		VALUES ('old.thing.done', 'old', 'Old.', '{"type":"object"}', false, now(), now())`); err != nil {
		t.Fatal(err)
	}
	srv := started(t, testserver.WithDB(db))
	if n := count(t, srv, `SELECT count(*) FROM webhook_endpoints`); n != 0 {
		t.Fatalf("endpoints = %d", n)
	}
	var version int
	if err := connect(t, srv).QueryRow(ctx, `SELECT version FROM registrations WHERE app = 'old'`).Scan(&version); err != nil || version != 3 {
		t.Fatalf("version = %d, err = %v", version, err)
	}
	if n := count(t, srv, `SELECT count(*) FROM event_types WHERE app = 'old' AND type = 'old.thing.done'`); n != 1 {
		t.Fatalf("old type rows = %d", n)
	}
}

// I3: a create gives the secret one time, and the store has it as ciphertext.
func TestWH_I3_CreateSecret(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, nil)
	if !strings.HasPrefix(e.Secret, "whsec_") || !e.Enabled || e.Revision != 1 || e.ID == "" {
		t.Fatalf("endpoint = %+v", e)
	}
	conn := connect(t, srv)
	var ciphertext []byte
	if err := conn.QueryRow(context.Background(),
		`SELECT ciphertext FROM platform_secrets WHERE name = $1`, "webhooks/"+e.ID+"/current").Scan(&ciphertext); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(ciphertext, []byte(e.Secret)) || bytes.Contains(ciphertext, []byte(strings.TrimPrefix(e.Secret, "whsec_"))) {
		t.Fatal("the store has the secret as plain text")
	}
	var row string
	if err := conn.QueryRow(context.Background(), `SELECT row_to_json(w)::text FROM webhook_endpoints w WHERE id = $1`, e.ID).Scan(&row); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(row, e.Secret) || strings.Contains(row, strings.TrimPrefix(e.Secret, "whsec_")) {
		t.Fatalf("the row has the secret: %s", row)
	}
	value, err := secretService(t, srv).Get(context.Background(), "webhooks/"+e.ID+"/current")
	if err != nil || string(value) != e.Secret {
		t.Fatalf("stored secret = %q, err = %v", value, err)
	}
}

// I4: get and list never have the secret.
func TestWH_I4_NoSecretOnRead(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, nil)
	for _, path := range []string{endpointsURL + "/" + e.ID, endpointsURL} {
		resp := wh(t, srv, http.MethodGet, path, nil, readEPScope)
		if resp.Status != http.StatusOK || bytes.Contains(resp.Body, []byte(e.Secret)) || bytes.Contains(resp.Body, []byte(`"secret"`)) {
			t.Fatalf("%s: status = %d, body = %s", path, resp.Status, resp.Body)
		}
		if !bytes.Contains(resp.Body, []byte(hookURL)) {
			t.Fatalf("%s: the body has no URL: %s", path, resp.Body)
		}
		if resp.Header.Get("Cache-Control") != "no-store" || resp.Header.Get("Pragma") != "no-cache" {
			t.Fatalf("%s: headers = %v", path, resp.Header)
		}
	}
}

// I5: an unknown type and a removed type give 422 with two field errors.
func TestWH_I5_UnknownTypes(t *testing.T) {
	srv := whServer(t)
	registerOK(t, srv, "helpdesk-svc", "helpdesk", newType("helpdesk.ticket.created"))
	resp := wh(t, srv, http.MethodPost, endpointsURL, createBody(map[string]any{
		"eventTypes": []string{"helpdesk.ticket.created", "nobody.thing.done", "helpdesk.ticket.closed"},
	}))
	if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != "unknown_event_type" {
		t.Fatalf("status = %d, body = %s", resp.Status, resp.Body)
	}
	var p struct {
		Errors []struct{ Field, Code string } `json:"errors"`
	}
	resp.JSON(t, &p)
	if len(p.Errors) != 2 || p.Errors[0].Field != "/eventTypes/1" || p.Errors[1].Field != "/eventTypes/2" {
		t.Fatalf("errors = %+v", p.Errors)
	}
}

// I6: the 101st endpoint gives 422 limit_exceeded with the default limit.
func TestWH_I6_Limit(t *testing.T) {
	srv := whServer(t)
	for range 100 {
		createEndpoint(t, srv, nil)
	}
	resp := wh(t, srv, http.MethodPost, endpointsURL, createBody(nil))
	if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != "limit_exceeded" {
		t.Fatalf("status = %d, body = %s", resp.Status, resp.Body)
	}
}

// I7: two parallel creates at the limit minus 1 give one 201 and one 422.
func TestWH_I7_ParallelLimit(t *testing.T) {
	srv := whServer(t, testserver.WithConfigure(func(c *config.Config) { c.Webhooks.MaxEndpoints = 4 }))
	for range 3 {
		createEndpoint(t, srv, nil)
	}
	var wg sync.WaitGroup
	statuses := make([]int, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses[i] = wh(t, srv, http.MethodPost, endpointsURL, createBody(nil)).Status
		}()
	}
	wg.Wait()
	if (statuses[0] != 201 || statuses[1] != 422) && (statuses[0] != 422 || statuses[1] != 201) {
		t.Fatalf("statuses = %v", statuses)
	}
	if n := count(t, srv, `SELECT count(*) FROM webhook_endpoints`); n != 4 {
		t.Fatalf("rows = %d", n)
	}
}

// I8: a rotation keeps the old secret as previous for the grace time.
func TestWH_I8_Rotate(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, nil)
	resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/rotate-secret", nil)
	if resp.Status != http.StatusOK {
		t.Fatalf("status = %d, body = %s", resp.Status, resp.Body)
	}
	var r endpointBody
	resp.JSON(t, &r)
	svc := secretService(t, srv)
	cur, err := svc.Get(context.Background(), "webhooks/"+e.ID+"/current")
	if err != nil {
		t.Fatal(err)
	}
	prev, err := svc.Get(context.Background(), "webhooks/"+e.ID+"/previous")
	if err != nil {
		t.Fatal(err)
	}
	if string(cur) != r.Secret || string(prev) != e.Secret || r.Secret == e.Secret {
		t.Fatalf("current = %q, previous = %q, new = %q, old = %q", cur, prev, r.Secret, e.Secret)
	}
	var expires time.Time
	if err := connect(t, srv).QueryRow(context.Background(),
		`SELECT previous_secret_expires_at FROM webhook_endpoints WHERE id = $1`, e.ID).Scan(&expires); err != nil {
		t.Fatal(err)
	}
	if d := time.Until(expires); d < 23*time.Hour+50*time.Minute || d > 24*time.Hour+time.Minute {
		t.Fatalf("previous secret expires in %s", d)
	}
	if r.SecretRotatedAt == nil || r.PreviousSecretExpiresAt == nil {
		t.Fatalf("response = %+v", r)
	}
}

// I9: a delete removes the row and both secrets.
func TestWH_I9_Delete(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, nil)
	if resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/rotate-secret", nil); resp.Status != http.StatusOK {
		t.Fatalf("rotate: %d", resp.Status)
	}
	if resp := wh(t, srv, http.MethodDelete, endpointsURL+"/"+e.ID, nil); resp.Status != http.StatusNoContent {
		t.Fatalf("delete: %d %s", resp.Status, resp.Body)
	}
	if n := count(t, srv, `SELECT count(*) FROM webhook_endpoints WHERE id = $1`, e.ID); n != 0 {
		t.Fatalf("rows = %d", n)
	}
	if n := count(t, srv, `SELECT count(*) FROM platform_secrets WHERE name LIKE $1`, "webhooks/"+e.ID+"/%"); n != 0 {
		t.Fatalf("secrets = %d", n)
	}
}

// I10: each change writes one audit entry and one event.
func TestWH_I10_AuditAndEvents(t *testing.T) {
	srv := whServer(t)
	events, audits := newEventReader(t), newAuditReader(t)

	e := createEndpoint(t, srv, nil)
	path := endpointsURL + "/" + e.ID
	steps := []struct {
		method, path string
		body         any
	}{
		{http.MethodPatch, path, map[string]any{"description": "xyzzy-description"}},
		{http.MethodPost, path + "/disable", nil},
		{http.MethodPost, path + "/enable", nil},
		{http.MethodPost, path + "/rotate-secret", nil},
		{http.MethodDelete, path, nil},
	}
	for _, s := range steps {
		if resp := wh(t, srv, s.method, s.path, s.body); resp.Status >= 300 {
			t.Fatalf("%s %s: %d %s", s.method, s.path, resp.Status, resp.Body)
		}
	}
	wantActions := []string{"create", "update", "disable", "enable", "rotate_secret", "delete"}
	wantTypes := []string{"created", "updated", "disabled", "enabled", "secret_rotated", "deleted"}
	gotAudit := audits.wait(6)
	gotEvents := events.wait(6)
	for i := range wantActions {
		a := gotAudit[i]
		if a.Data.Action != "events:webhook_endpoint:"+wantActions[i] || a.Data.Result != "success" ||
			a.Data.Target == nil || a.Data.Target.Type != "webhook_endpoint" || a.Data.Target.ID != e.ID {
			t.Errorf("audit %d = %+v", i, a.Data)
		}
		ev := gotEvents[i]
		if ev.Type != "events.webhook_endpoint."+wantTypes[i] || ev.Subject != "webhook-endpoints/"+e.ID {
			t.Errorf("event %d = %s %s", i, ev.Type, ev.Subject)
		}
		if strings.Contains(string(ev.Data), "hooks.example") || strings.Contains(string(ev.Data), "xyzzy-description") {
			t.Errorf("event %d data = %s", i, ev.Data)
		}
	}
	if len(audits.settle()) != 6 || len(events.settle()) != 6 {
		t.Fatalf("audit entries = %d, events = %d, want 6 each", len(audits.read()), len(events.read()))
	}
	if want := "https://hooks.example"; gotAudit[0].Data.Details["url"] != want {
		t.Errorf("create details = %v", gotAudit[0].Data.Details)
	}
}

// I11: an admin disable gives .disabled with the reason admin, then enable gives .enabled.
func TestWH_I11_DisableEnable(t *testing.T) {
	srv := whServer(t)
	events := newEventReader(t)
	e := createEndpoint(t, srv, nil)
	path := endpointsURL + "/" + e.ID
	var d endpointBody
	resp := wh(t, srv, http.MethodPost, path+"/disable", nil)
	resp.JSON(t, &d)
	if resp.Status != http.StatusOK || d.Enabled || d.DisabledReason == nil || *d.DisabledReason != "admin" {
		t.Fatalf("disable: %d %s", resp.Status, resp.Body)
	}
	resp = wh(t, srv, http.MethodPost, path+"/enable", nil)
	var en endpointBody
	resp.JSON(t, &en)
	if resp.Status != http.StatusOK || !en.Enabled || en.DisabledReason != nil {
		t.Fatalf("enable: %d %s", resp.Status, resp.Body)
	}
	got := events.wait(3)
	if got[1].Type != "events.webhook_endpoint.disabled" || !strings.Contains(compact(got[1].Data), `"reason":"admin"`) ||
		got[2].Type != "events.webhook_endpoint.enabled" {
		t.Fatalf("events = %+v", got)
	}
}

// I12: a token with the read scope only gets 403 and one denied entry on each write route.
func TestWH_I12_Denied(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, nil)
	audits := newAuditReader(t)
	path := endpointsURL + "/" + e.ID
	calls := []struct {
		method, path, action string
		target               bool
		body                 any
	}{
		{http.MethodPost, endpointsURL, "create", false, createBody(nil)},
		{http.MethodPatch, path, "update", true, map[string]any{"description": "x"}},
		{http.MethodDelete, path, "delete", true, nil},
		{http.MethodPost, path + "/enable", "enable", true, nil},
		{http.MethodPost, path + "/disable", "disable", true, nil},
		{http.MethodPost, path + "/rotate-secret", "rotate_secret", true, nil},
	}
	for _, c := range calls {
		if resp := wh(t, srv, c.method, c.path, c.body, readEPScope); resp.Status != http.StatusForbidden {
			t.Fatalf("%s %s: status = %d", c.method, c.path, resp.Status)
		}
	}
	got := audits.wait(len(calls))
	for i, c := range calls {
		a := got[i].Data
		if a.Action != "events:webhook_endpoint:"+c.action || a.Result != "denied" {
			t.Errorf("entry %d = %+v", i, a)
		}
		if c.target && (a.Target == nil || a.Target.Type != "webhook_endpoint" || a.Target.ID != e.ID) {
			t.Errorf("entry %d target = %+v", i, a.Target)
		}
	}
	if n := len(audits.settle()); n != len(calls) {
		t.Fatalf("entries = %d", n)
	}
	if n := count(t, srv, `SELECT count(*) FROM webhook_endpoints WHERE id = $1`, e.ID); n != 1 {
		t.Fatal("a denied delete deleted the endpoint")
	}
}

// I14: the catalog has the 6 own types after the start, and the readiness is 200.
func TestWH_I14_OwnTypes(t *testing.T) {
	srv := started(t)
	if srv.Ready() != http.StatusOK {
		t.Fatalf("readyz = %d", srv.Ready())
	}
	page := listTypes(t, srv, "?app=events")
	var names []string
	for _, it := range page.Items {
		names = append(names, it.Type)
	}
	want := map[string]bool{}
	for _, n := range []string{"created", "updated", "deleted", "enabled", "disabled", "secret_rotated"} {
		want["events.webhook_endpoint."+n] = true
	}
	if len(names) != 6 {
		t.Fatalf("types = %v", names)
	}
	for _, n := range names {
		if !want[n] {
			t.Errorf("unexpected type %s", n)
		}
	}
	if page.Items[0].Source != "/events" {
		t.Errorf("source = %s", page.Items[0].Source)
	}
}

// retentionFirstTickLimit is the time limit for the first tick of the retention
// job in TestWH_I15_Retention. The next tick is 1 minute later.
const retentionFirstTickLimit = 20 * time.Second

// I15: the retention jobs outbox and event_stream delete published rows and old
// stream entries.
func TestWH_I15_Retention(t *testing.T) {
	db := env.NewDB(t)
	srv := whServer(t, testserver.WithDB(db))
	events := newEventReader(t)
	createEndpoint(t, srv, nil)
	got := events.wait(1)
	for i := 0; i < 50 && count(t, srv, `SELECT count(*) FROM platform_outbox WHERE published_at IS NOT NULL`) == 0; i++ {
		time.Sleep(100 * time.Millisecond)
	}
	if count(t, srv, `SELECT count(*) FROM platform_outbox WHERE published_at IS NOT NULL`) == 0 {
		t.Fatal("the relay did not publish the event")
	}
	// The test checks only the rows that exist now. The second server can write
	// and publish new rows, and these rows must not change the count.
	lastID := count(t, srv, `SELECT coalesce(max(id), 0) FROM platform_outbox WHERE published_at IS NOT NULL`)
	srv.Stop()
	// The rows must be older than the period at the first tick. The interval is
	// 1 minute, the smallest value. The first tick can start after a random wait,
	// and a row can miss it. The wait covers 2 more ticks.
	time.Sleep(1200 * time.Millisecond)

	short := retention.Config{Period: time.Second, Interval: time.Minute, BatchSize: retention.DefaultBatchSize}
	srv2 := started(t, testserver.WithDB(db), testserver.WithConfigure(func(c *config.Config) {
		c.Retention.Outbox, c.Retention.EventStream = short, short
	}))
	begin := time.Now()
	var rows int
	var gone bool
	eventually(t, 150*time.Second, "the published rows and the stream entry are deleted", func() bool {
		rows = count(t, srv2, `SELECT count(*) FROM platform_outbox WHERE published_at IS NOT NULL AND id <= $1`, lastID)
		c := env.ValkeyAdmin(t)
		res, err := c.Do(context.Background(), c.B().Xrange().Key(eventStream).Start(got[0].streamID).End(got[0].streamID).Build()).AsXRange()
		gone = err != nil && valkeygo.IsValkeyNil(err) || err == nil && len(res) == 0
		return rows == 0 && gone
	})
	elapsed := time.Since(begin)
	t.Logf("I15: the rows were gone %s after the start of the second server", elapsed)
	// The first tick must delete the rows. A run that needs a second tick takes
	// about 1 minute and shows a regression of the timing.
	if elapsed >= retentionFirstTickLimit {
		t.Errorf("the rows were gone after %s, the limit is %s, so the first tick did not delete them", elapsed, retentionFirstTickLimit)
	}
}

// I16: rewrap-secrets after a key rotation gives all records the new key ID.
func TestWH_I16_Rewrap(t *testing.T) {
	srv := whServer(t)
	createEndpoint(t, srv, nil)
	e2 := createEndpoint(t, srv, nil)
	wh(t, srv, http.MethodPost, endpointsURL+"/"+e2.ID+"/rotate-secret", nil)
	oldKey := srv.Config.Secrets.MasterKey.Reveal()
	srv.Stop()

	newKey := base64.StdEncoding.EncodeToString([]byte("abcdefghijklmnopqrstuvwxyz012345"))
	res, err := services.RewrapSecrets(context.Background(), config.SecretsCLI{
		Database: srv.Config.Database,
		Secrets: secrets.Config{
			MasterKey: platformconfig.Secret(newKey), MasterKeyID: "test-key-2",
			PreviousKeys: platformconfig.Secret("test-key-1:" + oldKey),
		},
	}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Rewrapped != 3 || res.Failed != 0 || res.Conflicts != 0 {
		t.Fatalf("result = %+v", res)
	}
	conn, err := pgx.Connect(context.Background(), srv.DB.URL.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var other int
	if err := conn.QueryRow(context.Background(), `SELECT count(*) FROM platform_secrets WHERE key_id <> 'test-key-2'`).Scan(&other); err != nil || other != 0 {
		t.Fatalf("records with an old key = %d, err = %v", other, err)
	}
}

// I17: a token with no endpoint scope gets 403 on a read route, and no audit entry.
func TestWH_I17_NoScopeRead(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, nil)
	audits := newAuditReader(t)
	resp := wh(t, srv, http.MethodGet, endpointsURL+"/"+e.ID, nil, readScope)
	if resp.Status != http.StatusForbidden {
		t.Fatalf("status = %d", resp.Status)
	}
	if n := len(audits.settle()); n != 0 {
		t.Fatalf("entries = %d", n)
	}
}

// I18: a 422 of a create writes one invalid entry with no URL and no value.
func TestWH_I18_InvalidEntries(t *testing.T) {
	srv := whServer(t)
	audits := newAuditReader(t)
	for _, c := range []struct{ url, code string }{
		{"https://u:p@h/x?token=abc", "invalid_webhook_url"},
		{"https://10.0.0.5/x?token=abc", "webhook_url_refused"},
	} {
		resp := wh(t, srv, http.MethodPost, endpointsURL, createBody(map[string]any{"url": c.url}))
		if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != c.code {
			t.Fatalf("%s: status = %d, body = %s", c.url, resp.Status, resp.Body)
		}
	}
	got := audits.wait(2)
	if n := len(audits.settle()); n != 2 {
		t.Fatalf("entries = %d", n)
	}
	for i, code := range []string{"invalid_webhook_url", "webhook_url_refused"} {
		d := got[i].Data
		if d.Action != "events:webhook_endpoint:create" || d.Result != "invalid" || d.Details["code"] != code {
			t.Errorf("entry %d = %+v", i, d)
		}
		fields := stringsOf(t, d.Details["fields"])
		if len(fields) != 1 || fields[0] != "/url" {
			t.Errorf("entry %d fields = %v", i, fields)
		}
		raw, _ := json.Marshal(d)
		for _, bad := range []string{"token=abc", "u:p", "10.0.0.5"} {
			if strings.Contains(string(raw), bad) {
				t.Errorf("entry %d has %q: %s", i, bad, raw)
			}
		}
	}
}

// I19: an unknown ID gives 404 on each operation, and no entry and no event.
func TestWH_I19_UnknownID(t *testing.T) {
	srv := whServer(t)
	audits, events := newAuditReader(t), newEventReader(t)
	path := endpointsURL + "/00000000-0000-4000-8000-0000000000ff"
	for _, c := range []struct {
		method, path string
		body         any
	}{
		{http.MethodGet, path, nil},
		{http.MethodPatch, path, map[string]any{"description": "x"}},
		{http.MethodDelete, path, nil},
		{http.MethodPost, path + "/enable", nil},
		{http.MethodPost, path + "/disable", nil},
		{http.MethodPost, path + "/rotate-secret", nil},
	} {
		resp := wh(t, srv, c.method, c.path, c.body)
		if resp.Status != http.StatusNotFound || resp.Code(t) != "webhook_endpoint_not_found" {
			t.Errorf("%s %s: status = %d, body = %s", c.method, c.path, resp.Status, resp.Body)
		}
	}
	if len(audits.settle()) != 0 || len(events.read()) != 0 {
		t.Fatal("a 404 wrote an entry or an event")
	}
}

// I20: an update with a bad value gives 422 and one invalid entry. A null
// deletes the description and the filter.
func TestWH_I20_Update(t *testing.T) {
	srv := whServer(t)
	e := createEndpoint(t, srv, map[string]any{"description": "d", "filter": `event.type == "helpdesk.ticket.created"`})
	audits, events := newAuditReader(t), newEventReader(t)
	path := endpointsURL + "/" + e.ID
	for _, c := range []struct {
		body map[string]any
		code string
	}{
		{map[string]any{"url": "https://127.0.0.1/h"}, "webhook_url_refused"},
		{map[string]any{"eventTypes": []string{"nobody.thing.done"}}, "unknown_event_type"},
		{map[string]any{"filter": "1 + 1"}, "invalid_filter"},
	} {
		resp := wh(t, srv, http.MethodPatch, path, c.body)
		if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != c.code {
			t.Fatalf("%v: status = %d, body = %s", c.body, resp.Status, resp.Body)
		}
	}
	got := audits.wait(3)
	for i, a := range got {
		if a.Data.Action != "events:webhook_endpoint:update" || a.Data.Result != "invalid" {
			t.Errorf("entry %d = %+v", i, a.Data)
		}
	}
	resp := wh(t, srv, http.MethodPatch, path, `{"description":null,"filter":null}`)
	if resp.Status != http.StatusOK {
		t.Fatalf("null update: %d %s", resp.Status, resp.Body)
	}
	var u endpointBody
	resp.JSON(t, &u)
	if u.Description != nil || u.Filter != nil {
		t.Fatalf("endpoint = %+v", u)
	}
	ev := events.wait(1)
	if ev[0].Type != "events.webhook_endpoint.updated" || !strings.Contains(compact(ev[0].Data), `"description"`) ||
		!strings.Contains(compact(ev[0].Data), `"filter"`) {
		t.Fatalf("event = %s %s", ev[0].Type, ev[0].Data)
	}
}

// I21: no log record and no span attribute has the secret, the query of the URL,
// or the filter text.
func TestWH_I21_NoLeaks(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	logger, logs := testserver.NewLogCapture()
	srv := whServer(t, testserver.WithLogger(logger))
	filter := `event.data.secretmarker == "filtertext"`
	e := createEndpoint(t, srv, map[string]any{"url": "https://h/x?token=abc", "filter": filter})
	resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/rotate-secret", nil)
	var r endpointBody
	resp.JSON(t, &r)
	wh(t, srv, http.MethodPost, endpointsURL, createBody(map[string]any{"url": "https://h/x?token=abc", "filter": "1 + 1"}))

	var all strings.Builder
	all.WriteString(logs.Text())
	for _, s := range recorder.Ended() {
		all.WriteString(s.Name())
		for _, a := range s.Attributes() {
			all.WriteString(a.Value.String())
		}
		for _, ev := range s.Events() {
			all.WriteString(ev.Name)
			for _, a := range ev.Attributes {
				all.WriteString(a.Value.String())
			}
		}
		all.WriteString(s.Status().Description)
	}
	for _, bad := range []string{e.Secret, r.Secret, "token=abc", "filtertext", "secretmarker"} {
		if strings.Contains(all.String(), bad) {
			t.Errorf("a log record or a span has %q", bad)
		}
	}
}

// I22: the gauge has the number of endpoints for each state.
func TestWH_I22_Gauge(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	srv := whServer(t, testserver.WithMeterProvider(mp))
	createEndpoint(t, srv, nil)
	e := createEndpoint(t, srv, nil)
	wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/disable", nil)
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if md.Name != "constellation.events.webhook.endpoints" {
				continue
			}
			for _, p := range md.Data.(metricdata.Gauge[int64]).DataPoints {
				st, _ := p.Attributes.Value("state")
				got[st.AsString()] = p.Value
			}
		}
	}
	if got["enabled"] != 1 || got["disabled"] != 1 {
		t.Fatalf("gauge = %v", got)
	}
}

// compact removes the spaces of a JSON text outside of strings, so that a test
// can search for a member.
func compact(raw json.RawMessage) string {
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return string(raw)
	}
	return b.String()
}

// R3: a filter with a NUL character gives 422 invalid_filter and not 500.
func TestWH_R3_FilterNUL(t *testing.T) {
	srv := whServer(t)
	resp := wh(t, srv, http.MethodPost, endpointsURL, createBody(map[string]any{"filter": "event.type == \"a\u0000b\""}))
	if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != "invalid_filter" {
		t.Fatalf("status = %d, body = %s", resp.Status, resp.Body)
	}
}
