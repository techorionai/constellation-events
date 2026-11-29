//go:build integration

package services_test

import (
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/techorionai/constellation-platform-go/migrate"
	migratepg "github.com/techorionai/constellation-platform-go/migrate/postgres"

	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/migrations"
	"github.com/techorionai/constellation-events/resources/test/testserver"
)

// I1: the migrations run on the schema of the endpoint issue. The tables and
// the indexes exist, and the endpoints stay.
func TestDL_I1_Migrations(t *testing.T) {
	db := env.NewDB(t)
	ctx := context.Background()
	p, err := pgxpool.New(ctx, db.URL.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	old := fstest.MapFS{}
	for _, name := range []string{
		"0001_event_catalog.up.sql", "0001_event_catalog.down.sql", "0002_webhook_endpoints.up.sql", "0002_webhook_endpoints.down.sql",
	} {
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
	if _, err := p.Exec(ctx, `INSERT INTO webhook_endpoints (id, url, event_types, enabled, revision, created_at, created_by, updated_at)
		VALUES ('00000000-0000-4000-8000-000000000001', 'https://old.example/h', '{helpdesk.ticket.created}', true, 1, now(), 'old', now())`); err != nil {
		t.Fatal(err)
	}
	srv := started(t, testserver.WithDB(db))
	if n := count(t, srv, `SELECT count(*) FROM webhook_endpoints`); n != 1 {
		t.Fatalf("endpoints = %d", n)
	}
	for _, table := range []string{"webhook_messages", "webhook_deliveries", "webhook_attempts"} {
		if n := count(t, srv, `SELECT count(*) FROM information_schema.tables WHERE table_name = $1`, table); n != 1 {
			t.Fatalf("table %s: %d", table, n)
		}
	}
	for _, idx := range []string{"webhook_deliveries_due_idx", "webhook_deliveries_endpoint_idx"} {
		if n := count(t, srv, `SELECT count(*) FROM pg_indexes WHERE indexname = $1`, idx); n != 1 {
			t.Fatalf("index %s: %d", idx, n)
		}
	}
	// The unique rule of the message and of the delivery.
	if _, err := p.Exec(ctx, `INSERT INTO webhook_messages (id, event_source, event_id, event_type, event_time, payload, received_at)
		VALUES ('10000000-0000-4000-8000-000000000001', '/a', 'e1', 'a.b.c', now(), '{}', now())`); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, `INSERT INTO webhook_messages (id, event_source, event_id, event_type, event_time, payload, received_at)
		VALUES ('10000000-0000-4000-8000-000000000002', '/a', 'e1', 'a.b.c', now(), '{}', now())`); err == nil {
		t.Fatal("two messages with the same source and ID")
	}
}

// I2: the same event 2 times on the stream gives one message, one delivery for
// each endpoint, and one request to each endpoint.
func TestDL_I2_Idempotent(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e1 := endpointFor(t, srv, rc.url("/one"), nil)
	e2 := endpointFor(t, srv, rc.url("/two"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-1", helpdeskType, map[string]any{"n": 1})
	pub.publish("evt-1", helpdeskType, map[string]any{"n": 1})
	waitStatus(t, srv, e1.ID, "succeeded", 1)
	waitStatus(t, srv, e2.ID, "succeeded", 1)
	time.Sleep(1500 * time.Millisecond)
	if n := count(t, srv, `SELECT count(*) FROM webhook_messages WHERE event_id = 'evt-1'`); n != 1 {
		t.Fatalf("messages = %d", n)
	}
	if n := count(t, srv, `SELECT count(*) FROM webhook_deliveries`); n != 2 {
		t.Fatalf("deliveries = %d", n)
	}
	if len(rc.requests("/one")) != 1 || len(rc.requests("/two")) != 1 {
		t.Fatalf("requests = %d and %d", len(rc.requests("/one")), len(rc.requests("/two")))
	}
	eventually(t, 10*time.Second, "the stream message is acknowledged", func() bool { return pending(t, "helpdesk") == 0 })
}

// I11: the receiver checks the request with webhook.Verify. The body is the
// CloudEvent of the stream.
func TestDL_I11_SignedRequest(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-11", helpdeskType, map[string]any{"ticket": "T-1"})
	waitStatus(t, srv, e.ID, "succeeded", 1)
	reqs := rc.requests("/hook")
	if len(reqs) != 1 {
		t.Fatalf("requests = %d", len(reqs))
	}
	verify(t, reqs[0], e.Secret)
	h := reqs[0].Header
	if h.Get("Content-Type") != "application/cloudevents+json" || !strings.HasPrefix(h.Get("webhook-id"), "msg_") ||
		!strings.HasPrefix(h.Get("User-Agent"), "constellation-events/") {
		t.Fatalf("headers = %v", h)
	}
	var ev map[string]any
	if err := json.Unmarshal(reqs[0].Body, &ev); err != nil {
		t.Fatal(err)
	}
	if ev["id"] != "evt-11" || ev["type"] != helpdeskType || ev["source"] != "/helpdesk" {
		t.Fatalf("body = %s", reqs[0].Body)
	}
	if data, _ := ev["data"].(map[string]any); data["ticket"] != "T-1" {
		t.Fatalf("data = %v", ev["data"])
	}
	d := listDeliveries(t, srv, e.ID, "")
	if len(d) != 1 || d[0].MessageID != h.Get("webhook-id") || d[0].Status != "succeeded" || d[0].AttemptCount != 1 {
		t.Fatalf("deliveries = %+v", d)
	}
}

// I12: a receiver that answers 500 two times and then 200 gets 3 attempts. The
// delivery is succeeded. The service logs neither the secret nor the token of
// the URL.
func TestDL_I12_Retries(t *testing.T) {
	logger, logs := testserver.NewLogCapture()
	srv := dlServer(t, testserver.WithLogger(logger))
	rc := newReceiver(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		if n <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("receiver-body-secret"))
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	e := endpointFor(t, srv, rc.url("/hook/path-token-xyz"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-12", helpdeskType, map[string]any{})
	got := waitStatus(t, srv, e.ID, "succeeded", 1)
	d := getDelivery(t, srv, e.ID, got[0].ID)
	if d.AttemptCount != 3 || len(d.Attempts) != 3 {
		t.Fatalf("delivery = %+v", d)
	}
	for i, a := range d.Attempts {
		if a.Number != i+1 || a.Trigger != "auto" {
			t.Fatalf("attempt %d = %+v", i, a)
		}
	}
	if a := d.Attempts[0]; a.StatusCode == nil || *a.StatusCode != 500 || a.ErrorKind == nil || *a.ErrorKind != "http_status" {
		t.Fatalf("attempt 1 = %+v", a)
	}
	if a := d.Attempts[2]; a.StatusCode == nil || *a.StatusCode != 200 || a.ErrorKind != nil {
		t.Fatalf("attempt 3 = %+v", a)
	}
	// The 3 requests have the same webhook-id and a new timestamp each.
	reqs := rc.requests("")
	if len(reqs) != 3 || reqs[0].Header.Get("webhook-id") != reqs[2].Header.Get("webhook-id") {
		t.Fatalf("requests = %d", len(reqs))
	}
	if endpointState := scalar[bool](t, srv, `SELECT failing_since IS NULL FROM webhook_endpoints WHERE id = $1`, e.ID); !endpointState {
		t.Fatal("a success did not clear failing_since")
	}
	text := logs.Text()
	for _, bad := range []string{e.Secret, "path-token-xyz", "receiver-body-secret", "whsec_"} {
		if strings.Contains(text, bad) {
			t.Fatalf("the log has %q", bad)
		}
	}
	if raw, _ := json.Marshal(d); strings.Contains(string(raw), "receiver-body-secret") || strings.Contains(string(raw), "path-token-xyz") {
		t.Fatalf("the delivery has receiver data: %s", raw)
	}
}

// I13: a receiver that answers 410 makes the delivery dead and disables the
// endpoint with gone. One audit entry and one event.
func TestDL_I13_Gone(t *testing.T) {
	srv := dlServer(t)
	events, audits := newEventReader(t), newAuditReader(t)
	rc := newReceiver(t, status(http.StatusGone))
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-13", helpdeskType, map[string]any{})
	waitStatus(t, srv, e.ID, "dead", 1)
	eventually(t, 30*time.Second, "the endpoint is disabled", func() bool {
		return !scalar[bool](t, srv, `SELECT enabled FROM webhook_endpoints WHERE id = $1`, e.ID)
	})
	if reason := scalar[string](t, srv, `SELECT disabled_reason FROM webhook_endpoints WHERE id = $1`, e.ID); reason != "gone" {
		t.Fatalf("reason = %s", reason)
	}
	var disabledEvents, disableEntries int
	eventually(t, 30*time.Second, "the event and the audit entry", func() bool {
		disabledEvents, disableEntries = 0, 0
		for _, ev := range events.read() {
			if ev.Type == "events.webhook_endpoint.disabled" && strings.Contains(string(ev.Data), e.ID) {
				disabledEvents++
				if ev.Actor != "events" || ev.ActorType != "service" || !strings.Contains(string(ev.Data), "gone") {
					t.Fatalf("event = %+v", ev)
				}
			}
		}
		for _, a := range audits.read() {
			if a.Data.Action == "events:webhook_endpoint:disable" && a.Data.Target != nil && a.Data.Target.ID == e.ID {
				disableEntries++
				if a.Actor != "events" || a.Data.Result != "success" || a.Data.Details["reason"] != "gone" {
					t.Fatalf("entry = %+v", a.Data)
				}
				if raw, _ := json.Marshal(a); strings.Contains(string(raw), "127.0.0.1") {
					t.Fatalf("the entry has the URL: %s", raw)
				}
			}
		}
		return disabledEvents >= 1 && disableEntries >= 1
	})
	time.Sleep(1500 * time.Millisecond)
	if disabledEvents != 1 || disableEntries != 1 {
		t.Fatalf("events = %d, entries = %d", disabledEvents, disableEntries)
	}
	d := getDelivery(t, srv, e.ID, listDeliveries(t, srv, e.ID, "")[0].ID)
	if d.Status != "dead" || len(d.Attempts) != 1 {
		t.Fatalf("delivery = %+v", d)
	}
}

var _ = config.DefaultWorkers
var _ atomic.Int64
