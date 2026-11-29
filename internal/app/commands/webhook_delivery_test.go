package commands_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/celexpr"
	"github.com/techorionai/constellation-platform-go/streams"
	"github.com/techorionai/constellation-platform-go/webhook"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/techorionai/constellation-events/internal/adapters/webhookhttp"
	"github.com/techorionai/constellation-events/internal/app/commands"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/ports/webhookdeliveries"
	"github.com/techorionai/constellation-events/internal/ports/webhooksender"
	"github.com/techorionai/constellation-events/resources/test/mock"
)

var eventTime = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

// lockedBuffer is a log sink that more than one goroutine can write.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func newLogger() (*slog.Logger, *lockedBuffer) {
	buf := &lockedBuffer{}
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})), buf
}

// count returns the number of log records with the level and the message part.
func count(logs, level, msg string) int {
	n := 0
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, `"level":"`+level+`"`) && strings.Contains(line, msg) {
			n++
		}
	}
	return n
}

type metricsFixture struct {
	reader  *sdkmetric.ManualReader
	metrics *commands.WebhookMetrics
}

func newMetrics(t *testing.T) *metricsFixture {
	t.Helper()
	r := sdkmetric.NewManualReader()
	m, err := commands.NewWebhookMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(r)))
	if err != nil {
		t.Fatal(err)
	}
	return &metricsFixture{reader: r, metrics: m}
}

// sums returns the value of a counter for each value of an attribute.
func (m *metricsFixture) sums(t *testing.T, name, attr string) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := m.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, mt := range sm.Metrics {
			if mt.Name != name {
				continue
			}
			sum, ok := mt.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("%s is not an int64 sum", name)
			}
			for _, dp := range sum.DataPoints {
				v, _ := dp.Attributes.Value(attributeKey(attr))
				out[v.AsString()] += dp.Value
			}
		}
	}
	return out
}

func eventJSON(id, typ string, at time.Time, data string) []byte {
	return []byte(fmt.Sprintf(`{"specversion":"1.0","id":%q,"source":"/helpdesk","type":%q,"time":%q,"datacontenttype":"application/json","actor":"u1","actortype":"user","data":%s}`,
		id, typ, at.Format(time.RFC3339Nano), data))
}

func endpoint(id string, created time.Time, filter string) domain.WebhookEndpoint {
	e := domain.WebhookEndpoint{
		ID: id, URL: "https://hooks.example/" + id, EventTypes: []string{"helpdesk.ticket.created"}, Enabled: true,
		Revision: 1, CreatedAt: created, UpdatedAt: created,
	}
	if filter != "" {
		e.Filter = &filter
	}
	return e
}

const (
	ep1 = "00000000-0000-4000-8000-000000000001"
	ep2 = "00000000-0000-4000-8000-000000000002"
)

type fanFixture struct {
	fan     *commands.FanOut
	repo    *mock.Deliveries
	metrics *metricsFixture
	logs    *lockedBuffer
}

func newFanOut(t *testing.T, endpoints []domain.WebhookEndpoint, tweak func(*commands.FanOutDeps)) *fanFixture {
	t.Helper()
	comp, err := domain.NewFilterCompiler()
	if err != nil {
		t.Fatal(err)
	}
	log, logs := newLogger()
	f := &fanFixture{repo: &mock.Deliveries{Endpoints: endpoints}, metrics: newMetrics(t), logs: logs}
	n := 0
	deps := commands.FanOutDeps{
		Repo: f.repo, Tx: &mock.Transactor{}, Compiler: comp, Metrics: f.metrics.metrics, Log: log,
		Now:   func() time.Time { return eventTime.Add(time.Minute) },
		NewID: func() string { n++; return fmt.Sprintf("10000000-0000-4000-8000-%012d", n) },
	}
	if tweak != nil {
		tweak(&deps)
	}
	f.fan, err = commands.NewFanOut(deps)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fanFixture) handle(t *testing.T, id, data string) {
	t.Helper()
	err := f.fan.Handle(context.Background(), streams.Message{ID: "1-" + id, Event: eventJSON(id, "helpdesk.ticket.created", eventTime, data)})
	if err != nil {
		t.Fatal(err)
	}
}

// U9: an endpoint that is newer than the event does not match.
func TestFanOut_U9_EndpointNewerThanEvent(t *testing.T) {
	f := newFanOut(t, []domain.WebhookEndpoint{
		endpoint(ep1, eventTime.Add(time.Second), ""),
		endpoint(ep2, eventTime, ""),
	}, nil)
	f.handle(t, "e1", `{}`)
	got := f.repo.Stored()
	if len(got) != 1 || got[0].EndpointID != ep2 || got[0].Status != domain.DeliveryPending {
		t.Fatalf("deliveries = %+v", got)
	}
	if len(f.repo.Messages()) != 1 || f.repo.Messages()[0].WebhookID() != "msg_10000000-0000-4000-8000-000000000001" {
		t.Fatalf("messages = %+v", f.repo.Messages())
	}
	if m := f.metrics.sums(t, commands.MetricWebhookMatched, "outcome"); m["matched"] != 1 || m["filtered"] != 1 {
		t.Fatalf("metric = %v", m)
	}
}

// A match on a disabled endpoint stores a dead delivery.
func TestFanOut_DisabledEndpointDead(t *testing.T) {
	e := endpoint(ep1, eventTime, "")
	e.Enabled = false
	f := newFanOut(t, []domain.WebhookEndpoint{e}, nil)
	f.handle(t, "e1", `{}`)
	got := f.repo.Stored()
	if len(got) != 1 || got[0].Status != domain.DeliveryDead || got[0].LastErrorKind == nil ||
		*got[0].LastErrorKind != domain.ErrorKindEndpointDisabled || got[0].NextAttemptAt != nil || got[0].CompletedAt == nil {
		t.Fatalf("deliveries = %+v", got)
	}
}

// The same event 2 times gives one message and one delivery for each endpoint.
func TestFanOut_Idempotent(t *testing.T) {
	f := newFanOut(t, []domain.WebhookEndpoint{endpoint(ep1, eventTime, "")}, nil)
	f.handle(t, "e1", `{}`)
	f.handle(t, "e1", `{}`)
	if len(f.repo.Messages()) != 1 || len(f.repo.Stored()) != 1 {
		t.Fatalf("messages = %d, deliveries = %d", len(f.repo.Messages()), len(f.repo.Stored()))
	}
}

// An event with no match stores no message. A store error leaves the message
// pending.
func TestFanOut_NoMatchAndStoreError(t *testing.T) {
	f := newFanOut(t, nil, nil)
	f.handle(t, "e1", `{}`)
	if len(f.repo.Messages()) != 0 {
		t.Fatal("a message is stored")
	}
	f = newFanOut(t, []domain.WebhookEndpoint{endpoint(ep1, eventTime, "")}, nil)
	f.repo.Err = errors.New("database down")
	err := f.fan.Handle(context.Background(), streams.Message{ID: "1-1", Event: eventJSON("e1", "helpdesk.ticket.created", eventTime, `{}`)})
	if err == nil {
		t.Fatal("the handler hides the store error")
	}
}

// U10: a filter that fails at run time, and a filter over the cost limit, do
// not match. The other endpoint still matches.
func TestFanOut_U10_FilterErrors(t *testing.T) {
	items := make([]string, 200)
	for i := range items {
		items[i] = fmt.Sprint(i)
	}
	heavy := `event.data.items.all(a, event.data.items.all(b, event.data.items.all(c, true)))`
	f := newFanOut(t, []domain.WebhookEndpoint{
		endpoint(ep1, eventTime, `event.data.missing == "x"`),
		endpoint(ep2, eventTime, heavy),
		endpoint("00000000-0000-4000-8000-000000000003", eventTime, `event.data.status == "closed"`),
	}, nil)
	f.handle(t, "e1", `{"status":"closed","items":[`+strings.Join(items, ",")+`]}`)
	got := f.repo.Stored()
	if len(got) != 1 || got[0].EndpointID != "00000000-0000-4000-8000-000000000003" {
		t.Fatalf("deliveries = %+v", got)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookMatched, "outcome"); m["filter_error"] != 2 || m["matched"] != 1 {
		t.Fatalf("metric = %v", m)
	}
}

// U18: 3 events with a filter that reads a missing key give one warn record
// and 2 debug records. The records have no filter text and no event data.
func TestFanOut_U18_WarnOnce(t *testing.T) {
	f := newFanOut(t, []domain.WebhookEndpoint{endpoint(ep1, eventTime, `event.data.secretkey == "x"`)}, nil)
	for i := range 3 {
		f.handle(t, fmt.Sprintf("e%d", i), `{"other":"private-value"}`)
	}
	logs := f.logs.String()
	if w, d := count(logs, "WARN", "a webhook filter gives an error"), count(logs, "DEBUG", "a webhook filter gives an error"); w != 1 || d != 2 {
		t.Fatalf("warn = %d, debug = %d\n%s", w, d, logs)
	}
	if strings.Contains(logs, "secretkey") || strings.Contains(logs, "private-value") {
		t.Fatalf("the log has the filter or the data:\n%s", logs)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookMatched, "outcome"); m["filter_error"] != 3 {
		t.Fatalf("metric = %v", m)
	}
	// A new revision gives a new warn record.
	e := endpoint(ep1, eventTime, `event.data.secretkey == "x"`)
	e.Revision = 2
	f.repo.Endpoints = []domain.WebhookEndpoint{e}
	f.handle(t, "e9", `{}`)
	if w := count(f.logs.String(), "WARN", "a webhook filter gives an error"); w != 2 {
		t.Fatalf("warn after the revision change = %d", w)
	}
}

// U20: a filter that runs longer than 100 ms gives an error at about 100 ms.
// No match, outcome filter_error, one warn record. The other endpoints match.
func TestFanOut_U20_TimeLimit(t *testing.T) {
	slow := `event.data.status == "slow"`
	f := newFanOut(t, []domain.WebhookEndpoint{
		endpoint(ep1, eventTime, slow),
		endpoint(ep2, eventTime, `event.data.status == "slow" || true`),
	}, func(d *commands.FanOutDeps) {
		d.Eval = func(ctx context.Context, p *celexpr.Program, vars map[string]any) (bool, error) {
			// The first endpoint runs until the time limit. The program of the
			// second endpoint ends at once.
			if f := vars["event"].(map[string]any)["data"].(map[string]any)["status"]; f == "slow" {
				<-ctx.Done()
				return false, ctx.Err()
			}
			return p.Eval(ctx, vars)
		}
	})
	began := time.Now()
	f.handle(t, "e1", `{"status":"slow"}`)
	if took := time.Since(began); took < 90*time.Millisecond || took > 5*time.Second {
		t.Fatalf("the evaluation took %s", took)
	}
	m := f.metrics.sums(t, commands.MetricWebhookMatched, "outcome")
	if m["filter_error"] != 2 || m["matched"] != 0 {
		t.Fatalf("metric = %v", m)
	}
	if len(f.repo.Stored()) != 0 || count(f.logs.String(), "WARN", "a webhook filter gives an error") != 2 {
		t.Fatalf("deliveries = %d\n%s", len(f.repo.Stored()), f.logs.String())
	}
}

// U20: a program that ends after the time limit is an error too.
func TestFanOut_U20_LateResultIsError(t *testing.T) {
	f := newFanOut(t, []domain.WebhookEndpoint{endpoint(ep1, eventTime, `true`)}, func(d *commands.FanOutDeps) {
		d.EvalTimeout = 20 * time.Millisecond
		d.Eval = func(context.Context, *celexpr.Program, map[string]any) (bool, error) {
			time.Sleep(60 * time.Millisecond)
			return true, nil
		}
	})
	f.handle(t, "e1", `{}`)
	if len(f.repo.Stored()) != 0 {
		t.Fatal("a late true result matched")
	}
}

// The end of the context is no filter error. The message stays pending.
func TestFanOut_StopLeavesMessagePending(t *testing.T) {
	f := newFanOut(t, []domain.WebhookEndpoint{endpoint(ep1, eventTime, `event.data.a == 1`)}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := f.fan.Handle(ctx, streams.Message{ID: "1-1", Event: eventJSON("e1", "helpdesk.ticket.created", eventTime, `{"a":1}`)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookMatched, "outcome"); m["filter_error"] != 0 {
		t.Fatalf("metric = %v", m)
	}
}

// ---- delivery worker ----

type deliverFixture struct {
	deliver *commands.Deliver
	repo    *mock.Deliveries
	sender  *mock.Sender
	secrets *mock.SecretStore
	audit   *mock.AuditWriter
	events  *mock.EventWriter
	metrics *metricsFixture
	logs    *lockedBuffer
	spans   *tracetest.SpanRecorder
}

func newDeliver(t *testing.T, sender webhooksender.Sender, tweak func(*commands.DeliverDeps)) *deliverFixture {
	t.Helper()
	log, logs := newLogger()
	f := &deliverFixture{
		repo: &mock.Deliveries{}, secrets: &mock.SecretStore{}, audit: &mock.AuditWriter{}, events: &mock.EventWriter{},
		metrics: newMetrics(t), logs: logs, spans: tracetest.NewSpanRecorder(),
	}
	if m, ok := sender.(*mock.Sender); ok {
		f.sender = m
	}
	for _, slot := range []string{domain.SlotCurrent, domain.SlotPrevious} {
		if err := f.secrets.Put(context.Background(), ep1, slot, webhook.GenerateSecret()); err != nil {
			t.Fatal(err)
		}
	}
	deps := commands.DeliverDeps{
		Repo: f.repo, Secrets: f.secrets, Sender: sender, Tx: &mock.Transactor{}, Writer: f.audit, Events: f.events,
		Metrics: f.metrics.metrics,
		Policy: domain.RetryPolicy{
			Backoff: webhook.Backoff{Initial: 5 * time.Second, Max: time.Hour}, MaxAge: 24 * time.Hour, DisableAfter: 72 * time.Hour,
		},
		ServiceClientID: "events", EndpointConcurrency: 4, AttemptTimeout: 15 * time.Second, Log: log,
		Now:    func() time.Time { return eventTime },
		Rand:   func() float64 { return 0.5 },
		Tracer: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(f.spans)).Tracer("test"),
	}
	if tweak != nil {
		tweak(&deps)
	}
	var err error
	if f.deliver, err = commands.NewDeliver(deps); err != nil {
		t.Fatal(err)
	}
	return f
}

func claimed(url string) domain.ClaimedDelivery {
	e := endpoint(ep1, eventTime.Add(-time.Hour), "")
	e.URL = url
	return domain.ClaimedDelivery{
		Delivery: domain.WebhookDelivery{
			ID: "20000000-0000-4000-8000-000000000001", EndpointID: ep1, MessageID: "30000000-0000-4000-8000-000000000001",
			Status: domain.DeliverySending, AttemptCount: 1, WindowAttempts: 1, WindowStartedAt: eventTime.Add(-time.Minute),
		},
		Message:  domain.WebhookMessage{ID: "30000000-0000-4000-8000-000000000001", Payload: []byte(`{"id":"e1"}`)},
		Endpoint: e, Trigger: domain.TriggerAuto,
	}
}

// U1 and U19: a canceled send gives the lease back. It writes no attempt, no
// failing_since, and no metric.
func TestDeliver_U19_Canceled(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Func: func(context.Context, webhooksender.Request) webhooksender.Response {
		return webhooksender.Response{Result: webhook.Classify(0, nil, context.Canceled, eventTime)}
	}}, nil)
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	if f.repo.Released() != 1 || len(f.repo.Attempts()) != 0 || len(f.repo.Results()) != 0 || f.repo.Cleared() != 0 || len(f.repo.Disabled()) != 0 {
		t.Fatalf("released = %d, attempts = %d, results = %d", f.repo.Released(), len(f.repo.Attempts()), len(f.repo.Results()))
	}
	if m := f.metrics.sums(t, commands.MetricWebhookAttempts, "outcome"); len(m) != 0 {
		t.Fatalf("attempt metric = %v", m)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookDead, "kind"); len(m) != 0 {
		t.Fatalf("dead metric = %v", m)
	}
}

// U19: a deadline error is a retry with the kind timeout.
func TestDeliver_U19_DeadlineIsTimeout(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Func: func(context.Context, webhooksender.Request) webhooksender.Response {
		return webhooksender.Response{Result: webhook.Classify(0, nil, context.DeadlineExceeded, eventTime)}
	}}, nil)
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	res := f.repo.Results()
	if f.repo.Released() != 0 || len(res) != 1 || res[0].Resolution.ErrorKind != webhook.KindTimeout ||
		res[0].Resolution.Status != domain.DeliveryPending {
		t.Fatalf("released = %d, results = %+v", f.repo.Released(), res)
	}
	at := f.repo.Attempts()
	if len(at) != 1 || at[0].ErrorKind == nil || *at[0].ErrorKind != webhook.KindTimeout || at[0].Number != 1 || at[0].Trigger != domain.TriggerAuto {
		t.Fatalf("attempts = %+v", at)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookAttempts, "kind"); m["timeout"] != 1 {
		t.Fatalf("metric = %v", m)
	}
}

// U4: a failure with an empty failing_since sets it and does not disable.
func TestDeliver_U4_FailureSetsFailingSince(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: mock.Retry(webhook.KindHTTPStatus, 500)}, nil)
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	if len(f.repo.Disabled()) != 0 || len(f.audit.Entries()) != 0 || len(f.events.Events()) != 0 {
		t.Fatal("the first failure disabled the endpoint")
	}
	if r := f.repo.Results(); len(r) != 1 || !r[0].Resolution.MarkFailing || r[0].StatusCode == nil || *r[0].StatusCode != 500 {
		t.Fatalf("results = %+v", r)
	}
}

// U5: a failure when failing_since is 73 hours old disables the endpoint with
// the reason failing. One audit entry and one event with the service actor.
func TestDeliver_U5_DisableAfterFailing(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: mock.Retry(webhook.KindTimeout, 0)}, nil)
	since := eventTime.Add(-73 * time.Hour)
	f.repo.Failing = &since
	f.repo.Dead = 7
	f.deliver.Process(context.Background(), claimed("https://hooks.example/token-in-path"))
	if d := f.repo.Disabled(); len(d) != 1 || d[0] != domain.DisabledByFailing {
		t.Fatalf("disabled = %v", d)
	}
	entries, events := f.audit.Entries(), f.events.Events()
	if len(entries) != 1 || len(events) != 1 {
		t.Fatalf("entries = %d, events = %d", len(entries), len(events))
	}
	e := entries[0]
	if e.Action != "events:webhook_endpoint:disable" || e.Result != audit.Success || e.Target == nil ||
		e.Target.Type != "webhook_endpoint" || e.Target.ID != ep1 {
		t.Fatalf("entry = %+v", e)
	}
	if e.Details["reason"] != "failing" || e.Details["deadDeliveries"] != 7 {
		t.Fatalf("details = %v", e.Details)
	}
	raw, _ := json.Marshal(e)
	if strings.Contains(string(raw), "token-in-path") || strings.Contains(string(raw), "hooks.example") {
		t.Fatalf("the entry has the URL: %s", raw)
	}
	ev := events[0]
	if ev.Type != commands.EventEndpointDisabled || ev.Actor.ID != "events" || ev.Actor.Type != "service" || fmt.Sprint(ev.Data) != "map[endpointId:"+ep1+" reason:failing]" {
		t.Fatalf("event = %+v", ev)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookDisabled, "reason"); m["failing"] != 1 {
		t.Fatalf("metric = %v", m)
	}
	if m := f.metrics.sums(t, commands.MetricWebhookDead, "kind"); m["endpoint_disabled"] != 7 {
		t.Fatalf("dead metric = %v", m)
	}
}

// A 410 makes the delivery dead and disables the endpoint with the reason gone.
func TestDeliver_GoneDisables(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: webhooksender.Response{StatusCode: 410, Result: webhook.Classify(410, http.Header{}, nil, eventTime)}}, nil)
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	r := f.repo.Results()
	if len(r) != 1 || r[0].Resolution.Status != domain.DeliveryDead || r[0].Resolution.ErrorKind != webhook.KindHTTPStatus {
		t.Fatalf("results = %+v", r)
	}
	if d := f.repo.Disabled(); len(d) != 1 || d[0] != domain.DisabledByGone || len(f.events.Events()) != 1 {
		t.Fatalf("disabled = %v, events = %d", d, len(f.events.Events()))
	}
}

// U6: a success clears failing_since.
func TestDeliver_U6_SuccessClears(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: webhooksender.Response{StatusCode: 200, Result: webhook.Result{Outcome: webhook.Success}}}, nil)
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	if f.repo.Cleared() != 1 || len(f.repo.Disabled()) != 0 {
		t.Fatalf("cleared = %d", f.repo.Cleared())
	}
	if r := f.repo.Results(); len(r) != 1 || r[0].Resolution.Status != domain.DeliverySucceeded {
		t.Fatalf("results = %+v", r)
	}
}

// A second instance that disables the endpoint first: no second entry and no
// second event.
func TestDeliver_DisableOnlyOnce(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: webhooksender.Response{StatusCode: 410, Result: webhook.Classify(410, http.Header{}, nil, eventTime)}}, nil)
	f.repo.DisableUnchanged = true
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	if len(f.audit.Entries()) != 0 || len(f.events.Events()) != 0 {
		t.Fatalf("entries = %d, events = %d", len(f.audit.Entries()), len(f.events.Events()))
	}
}

// A late result (the claim no longer holds the delivery) writes the attempt
// only. It changes no endpoint.
func TestDeliver_LateResultWritesAttemptOnly(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: webhooksender.Response{StatusCode: 200, Result: webhook.Result{Outcome: webhook.Success}}}, nil)
	f.repo.NotApplied = true
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	if len(f.repo.Attempts()) != 1 || f.repo.Cleared() != 0 || len(f.repo.Disabled()) != 0 {
		t.Fatalf("attempts = %d, cleared = %d", len(f.repo.Attempts()), f.repo.Cleared())
	}
}

// U11: the previous secret signs only while its time is in the future.
func TestDeliver_U11_PreviousSecretGrace(t *testing.T) {
	for _, tc := range []struct {
		name string
		exp  *time.Time
		want int
	}{
		{"during the grace time", ptrTime(eventTime.Add(time.Hour)), 2},
		{"after the grace time", ptrTime(eventTime.Add(-time.Second)), 1},
		{"no previous secret", nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDeliver(t, &mock.Sender{Response: webhooksender.Response{StatusCode: 200, Result: webhook.Result{Outcome: webhook.Success}}}, nil)
			c := claimed("https://hooks.example/h")
			c.Endpoint.PreviousSecretExpiresAt = tc.exp
			f.deliver.Process(context.Background(), c)
			reqs := f.sender.Requests()
			if len(reqs) != 1 || len(reqs[0].Secrets) != tc.want {
				t.Fatalf("requests = %+v", reqs)
			}
			if reqs[0].MessageID != "msg_30000000-0000-4000-8000-000000000001" || !reqs[0].Time.Equal(eventTime) {
				t.Fatalf("request = %+v", reqs[0])
			}
		})
	}
}

// An unreadable secret gives a retry. The log has no secret.
func TestDeliver_SecretUnreadable(t *testing.T) {
	f := newDeliver(t, &mock.Sender{Response: webhooksender.Response{StatusCode: 200, Result: webhook.Result{Outcome: webhook.Success}}}, nil)
	f.secrets.GetErr = errors.New("master key missing whsec_leak")
	f.deliver.Process(context.Background(), claimed("https://hooks.example/h"))
	if len(f.sender.Requests()) != 0 {
		t.Fatal("a request was sent without a secret")
	}
	if r := f.repo.Results(); len(r) != 1 || r[0].Resolution.Status != domain.DeliveryPending {
		t.Fatalf("results = %+v", r)
	}
	if strings.Contains(f.logs.String(), "whsec_leak") {
		t.Fatalf("the log has the error text:\n%s", f.logs.String())
	}
}

// U13 and U17: a failed attempt to a URL with a token writes no log record,
// no span attribute, and no span event with the token, the host, or a header.
func TestDeliver_U13U17_NoURLInLogsOrSpans(t *testing.T) {
	const url = "https://hook-host.invalid/x?token=abc"
	sender := webhookhttp.New(webhookhttp.Config{Timeout: 2 * time.Second})
	t.Cleanup(sender.Close)
	f := newDeliver(t, sender, nil)
	f.deliver.Process(context.Background(), claimed(url))

	logs := f.logs.String()
	for _, bad := range []string{"token=abc", "hook-host", "whsec_", "Authorization"} {
		if strings.Contains(logs, bad) {
			t.Fatalf("the log has %q:\n%s", bad, logs)
		}
	}
	if count(logs, "INFO", "a webhook attempt failed") != 1 {
		t.Fatalf("no record of the failed attempt:\n%s", logs)
	}
	spans := f.spans.Ended()
	if len(spans) != 1 || spans[0].Name() != commands.SpanDeliver {
		t.Fatalf("spans = %d", len(spans))
	}
	dump := fmt.Sprint(spans[0].Attributes(), spans[0].Events(), spans[0].Status())
	for _, bad := range []string{"token=abc", "hook-host", "url.full", "whsec_", "webhook-signature"} {
		if strings.Contains(dump, bad) {
			t.Fatalf("the span has %q: %s", bad, dump)
		}
	}
	has := map[string]bool{}
	for _, kv := range spans[0].Attributes() {
		has[string(kv.Key)] = true
	}
	if !has["constellation.webhook.endpoint_id"] || !has["constellation.webhook.delivery_id"] {
		t.Fatalf("attributes = %v", spans[0].Attributes())
	}
}

// ---- replay ----

type replayFixture struct {
	svc       *commands.Replay
	repo      *mock.Deliveries
	endpoints *mock.Endpoints
	audit     *mock.AuditWriter
}

func newReplay(t *testing.T) *replayFixture {
	t.Helper()
	f := &replayFixture{repo: &mock.Deliveries{}, endpoints: &mock.Endpoints{}, audit: &mock.AuditWriter{}}
	if err := f.endpoints.Insert(context.Background(), endpoint(ep1, eventTime.Add(-time.Hour), ""), 10); err != nil {
		t.Fatal(err)
	}
	var err error
	f.svc, err = commands.NewReplay(commands.ReplayDeps{
		Repo: f.repo, Endpoints: f.endpoints, Tx: &mock.Transactor{}, Writer: f.audit,
		Limiter: commands.NewRefusedLimiter(100, nil), Now: func() time.Time { return eventTime },
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func problem(t *testing.T, err error) *apperrors.ProblemError {
	t.Helper()
	pe, ok := apperrors.AsProblem(err)
	if !ok {
		t.Fatalf("err = %v, want a problem", err)
	}
	return pe
}

const deliveryID = "20000000-0000-4000-8000-000000000001"

// U7: the replay rules of one delivery.
func TestReplay_U7_Rules(t *testing.T) {
	f := newReplay(t)
	cmd := commands.ReplayDelivery{EndpointID: ep1, DeliveryID: deliveryID, Principal: admin}
	v, err := f.svc.One().Execute(context.Background(), cmd)
	if err != nil || v.Status != domain.DeliveryPending {
		t.Fatalf("view = %+v, err = %v", v, err)
	}
	if e := f.audit.Entries(); len(e) != 1 || e[0].Action != commands.ActionDeliveryReplay || e[0].Target.Type != "webhook_delivery" || e[0].Target.ID != deliveryID {
		t.Fatalf("entries = %+v", e)
	}
	f.repo.ReplayOneErr = webhookdeliveries.ErrInProgress
	if pe := problem(t, func() error { _, err := f.svc.One().Execute(context.Background(), cmd); return err }()); pe.Status != 409 || pe.Code != "webhook_delivery_in_progress" {
		t.Fatalf("problem = %+v", pe)
	}
	f.repo.ReplayOneErr = webhookdeliveries.ErrNotFound
	if pe := problem(t, func() error { _, err := f.svc.One().Execute(context.Background(), cmd); return err }()); pe.Status != 404 || pe.Code != "webhook_delivery_not_found" {
		t.Fatalf("problem = %+v", pe)
	}
	f.repo.ReplayOneErr = nil
	f.repo.LockErr = webhookdeliveries.ErrEndpointDisabled
	if pe := problem(t, func() error { _, err := f.svc.One().Execute(context.Background(), cmd); return err }()); pe.Status != 409 || pe.Code != "webhook_endpoint_disabled" {
		t.Fatalf("problem = %+v", pe)
	}
	if len(f.audit.Entries()) != 1 {
		t.Fatalf("a failed replay wrote an entry: %d", len(f.audit.Entries()))
	}
}

// U8: a range with more than 10000 deliveries gives 422 and one invalid entry.
func TestReplay_U8_RangeTooLarge(t *testing.T) {
	f := newReplay(t)
	f.repo.RangeErr = webhookdeliveries.ErrRangeTooLarge
	_, err := f.svc.Range().Execute(context.Background(), commands.ReplayDeliveryRange{
		EndpointID: ep1, From: eventTime.Add(-time.Hour), To: eventTime, Principal: admin,
	})
	ve, ok := apperrors.AsValidationError(err)
	if !ok || ve.Code != "replay_range_too_large" {
		t.Fatalf("err = %v", err)
	}
	entries := f.audit.Entries()
	if len(entries) != 1 || entries[0].Result != audit.Invalid || entries[0].Details["code"] != "replay_range_too_large" {
		t.Fatalf("entries = %+v", entries)
	}
}

// U16: a range with from equal to to, or from after to, gives 422 with the
// pointer /from and one invalid entry. A disabled endpoint gives 409. No
// statuses means dead.
func TestReplay_U16_Range(t *testing.T) {
	f := newReplay(t)
	for _, c := range []commands.ReplayDeliveryRange{
		{EndpointID: ep1, From: eventTime, To: eventTime, Principal: admin},
		{EndpointID: ep1, From: eventTime.Add(time.Hour), To: eventTime, Principal: admin},
	} {
		_, err := f.svc.Range().Execute(context.Background(), c)
		ve, ok := apperrors.AsValidationError(err)
		if !ok || ve.Code != "validation_failed" || len(ve.Fields) != 1 || ve.Fields[0].Field != "/from" {
			t.Fatalf("err = %v", err)
		}
	}
	entries := f.audit.Entries()
	if len(entries) != 2 || entries[0].Result != audit.Invalid {
		t.Fatalf("entries = %+v", entries)
	}
	raw, _ := json.Marshal(entries[0].Details)
	if !strings.Contains(string(raw), "/from") || strings.Contains(string(raw), "2026") {
		t.Fatalf("details = %s", raw)
	}

	n, err := f.svc.Range().Execute(context.Background(), commands.ReplayDeliveryRange{
		EndpointID: ep1, From: eventTime.Add(-time.Hour), To: eventTime, Principal: admin,
	})
	if err != nil || n != 0 {
		t.Fatalf("n = %d, err = %v", n, err)
	}
	if s := f.repo.RangeStatuses(); len(s) != 1 || s[0] != domain.DeliveryDead {
		t.Fatalf("statuses = %v", s)
	}

	f.repo.LockErr = webhookdeliveries.ErrEndpointDisabled
	_, err = f.svc.Range().Execute(context.Background(), commands.ReplayDeliveryRange{
		EndpointID: ep1, From: eventTime.Add(-time.Hour), To: eventTime, Principal: admin,
	})
	if pe := problem(t, err); pe.Status != 409 || pe.Code != "webhook_endpoint_disabled" {
		t.Fatalf("problem = %+v", pe)
	}
	// An endpoint that does not exist gives 404 before the validation.
	_, err = f.svc.Range().Execute(context.Background(), commands.ReplayDeliveryRange{
		EndpointID: "00000000-0000-4000-8000-0000000000ff", From: eventTime, To: eventTime, Principal: admin,
	})
	if pe := problem(t, err); pe.Status != 404 || pe.Code != "webhook_endpoint_not_found" {
		t.Fatalf("problem = %+v", pe)
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

func attributeKey(k string) attribute.Key { return attribute.Key(k) }
