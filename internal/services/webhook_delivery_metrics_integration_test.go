//go:build integration

package services_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/resources/test/testserver"
)

// I26: the metrics after a retry and a success, a 410, and a refused address.
// The counters of the delivery and the counter constellation.egress.refused
// have the expected values on the meter provider of the service. No attribute
// has an endpoint ID, a URL, or a host.
func TestDL_I26_Metrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	first := dlServer(t, testserver.WithMeterProvider(mp))
	registerOK(t, first, "helpdesk-svc", "helpdesk", newType(helpdeskType), newType(closedType), newType("helpdesk.ticket.reopened"))
	retrying := newReceiver(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	gone := newReceiver(t, status(http.StatusGone))
	idle := newReceiver(t, nil)
	a := endpointFor(t, first, retrying.url("/a"), nil)
	b := endpointFor(t, first, gone.url("/b"), map[string]any{"eventTypes": []string{closedType}})
	c := endpointFor(t, first, idle.url("/c"), map[string]any{"eventTypes": []string{"helpdesk.ticket.reopened"}})
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-26a", helpdeskType, map[string]any{})
	pub.publish("evt-26b", closedType, map[string]any{})
	waitStatus(t, first, a.ID, "succeeded", 1)
	waitStatus(t, first, b.ID, "dead", 1)
	first.Stop()

	second := started(t, testserver.WithDB(first.DB), testserver.WithMeterProvider(mp), withConfig(func(cfg *config.Config) {
		cfg.Webhooks.AllowInsecureHTTP = true
		cfg.Webhooks.AllowedTargetCIDRs = ""
	}))
	pub.publish("evt-26c", "helpdesk.ticket.reopened", map[string]any{})
	eventually(t, 30*time.Second, "an attempt with address_refused", func() bool {
		items := listDeliveries(t, second, c.ID, "")
		return len(items) == 1 && items[0].LastErrorKind != nil && *items[0].LastErrorKind == "address_refused"
	})

	text := collectNames(t, reader,
		"constellation.events.webhook.matched", "constellation.events.webhook.attempts",
		"constellation.events.webhook.deliveries.dead", "constellation.events.webhook.disabled", "constellation.egress.refused")
	for _, want := range []string{
		"constellation.events.webhook.matched{outcome=matched}=3",
		"constellation.events.webhook.attempts{kind=http_status,outcome=retry}=1",
		"constellation.events.webhook.attempts{kind=none,outcome=success}=1",
		"constellation.events.webhook.attempts{kind=http_status,outcome=gone}=1",
		"constellation.events.webhook.attempts{kind=address_refused,outcome=retry}=",
		"constellation.events.webhook.deliveries.dead{kind=http_status}=1",
		"constellation.events.webhook.disabled{reason=gone}=1",
		"constellation.egress.refused{",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("the metrics do not have %q:\n%s", want, text)
		}
	}
	for _, bad := range []string{a.ID, b.ID, c.ID, "127.0.0.1", "localhost", "http://", "/a", "/b", "/c"} {
		if strings.Contains(text, bad) {
			t.Fatalf("the metrics have %q:\n%s", bad, text)
		}
	}
	if v, ok := gaugeValue(t, reader, "constellation.events.webhook.due"); !ok || v < 0 {
		t.Fatalf("the gauge due = %v, found = %v", v, ok)
	}
	if h := histogramCount(t, reader, "constellation.events.webhook.attempt.duration"); h < 4 {
		t.Fatalf("duration count = %d", h)
	}
}

// The fan-out works with the Valkey user of the service in production: it has
// the consumer selector of platform-go on the event streams.
func TestDL_ValkeyACL(t *testing.T) {
	srv := dlServer(t, testserver.WithValkeyACL())
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-acl", helpdeskType, map[string]any{})
	waitStatus(t, srv, e.ID, "succeeded", 1)
	if n := len(rc.requests("/hook")); n != 1 {
		t.Fatalf("requests = %d", n)
	}
}
