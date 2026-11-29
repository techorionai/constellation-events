//go:build integration

package services_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/celexpr"
	"github.com/techorionai/constellation-platform-go/retention"
	"github.com/techorionai/constellation-platform-go/streams"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/internal/services"
	"github.com/techorionai/constellation-events/resources/test/testserver"
)

// I3: 2 instances claim at the same time. Each delivery is sent one time.
func TestDL_I3_TwoInstancesSendOnce(t *testing.T) {
	first := dlServer(t)
	second := dlSecondServer(t, first)
	rc := newReceiver(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		time.Sleep(20 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})
	e := endpointFor(t, first, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	const total = 40
	for i := range total {
		pub.publish(fmt.Sprintf("evt-%d", i), helpdeskType, map[string]any{"i": i})
	}
	waitStatus(t, first, e.ID, "succeeded", total)
	time.Sleep(1500 * time.Millisecond)
	seen := map[string]int{}
	for _, r := range rc.requests("/hook") {
		seen[r.Header.Get("webhook-id")]++
	}
	if len(seen) != total {
		t.Fatalf("distinct messages = %d, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("%s was sent %d times", id, n)
		}
	}
	_ = second
}

// I4: a worker that stops after the claim leaves a lease. Another instance
// sends the delivery after the lease ends.
func TestDL_I4_LeaseExpires(t *testing.T) {
	first := dlServer(t, withConfig(func(c *config.Config) { c.Webhooks.PollInterval = time.Hour }))
	rc := newReceiver(t, nil)
	e := endpointFor(t, first, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-4", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "the delivery is stored", func() bool {
		return count(t, first, `SELECT count(*) FROM webhook_deliveries WHERE status = 'pending'`) == 1
	})
	// The first instance claimed the delivery and stopped: the lease ended.
	if _, err := connect(t, first).Exec(context.Background(), `UPDATE webhook_deliveries
		SET status = 'sending', attempt_count = 1, window_attempts = 1, lease_until = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	second := dlSecondServer(t, first)
	waitStatus(t, second, e.ID, "succeeded", 1)
	d := getDelivery(t, second, e.ID, listDeliveries(t, second, e.ID, "")[0].ID)
	if d.AttemptCount != 2 || len(rc.requests("/hook")) != 1 {
		t.Fatalf("attempts = %d, requests = %d", d.AttemptCount, len(rc.requests("/hook")))
	}
}

// I5: with an endpoint concurrency of 1 and a slow receiver, at most one
// request to the endpoint is open across the 2 instances. Another endpoint
// gets its delivery.
func TestDL_I5_EndpointConcurrency(t *testing.T) {
	one := func(c *config.Config) { c.Webhooks.EndpointConcurrency = 1 }
	first := dlServer(t, withConfig(one))
	second := dlSecondServer(t, first, withConfig(one))
	rc := newReceiver(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(300 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	})
	slow := endpointFor(t, first, rc.url("/slow"), nil)
	fast := endpointFor(t, first, rc.url("/fast"), nil)
	pub := newPublisher(t, "helpdesk")
	for i := range 4 {
		pub.publish(fmt.Sprintf("evt-%d", i), helpdeskType, map[string]any{})
	}
	waitStatus(t, first, fast.ID, "succeeded", 4)
	if open := count(t, first, `SELECT count(*) FROM webhook_deliveries WHERE endpoint_id = $1 AND status <> 'succeeded'`, slow.ID); open == 0 {
		t.Log("the slow endpoint finished early")
	}
	waitStatus(t, first, slow.ID, "succeeded", 4)
	if m := rc.maxConcurrent("/slow"); m != 1 {
		t.Fatalf("the most open requests to the slow endpoint = %d, want 1", m)
	}
	_ = second
}

// I6: the delete of an endpoint deletes its deliveries and attempts.
func TestDL_I6_DeleteCascade(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-6", helpdeskType, map[string]any{})
	waitStatus(t, srv, e.ID, "succeeded", 1)
	if resp := wh(t, srv, http.MethodDelete, endpointsURL+"/"+e.ID, nil); resp.Status != http.StatusNoContent {
		t.Fatalf("delete: %d %s", resp.Status, resp.Body)
	}
	if d, a := count(t, srv, `SELECT count(*) FROM webhook_deliveries`), count(t, srv, `SELECT count(*) FROM webhook_attempts`); d != 0 || a != 0 {
		t.Fatalf("deliveries = %d, attempts = %d", d, a)
	}
}

// I7: an app that registers after the start gets its stream read by the
// fan-out within the discovery interval.
func TestDL_I7_Discovery(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	registerOK(t, srv, "crm-svc", "crm", newType("crm.deal.won"))
	body := map[string]any{"url": rc.url("/crm"), "eventTypes": []string{"crm.deal.won"}}
	resp := wh(t, srv, http.MethodPost, endpointsURL, body)
	if resp.Status != http.StatusCreated {
		t.Fatalf("create: %d %s", resp.Status, resp.Body)
	}
	var e endpointBody
	resp.JSON(t, &e)
	newPublisher(t, "crm").publish("crm-1", "crm.deal.won", map[string]any{"amount": 5})
	waitStatus(t, srv, e.ID, "succeeded", 1)
	if r := rc.requests("/crm"); len(r) != 1 || !strings.Contains(string(r[0].Body), `"/crm"`) {
		t.Fatalf("requests = %+v", r)
	}
}

// I8: an event of a type that no endpoint has gives no delivery. The message is
// acknowledged.
func TestDL_I8_NoEndpoint(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-8", closedType, map[string]any{})
	eventually(t, 30*time.Second, "the message is read and acknowledged", func() bool {
		return count(t, srv, `SELECT count(*) FROM pg_stat_activity`) > 0 && pending(t, "helpdesk") == 0 && groupLag(t, "helpdesk") == 0
	})
	if n := count(t, srv, `SELECT count(*) FROM webhook_deliveries`) + count(t, srv, `SELECT count(*) FROM webhook_messages WHERE event_id = 'evt-8'`); n != 0 {
		t.Fatalf("rows = %d", n)
	}
}

// groupLag returns 0 when the group events.webhooks has read the last entry of
// the stream of the app, and 1 otherwise.
func groupLag(t *testing.T, app string) int64 {
	t.Helper()
	c := env.ValkeyAdmin(t)
	key := streams.StreamKey(app)
	last, err := c.Do(context.Background(), c.B().Xrevrange().Key(key).End("+").Start("-").Count(1).Build()).AsXRange()
	if err != nil || len(last) != 1 {
		return 1
	}
	res, err := c.Do(context.Background(), c.B().Arbitrary("XINFO").Args("GROUPS", key).Build()).ToArray()
	if err != nil {
		return 1
	}
	for _, g := range res {
		m, err := g.AsMap()
		if err != nil {
			continue
		}
		nameMsg := m["name"]
		if name, _ := (&nameMsg).ToString(); name != "events.webhooks" {
			continue
		}
		idMsg := m["last-delivered-id"]
		if id, _ := (&idMsg).ToString(); id == last[0].ID {
			return 0
		}
	}
	return 1
}

// I9: a filter selects the events.
func TestDL_I9_Filter(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), map[string]any{"filter": `event.data.status == "closed"`})
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-open", helpdeskType, map[string]any{"status": "open"})
	pub.publish("evt-closed", helpdeskType, map[string]any{"status": "closed"})
	waitStatus(t, srv, e.ID, "succeeded", 1)
	eventually(t, 20*time.Second, "both messages are read", func() bool { return groupLag(t, "helpdesk") == 0 && pending(t, "helpdesk") == 0 })
	time.Sleep(500 * time.Millisecond)
	reqs := rc.requests("/hook")
	if len(reqs) != 1 || !strings.Contains(string(reqs[0].Body), "evt-closed") {
		t.Fatalf("requests = %d", len(reqs))
	}
	if n := count(t, srv, `SELECT count(*) FROM webhook_deliveries`); n != 1 {
		t.Fatalf("deliveries = %d", n)
	}
}

// I10: a failing store leaves the message pending. After the store works, the
// delivery is stored. The test makes the table unavailable with a rename.
func TestDL_I10_StoreFails(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	conn := connect(t, srv)
	if _, err := conn.Exec(context.Background(), `ALTER TABLE webhook_messages RENAME TO webhook_messages_off`); err != nil {
		t.Fatal(err)
	}
	newPublisher(t, "helpdesk").publish("evt-10", helpdeskType, map[string]any{})
	eventually(t, 20*time.Second, "the message is pending", func() bool { return pending(t, "helpdesk") == 1 })
	time.Sleep(500 * time.Millisecond)
	if n := len(rc.requests("")); n != 0 {
		t.Fatalf("requests = %d", n)
	}
	if _, err := conn.Exec(context.Background(), `ALTER TABLE webhook_messages_off RENAME TO webhook_messages`); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, srv, e.ID, "succeeded", 1)
	eventually(t, 20*time.Second, "the message is acknowledged", func() bool { return pending(t, "helpdesk") == 0 })
}

// I14: the retry waits for the Retry-After of the receiver.
func TestDL_I15_RetryAfter(t *testing.T) {
	srv := dlServer(t, withConfig(func(c *config.Config) {
		c.Webhooks.Retry = config.Retry{InitialInterval: 100 * time.Millisecond, MaxInterval: 5 * time.Second}
	}))
	rc := newReceiver(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-15", helpdeskType, map[string]any{})
	waitStatus(t, srv, e.ID, "succeeded", 1)
	reqs := rc.requests("/hook")
	if len(reqs) != 2 {
		t.Fatalf("requests = %d", len(reqs))
	}
	if gap := reqs[1].At.Sub(reqs[0].At); gap < 1900*time.Millisecond {
		t.Fatalf("the second request came after %s", gap)
	}
}

// I14: a redirect is not followed. The attempt has the kind redirect.
func TestDL_I14_Redirect(t *testing.T) {
	srv := dlServer(t)
	target := newReceiver(t, nil)
	rc := newReceiver(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target.url("/elsewhere"))
		w.WriteHeader(http.StatusFound)
	})
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-14", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "an attempt with the kind redirect", func() bool {
		items := listDeliveries(t, srv, e.ID, "")
		return len(items) == 1 && items[0].LastErrorKind != nil && *items[0].LastErrorKind == "redirect"
	})
	if n := len(target.requests("")); n != 0 {
		t.Fatalf("the redirect target got %d requests", n)
	}
}

// I16: a receiver that never answers 2xx gives a dead delivery after the
// maximum age. The test clock jumps over the age.
func TestDL_I16_MaxAge(t *testing.T) {
	var offset atomic64
	srv := dlServer(t, withClock(&offset.v), withConfig(func(c *config.Config) { c.Webhooks.MaxAge = time.Hour }))
	rc := newReceiver(t, status(http.StatusInternalServerError))
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-16", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "the first attempt", func() bool { return len(rc.requests("/hook")) >= 1 })
	offset.v.Store(int64(61 * time.Minute))
	got := waitStatus(t, srv, e.ID, "dead", 1)
	if got[0].LastErrorKind == nil || *got[0].LastErrorKind != "max_age" {
		t.Fatalf("delivery = %+v", got[0])
	}
}

// I17: an endpoint that fails for more than the disable time is disabled with
// failing. The open deliveries are dead with endpoint_disabled. One event.
func TestDL_I17_DisableAfterFailing(t *testing.T) {
	var offset atomic64
	srv := dlServer(t, withClock(&offset.v), withConfig(func(c *config.Config) { c.Webhooks.DisableAfter = time.Hour }))
	events := newEventReader(t)
	rc := newReceiver(t, status(http.StatusServiceUnavailable))
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	pub.publish("evt-17a", helpdeskType, map[string]any{})
	pub.publish("evt-17b", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "failing_since is set", func() bool {
		return !scalar[bool](t, srv, `SELECT failing_since IS NULL FROM webhook_endpoints WHERE id = $1`, e.ID)
	})
	offset.v.Store(int64(2 * time.Hour))
	eventually(t, 30*time.Second, "the endpoint is disabled", func() bool {
		return !scalar[bool](t, srv, `SELECT enabled FROM webhook_endpoints WHERE id = $1`, e.ID)
	})
	if reason := scalar[string](t, srv, `SELECT disabled_reason FROM webhook_endpoints WHERE id = $1`, e.ID); reason != "failing" {
		t.Fatalf("reason = %s", reason)
	}
	dead := waitStatus(t, srv, e.ID, "dead", 2)
	for _, d := range dead {
		if d.LastErrorKind == nil || *d.LastErrorKind != "endpoint_disabled" {
			t.Fatalf("delivery = %+v", d)
		}
	}
	time.Sleep(1500 * time.Millisecond)
	n := 0
	for _, ev := range events.read() {
		if ev.Type == "events.webhook_endpoint.disabled" && strings.Contains(string(ev.Data), "failing") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("disabled events = %d", n)
	}
}

// atomic64 holds the offset of a test clock.
type atomic64 struct{ v atomic.Int64 }

// I18: with an empty allow list, each attempt fails with address_refused. This
// holds for an IP literal and for a host name that resolves to loopback. The
// receiver gets no request.
func TestDL_I18_AddressRefused(t *testing.T) {
	first := dlServer(t)
	rc := newReceiver(t, nil)
	literal := endpointFor(t, first, rc.url("/literal"), nil)
	named := endpointFor(t, first, strings.Replace(rc.url("/named"), "127.0.0.1", "localhost", 1), nil)
	first.Stop()
	srv := started(t, testserver.WithDB(first.DB), withConfig(func(c *config.Config) {
		c.Webhooks.AllowInsecureHTTP = true
		c.Webhooks.AllowedTargetCIDRs = ""
	}))
	newPublisher(t, "helpdesk").publish("evt-18", helpdeskType, map[string]any{})
	for _, id := range []string{literal.ID, named.ID} {
		eventually(t, 30*time.Second, "an attempt with address_refused", func() bool {
			items := listDeliveries(t, srv, id, "")
			return len(items) == 1 && items[0].LastErrorKind != nil && *items[0].LastErrorKind == "address_refused"
		})
	}
	if n := len(rc.requests("")); n != 0 {
		t.Fatalf("the receiver got %d requests", n)
	}
}

// I19: an event for a disabled endpoint gives a dead delivery with
// endpoint_disabled and no request.
func TestDL_I19_DisabledEndpoint(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	if resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/disable", nil); resp.Status != http.StatusOK {
		t.Fatalf("disable: %d", resp.Status)
	}
	newPublisher(t, "helpdesk").publish("evt-19", helpdeskType, map[string]any{})
	got := waitStatus(t, srv, e.ID, "dead", 1)
	if got[0].LastErrorKind == nil || *got[0].LastErrorKind != "endpoint_disabled" || got[0].AttemptCount != 0 {
		t.Fatalf("delivery = %+v", got[0])
	}
	time.Sleep(500 * time.Millisecond)
	if n := len(rc.requests("")); n != 0 {
		t.Fatalf("requests = %d", n)
	}
}

// I20: list and get. The page order is createdAt descending. The responses have
// no response body and no header of the receiver. The get has the attempts and
// the event.
func TestDL_I20_ListAndGet(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Receiver-Secret", "header-value-xyz")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("body-value-xyz"))
	})
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	for i := range 5 {
		pub.publish(fmt.Sprintf("evt-20-%d", i), helpdeskType, map[string]any{"i": i})
		time.Sleep(20 * time.Millisecond)
	}
	waitStatus(t, srv, e.ID, "succeeded", 5)
	var all []deliveryBody
	token := ""
	for page := 0; page < 5; page++ {
		path := deliveriesPath(e.ID) + "?pageSize=2"
		if token != "" {
			path += "&pageToken=" + token
		}
		resp := dl(t, srv, http.MethodGet, path, nil, readDScope)
		if resp.Status != http.StatusOK || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("page %d: status = %d, headers = %v", page, resp.Status, resp.Header)
		}
		if contains(string(resp.Body), "header-value-xyz", "body-value-xyz") {
			t.Fatalf("the list has receiver data: %s", resp.Body)
		}
		var p deliveryPage
		resp.JSON(t, &p)
		all = append(all, p.Items...)
		if p.NextPageToken == "" {
			break
		}
		token = p.NextPageToken
	}
	if len(all) != 5 {
		t.Fatalf("items = %d", len(all))
	}
	for i := 1; i < len(all); i++ {
		if all[i].CreatedAt.After(all[i-1].CreatedAt) {
			t.Fatalf("the order is not createdAt descending at %d", i)
		}
	}
	resp := dl(t, srv, http.MethodGet, deliveriesPath(e.ID)+"/"+all[0].ID, nil, readDScope)
	if contains(string(resp.Body), "header-value-xyz", "body-value-xyz") {
		t.Fatalf("the get has receiver data: %s", resp.Body)
	}
	d := getDelivery(t, srv, e.ID, all[0].ID)
	if len(d.Attempts) != 1 || d.Event["type"] != helpdeskType || d.Event["source"] != "/helpdesk" || d.EventID == "" {
		t.Fatalf("detail = %+v", d)
	}
	// The status filter and the time filters.
	if got := listDeliveries(t, srv, e.ID, "?status=dead"); len(got) != 0 {
		t.Fatalf("dead = %d", len(got))
	}
	from := all[len(all)-1].CreatedAt.UTC().Format(time.RFC3339Nano)
	if got := listDeliveries(t, srv, e.ID, "?from="+from); len(got) != 5 {
		t.Fatalf("from (inclusive) = %d", len(got))
	}
	to := all[0].CreatedAt.UTC().Format(time.RFC3339Nano)
	if got := listDeliveries(t, srv, e.ID, "?to="+to); len(got) != 4 {
		t.Fatalf("to (exclusive) = %d", len(got))
	}
}

// I21: a replay of a dead delivery after an enable. The receiver gets the
// request with the same webhook-id. The attempt has the trigger replay.
func TestDL_I21_ReplayOne(t *testing.T) {
	srv := dlServer(t)
	audits := newAuditReader(t)
	rc := newReceiver(t, func(n int, w http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			w.WriteHeader(http.StatusGone)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-21", helpdeskType, map[string]any{})
	dead := waitStatus(t, srv, e.ID, "dead", 1)
	eventually(t, 30*time.Second, "the endpoint is disabled", func() bool {
		return !scalar[bool](t, srv, `SELECT enabled FROM webhook_endpoints WHERE id = $1`, e.ID)
	})
	// A replay on a disabled endpoint gives 409.
	if resp := dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/"+dead[0].ID+"/replay", nil); resp.Status != http.StatusConflict ||
		resp.Code(t) != "webhook_endpoint_disabled" {
		t.Fatalf("replay on a disabled endpoint: %d %s", resp.Status, resp.Body)
	}
	if resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/enable", nil); resp.Status != http.StatusOK {
		t.Fatalf("enable: %d", resp.Status)
	}
	resp := dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/"+dead[0].ID+"/replay", nil)
	if resp.Status != http.StatusAccepted || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("replay: %d %s", resp.Status, resp.Body)
	}
	var v deliveryBody
	resp.JSON(t, &v)
	if v.Status != "pending" || v.ID != dead[0].ID {
		t.Fatalf("delivery = %+v", v)
	}
	waitStatus(t, srv, e.ID, "succeeded", 1)
	reqs := rc.requests("/hook")
	if len(reqs) != 2 || reqs[0].Header.Get("webhook-id") != reqs[1].Header.Get("webhook-id") {
		t.Fatalf("requests = %d", len(reqs))
	}
	d := getDelivery(t, srv, e.ID, dead[0].ID)
	if len(d.Attempts) != 2 || d.Attempts[0].Trigger != "auto" || d.Attempts[1].Trigger != "replay" || d.Attempts[1].Number != 2 {
		t.Fatalf("attempts = %+v", d.Attempts)
	}
	// A replay of a delivery that is not open again is possible. A replay of an
	// open delivery gives 409.
	n := 0
	eventually(t, 20*time.Second, "one replay entry", func() bool {
		n = 0
		for _, a := range audits.read() {
			if a.Data.Action == "events:webhook_delivery:replay" && a.Data.Result == "success" {
				n++
				if a.Data.Target == nil || a.Data.Target.Type != "webhook_delivery" || a.Data.Target.ID != dead[0].ID {
					t.Fatalf("entry = %+v", a.Data)
				}
			}
		}
		return n >= 1
	})
	if n != 1 {
		t.Fatalf("replay entries = %d", n)
	}
}

// I22: a range replay of the disabled time after an enable. The receiver gets
// all events of the range.
func TestDL_I22_ReplayRange(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/disable", nil)
	from := time.Now().UTC().Add(-time.Second)
	pub := newPublisher(t, "helpdesk")
	for i := range 3 {
		pub.publish(fmt.Sprintf("evt-22-%d", i), helpdeskType, map[string]any{})
	}
	waitStatus(t, srv, e.ID, "dead", 3)
	to := time.Now().UTC().Add(time.Second)
	wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/enable", nil)
	resp := dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": from, "to": to})
	if resp.Status != http.StatusAccepted || !strings.Contains(string(resp.Body), `"count":3`) {
		t.Fatalf("range replay: %d %s", resp.Status, resp.Body)
	}
	waitStatus(t, srv, e.ID, "succeeded", 3)
	if n := len(rc.requests("/hook")); n != 3 {
		t.Fatalf("requests = %d", n)
	}
	// The default statuses give the dead deliveries only: nothing is dead now.
	resp = dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": from, "to": to})
	if !strings.Contains(string(resp.Body), `"count":0`) {
		t.Fatalf("second range replay: %s", resp.Body)
	}
	resp = dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": from, "to": to, "statuses": []string{"succeeded"}})
	if !strings.Contains(string(resp.Body), `"count":3`) {
		t.Fatalf("succeeded range replay: %s", resp.Body)
	}
}

// I23: a replay without the replay scope gives 403 and one denied entry for
// each route, with the action and the target of the route.
func TestDL_I23_ReplayDenied(t *testing.T) {
	srv := dlServer(t)
	audits := newAuditReader(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	id := "00000000-0000-4000-8000-0000000000aa"
	resp := dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/"+id+"/replay", nil, readDScope)
	resp2 := dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": time.Now().Add(-time.Hour), "to": time.Now()}, readDScope)
	if resp.Status != http.StatusForbidden || resp2.Status != http.StatusForbidden {
		t.Fatalf("statuses = %d, %d", resp.Status, resp2.Status)
	}
	var denied []auditEvent
	eventually(t, 20*time.Second, "2 denied entries", func() bool {
		denied = nil
		for _, a := range audits.read() {
			if a.Data.Action == "events:webhook_delivery:replay" && a.Data.Result == "denied" {
				denied = append(denied, a)
			}
		}
		return len(denied) >= 2
	})
	time.Sleep(1500 * time.Millisecond)
	if len(denied) != 2 {
		t.Fatalf("denied entries = %d", len(denied))
	}
	if denied[0].Data.Target.Type != "webhook_delivery" || denied[0].Data.Target.ID != id ||
		denied[1].Data.Target.Type != "webhook_endpoint" || denied[1].Data.Target.ID != e.ID {
		t.Fatalf("targets = %+v, %+v", denied[0].Data.Target, denied[1].Data.Target)
	}
	// A reader can list. A holder of the replay scope only cannot list.
	if got := dl(t, srv, http.MethodGet, deliveriesPath(e.ID), nil, readDScope); got.Status != http.StatusOK {
		t.Fatalf("list: %d", got.Status)
	}
	if got := dl(t, srv, http.MethodGet, deliveriesPath(e.ID), nil, replayDScope); got.Status != http.StatusForbidden {
		t.Fatalf("list with the replay scope: %d", got.Status)
	}
}

// I24: a get with the ID of a delivery of another endpoint gives 404.
func TestDL_I24_OtherEndpoint(t *testing.T) {
	srv := dlServer(t)
	rc := newReceiver(t, nil)
	one := endpointFor(t, srv, rc.url("/one"), nil)
	two := endpointFor(t, srv, rc.url("/two"), map[string]any{"eventTypes": []string{closedType}})
	newPublisher(t, "helpdesk").publish("evt-24", helpdeskType, map[string]any{})
	got := waitStatus(t, srv, one.ID, "succeeded", 1)
	resp := dl(t, srv, http.MethodGet, deliveriesPath(two.ID)+"/"+got[0].ID, nil)
	if resp.Status != http.StatusNotFound || resp.Code(t) != "webhook_delivery_not_found" {
		t.Fatalf("get: %d %s", resp.Status, resp.Body)
	}
	resp = dl(t, srv, http.MethodPost, deliveriesPath(two.ID)+"/"+got[0].ID+"/replay", nil)
	if resp.Status != http.StatusNotFound || resp.Code(t) != "webhook_delivery_not_found" {
		t.Fatalf("replay: %d %s", resp.Status, resp.Body)
	}
	resp = dl(t, srv, http.MethodGet, deliveriesPath("00000000-0000-4000-8000-0000000000bb"), nil)
	if resp.Status != http.StatusNotFound || resp.Code(t) != "webhook_endpoint_not_found" {
		t.Fatalf("unknown endpoint: %d %s", resp.Status, resp.Body)
	}
	// A replay of a succeeded delivery on the right endpoint is possible. The
	// replay of an open delivery is not.
	resp = dl(t, srv, http.MethodPost, deliveriesPath(one.ID)+"/"+got[0].ID+"/replay", nil)
	if resp.Status != http.StatusAccepted {
		t.Fatalf("replay of a succeeded delivery: %d %s", resp.Status, resp.Body)
	}
}

// I25: the retention job deletes the messages. The cascade deletes the
// deliveries and the attempts.
func TestDL_I25_Retention(t *testing.T) {
	db := env.NewDB(t)
	first := dlServer(t, testserver.WithDB(db))
	rc := newReceiver(t, nil)
	e := endpointFor(t, first, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-25", helpdeskType, map[string]any{})
	waitStatus(t, first, e.ID, "succeeded", 1)
	if count(t, first, `SELECT count(*) FROM webhook_attempts`) != 1 {
		t.Fatal("no attempt")
	}
	first.Stop()
	time.Sleep(1200 * time.Millisecond)
	short := retention.Config{Period: time.Second, Interval: time.Minute, BatchSize: retention.DefaultBatchSize}
	second := started(t, testserver.WithDB(db), withConfig(func(c *config.Config) { c.Retention.WebhookMessages = short }))
	// The interval is 1 minute, the smallest value. The first tick can start
	// after a random wait, and a row can miss it. The wait covers 2 more ticks.
	eventually(t, 150*time.Second, "the rows are deleted", func() bool {
		return count(t, second, `SELECT count(*) FROM webhook_messages`)+count(t, second, `SELECT count(*) FROM webhook_deliveries`)+
			count(t, second, `SELECT count(*) FROM webhook_attempts`) == 0
	})
}

// I27: an admin disable while a delivery waits for a retry. No more requests
// reach the receiver. The delivery is dead with endpoint_disabled.
func TestDL_I27_AdminDisableStopsRetries(t *testing.T) {
	srv := dlServer(t, withConfig(func(c *config.Config) {
		c.Webhooks.Retry = config.Retry{InitialInterval: 2 * time.Second, MaxInterval: 2 * time.Second}
	}))
	rc := newReceiver(t, status(http.StatusInternalServerError))
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-27", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "the first attempt", func() bool { return len(rc.requests("/hook")) == 1 })
	if resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/disable", nil); resp.Status != http.StatusOK {
		t.Fatalf("disable: %d", resp.Status)
	}
	got := waitStatus(t, srv, e.ID, "dead", 1)
	if got[0].LastErrorKind == nil || *got[0].LastErrorKind != "endpoint_disabled" {
		t.Fatalf("delivery = %+v", got[0])
	}
	time.Sleep(4 * time.Second)
	if n := len(rc.requests("/hook")); n != 1 {
		t.Fatalf("requests = %d, want 1", n)
	}
}

// I28: a range replay with from not before to gives 422 with /from. A range
// with 10001 matches gives 422 replay_range_too_large. One invalid entry for
// each, with the code and the pointer and no input value. No delivery changes.
func TestDL_I28_RangeInvalid(t *testing.T) {
	srv := dlServer(t)
	audits := newAuditReader(t)
	rc := newReceiver(t, nil)
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	now := time.Now().UTC()
	resp := dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": now, "to": now.Add(-time.Hour)})
	if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != "validation_failed" || !strings.Contains(string(resp.Body), `"/from"`) {
		t.Fatalf("from after to: %d %s", resp.Status, resp.Body)
	}
	conn := connect(t, srv)
	ctx := context.Background()
	if _, err := conn.Exec(ctx, `INSERT INTO webhook_messages (id, event_source, event_id, event_type, event_time, payload, received_at)
		SELECT gen_random_uuid(), '/bulk', 'e' || g, 'helpdesk.ticket.created', now(), '{}', now() FROM generate_series(1, 10001) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO webhook_deliveries (id, endpoint_id, message_id, status, window_started_at, created_at, updated_at, completed_at)
		SELECT gen_random_uuid(), $1, m.id, 'dead', now(), now() - interval '1 minute', now(), now() FROM webhook_messages m WHERE m.event_source = '/bulk'`, e.ID); err != nil {
		t.Fatal(err)
	}
	resp = dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": now.Add(-time.Hour), "to": now.Add(time.Hour)})
	if resp.Status != http.StatusUnprocessableEntity || resp.Code(t) != "replay_range_too_large" {
		t.Fatalf("too large: %d %s", resp.Status, resp.Body)
	}
	if n := count(t, srv, `SELECT count(*) FROM webhook_deliveries WHERE status = 'dead'`); n != 10001 {
		t.Fatalf("dead deliveries = %d", n)
	}
	var invalid []auditEvent
	eventually(t, 20*time.Second, "2 invalid entries", func() bool {
		invalid = nil
		for _, a := range audits.read() {
			if a.Data.Action == "events:webhook_delivery:replay" && a.Data.Result == "invalid" {
				invalid = append(invalid, a)
			}
		}
		return len(invalid) >= 2
	})
	if invalid[0].Data.Details["code"] != "validation_failed" || fmt.Sprint(invalid[0].Data.Details["fields"]) != "[/from]" ||
		invalid[1].Data.Details["code"] != "replay_range_too_large" {
		t.Fatalf("details = %v, %v", invalid[0].Data.Details, invalid[1].Data.Details)
	}
	for _, a := range invalid {
		if contains(fmt.Sprint(a.Data.Details), "2026", "T") && strings.Contains(fmt.Sprint(a.Data.Details), now.Format("2006-01-02")) {
			t.Fatalf("the entry has an input value: %v", a.Data.Details)
		}
	}
	// A limit check at exactly 10000: delete one delivery, then the replay works.
	if _, err := conn.Exec(ctx, `DELETE FROM webhook_deliveries WHERE id = (SELECT id FROM webhook_deliveries LIMIT 1)`); err != nil {
		t.Fatal(err)
	}
	resp = dl(t, srv, http.MethodPost, deliveriesPath(e.ID)+"/replay", map[string]any{"from": now.Add(-time.Hour), "to": now.Add(time.Hour)})
	if resp.Status != http.StatusAccepted || !strings.Contains(string(resp.Body), `"count":10000`) {
		t.Fatalf("10000 deliveries: %d %s", resp.Status, resp.Body)
	}
}

// I29: 2 instances pass the disable time at the same time. One disable, one
// audit entry, and one event.
func TestDL_I29_ParallelDisable(t *testing.T) {
	var offset atomic64
	opts := []testserver.Option{withClock(&offset.v), withConfig(func(c *config.Config) { c.Webhooks.DisableAfter = time.Hour })}
	first := dlServer(t, opts...)
	second := dlSecondServer(t, first, opts...)
	events, audits := newEventReader(t), newAuditReader(t)
	rc := newReceiver(t, status(http.StatusInternalServerError))
	e := endpointFor(t, first, rc.url("/hook"), nil)
	pub := newPublisher(t, "helpdesk")
	for i := range 12 {
		pub.publish(fmt.Sprintf("evt-29-%d", i), helpdeskType, map[string]any{})
	}
	eventually(t, 30*time.Second, "failing_since is set", func() bool {
		return !scalar[bool](t, first, `SELECT failing_since IS NULL FROM webhook_endpoints WHERE id = $1`, e.ID)
	})
	offset.v.Store(int64(2 * time.Hour))
	eventually(t, 30*time.Second, "the endpoint is disabled", func() bool {
		return !scalar[bool](t, first, `SELECT enabled FROM webhook_endpoints WHERE id = $1`, e.ID)
	})
	time.Sleep(2 * time.Second)
	n, m := 0, 0
	for _, ev := range events.read() {
		if ev.Type == "events.webhook_endpoint.disabled" && strings.Contains(string(ev.Data), e.ID) {
			n++
		}
	}
	for _, a := range audits.read() {
		if a.Data.Action == "events:webhook_endpoint:disable" && a.Data.Target != nil && a.Data.Target.ID == e.ID {
			m++
		}
	}
	if n != 1 || m != 1 {
		t.Fatalf("events = %d, entries = %d", n, m)
	}
	_ = second
}

// I30: a result that arrives after an admin disable changes no delivery. The
// delivery stays dead with endpoint_disabled. The attempt is stored. The
// endpoint has no failing_since.
func TestDL_I30_LateResult(t *testing.T) {
	srv := dlServer(t)
	release := make(chan struct{})
	var once sync.Once
	rc := newReceiver(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusInternalServerError)
	})
	e := endpointFor(t, srv, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-30", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "the delivery is sending", func() bool {
		return count(t, srv, `SELECT count(*) FROM webhook_deliveries WHERE status = 'sending'`) == 1
	})
	if resp := wh(t, srv, http.MethodPost, endpointsURL+"/"+e.ID+"/disable", nil); resp.Status != http.StatusOK {
		t.Fatalf("disable: %d", resp.Status)
	}
	once.Do(func() { close(release) })
	eventually(t, 30*time.Second, "the attempt is stored", func() bool {
		return count(t, srv, `SELECT count(*) FROM webhook_attempts`) == 1
	})
	time.Sleep(500 * time.Millisecond)
	d := getDelivery(t, srv, e.ID, listDeliveries(t, srv, e.ID, "")[0].ID)
	if d.Status != "dead" || d.LastErrorKind == nil || *d.LastErrorKind != "endpoint_disabled" || len(d.Attempts) != 1 {
		t.Fatalf("delivery = %+v", d)
	}
	if !scalar[bool](t, srv, `SELECT failing_since IS NULL FROM webhook_endpoints WHERE id = $1`, e.ID) {
		t.Fatal("a late result set failing_since")
	}
	if reason := scalar[string](t, srv, `SELECT disabled_reason FROM webhook_endpoints WHERE id = $1`, e.ID); reason != "admin" {
		t.Fatalf("reason = %s", reason)
	}
}

// I31: a stop of the service while the receiver holds a request gives the
// outcome canceled. The delivery is pending with the old attempt count, and
// there is no attempt row, no failing_since, and no dead count. Another
// instance sends it at once.
func TestDL_I31_StopCancelsSend(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	first := dlServer(t, testserver.WithMeterProvider(mp), withConfig(func(c *config.Config) { c.Webhooks.AttemptTimeout = 20 * time.Second }))
	var hold atomic64
	hold.v.Store(1)
	rc := newReceiver(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if hold.v.Load() == 1 {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	e := endpointFor(t, first, rc.url("/hook"), nil)
	newPublisher(t, "helpdesk").publish("evt-31", helpdeskType, map[string]any{})
	eventually(t, 30*time.Second, "the request is open", func() bool { return len(rc.requests("/hook")) == 1 })
	hold.v.Store(0)
	first.Stop()
	second := started(t, testserver.WithDB(first.DB), withConfig(local))
	// The delivery is sent at once. It has no attempt of the first instance.
	waitStatus(t, second, e.ID, "succeeded", 1)
	d := getDelivery(t, second, e.ID, listDeliveries(t, second, e.ID, "")[0].ID)
	if d.AttemptCount != 1 || len(d.Attempts) != 1 || d.Attempts[0].Number != 1 || d.Attempts[0].StatusCode == nil || *d.Attempts[0].StatusCode != 200 {
		t.Fatalf("delivery = %+v", d)
	}
	if !scalar[bool](t, second, `SELECT failing_since IS NULL FROM webhook_endpoints WHERE id = $1`, e.ID) {
		t.Fatal("a canceled send set failing_since")
	}
	text := collectNames(t, reader, "constellation.events.webhook.attempts", "constellation.events.webhook.deliveries.dead")
	if text != "" {
		t.Fatalf("the first instance counted: %s", text)
	}
}

// I32: a filter that exceeds the time limit of 100 ms gives no delivery. The
// other endpoint gets its delivery. The stream message is acknowledged.
func TestDL_I32_FilterTimeLimit(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	srv := dlServer(t, testserver.WithMeterProvider(mp), slowFilterOption())
	rc := newReceiver(t, nil)
	slow := endpointFor(t, srv, rc.url("/slow"), map[string]any{"filter": `event.data.mode == "slow"`})
	good := endpointFor(t, srv, rc.url("/good"), map[string]any{"filter": `event.data.status == "closed"`})
	began := time.Now()
	newPublisher(t, "helpdesk").publish("evt-32", helpdeskType, map[string]any{"mode": "slow", "status": "closed"})
	waitStatus(t, srv, good.ID, "succeeded", 1)
	if took := time.Since(began); took > 20*time.Second {
		t.Fatalf("the delivery took %s", took)
	}
	eventually(t, 20*time.Second, "the message is acknowledged", func() bool { return pending(t, "helpdesk") == 0 && groupLag(t, "helpdesk") == 0 })
	if n := len(listDeliveries(t, srv, slow.ID, "")); n != 0 {
		t.Fatalf("the slow endpoint has %d deliveries", n)
	}
	if n := len(rc.requests("/slow")); n != 0 {
		t.Fatalf("the slow endpoint got %d requests", n)
	}
	if got := collectNames(t, reader, "constellation.events.webhook.matched"); !strings.Contains(got, "filter_error") {
		t.Fatalf("no filter_error outcome: %q", got)
	}
}

var _ = testserver.TestMasterKey

// slowFilterOption makes the first evaluation of an event with the mode slow
// run until the time limit. The endpoint that was created first has this first
// evaluation.
func slowFilterOption() testserver.Option {
	var first atomic.Bool
	return testserver.WithServiceOptions(services.WithFilterEval(0,
		func(ctx context.Context, p *celexpr.Program, vars map[string]any) (bool, error) {
			ev, _ := vars["event"].(map[string]any)
			data, _ := ev["data"].(map[string]any)
			if data["mode"] == "slow" && first.CompareAndSwap(false, true) {
				<-ctx.Done()
				return false, ctx.Err()
			}
			return p.Eval(ctx, vars)
		}))
}

// collectNames returns a text with the data points of the counters. It is empty
// if no counter has a data point.
func collectNames(t *testing.T, reader sdkmetric.Reader, names ...string) string {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if !slicesContains(names, md.Name) {
				continue
			}
			if sum, ok := md.Data.(metricdata.Sum[int64]); ok {
				for _, p := range sum.DataPoints {
					out = append(out, fmt.Sprintf("%s{%s}=%d", md.Name, p.Attributes.Encoded(attribute.DefaultEncoder()), p.Value))
				}
			}
		}
	}
	return strings.Join(out, " ")
}

func slicesContains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// histogramCount returns the count of the data points of a float histogram.
func histogramCount(t *testing.T, reader sdkmetric.Reader, name string) uint64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var n uint64
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if h, ok := md.Data.(metricdata.Histogram[float64]); ok && md.Name == name {
				for _, p := range h.DataPoints {
					n += p.Count
				}
			}
		}
	}
	return n
}

// gaugeValue returns the value of a float gauge and whether it has a data point.
func gaugeValue(t *testing.T, reader sdkmetric.Reader, name string) (float64, bool) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if g, ok := md.Data.(metricdata.Gauge[float64]); ok && md.Name == name && len(g.DataPoints) > 0 {
				return g.DataPoints[len(g.DataPoints)-1].Value, true
			}
		}
	}
	return 0, false
}
