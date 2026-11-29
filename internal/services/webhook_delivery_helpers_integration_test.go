//go:build integration

package services_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/streams"
	streamsvk "github.com/techorionai/constellation-platform-go/streams/valkey"
	"github.com/techorionai/constellation-platform-go/webhook"

	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/internal/services"
	"github.com/techorionai/constellation-events/resources/test/testserver"
)

const (
	readDScope   = "events:webhook_delivery:read"
	replayDScope = "events:webhook_delivery:replay"
	helpdeskType = "helpdesk.ticket.created"
	closedType   = "helpdesk.ticket.closed"
)

// recorded is one request that a receiver got.
type recorded struct {
	Header http.Header
	Body   []byte
	Path   string
	At     time.Time
}

// receiver is a live HTTP server that records the requests of the delivery
// worker.
type receiver struct {
	srv *httptest.Server

	mu       sync.Mutex
	reqs     []recorded
	handler  func(n int, w http.ResponseWriter, r *http.Request)
	open     map[string]int
	maxOpen  map[string]int
	totalHit atomic.Int64
}

// newReceiver starts a receiver. The handler gets the number of the request
// for its path, from 1. A nil handler answers 200.
func newReceiver(t *testing.T, h func(n int, w http.ResponseWriter, r *http.Request)) *receiver {
	t.Helper()
	rc := &receiver{handler: h, open: map[string]int{}, maxOpen: map[string]int{}}
	perPath := map[string]int{}
	rc.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rc.mu.Lock()
		perPath[r.URL.Path]++
		n := perPath[r.URL.Path]
		rc.open[r.URL.Path]++
		rc.maxOpen[r.URL.Path] = max(rc.maxOpen[r.URL.Path], rc.open[r.URL.Path])
		rc.reqs = append(rc.reqs, recorded{Header: r.Header.Clone(), Body: body, Path: r.URL.Path, At: time.Now()})
		handler := rc.handler
		rc.mu.Unlock()
		rc.totalHit.Add(1)
		defer func() {
			rc.mu.Lock()
			rc.open[r.URL.Path]--
			rc.mu.Unlock()
		}()
		if handler == nil {
			w.WriteHeader(http.StatusOK)
			return
		}
		handler(n, w, r)
	}))
	t.Cleanup(rc.srv.Close)
	return rc
}

// url returns the URL of the receiver for a path.
func (r *receiver) url(path string) string { return r.srv.URL + path }

// requests returns the requests for a path, or all requests for "".
func (r *receiver) requests(path string) []recorded {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []recorded
	for _, q := range r.reqs {
		if path == "" || q.Path == path {
			out = append(out, q)
		}
	}
	return out
}

func (r *receiver) maxConcurrent(path string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.maxOpen[path]
}

// status makes a handler that answers with a fixed status.
func status(code int) func(int, http.ResponseWriter, *http.Request) {
	return func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
}

// eventually waits until f is true. It fails the test after the limit.
func eventually(t *testing.T, limit time.Duration, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("after %s: %s", limit, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// local lets the service send to the local receivers over http.
func local(c *config.Config) {
	c.Webhooks.AllowInsecureHTTP = true
	c.Webhooks.AllowedTargetCIDRs = "127.0.0.0/8"
}

// dlServer starts a service for the delivery tests: local targets are allowed,
// and the types helpdesk.ticket.created and helpdesk.ticket.closed exist.
func dlServer(t *testing.T, opts ...testserver.Option) *testserver.Server {
	t.Helper()
	all := append([]testserver.Option{testserver.WithConfigure(local)}, opts...)
	return whServer(t, all...)
}

// dlSecondServer starts a second instance on the database of the first.
func dlSecondServer(t *testing.T, first *testserver.Server, opts ...testserver.Option) *testserver.Server {
	t.Helper()
	all := append([]testserver.Option{testserver.WithDB(first.DB), testserver.WithConfigure(local)}, opts...)
	srv := started(t, all...)
	return srv
}

// withConfig changes the config.
func withConfig(f func(*config.Config)) testserver.Option { return testserver.WithConfigure(f) }

// withClock makes a test clock that adds an offset to the real time.
func withClock(offset *atomic.Int64) testserver.Option {
	return testserver.WithServiceOptions(services.WithClock(func() time.Time {
		return time.Now().Add(time.Duration(offset.Load()))
	}))
}

// endpointFor creates an endpoint for the type with the URL.
func endpointFor(t *testing.T, srv *testserver.Server, url string, extra map[string]any) endpointBody {
	t.Helper()
	body := map[string]any{"url": url}
	for k, v := range extra {
		body[k] = v
	}
	return createEndpoint(t, srv, body)
}

// publisher writes the events of an app to its stream.
type publisher struct {
	t   *testing.T
	pub *streamsvk.Publisher
	app string
}

func newPublisher(t *testing.T, app string) *publisher {
	t.Helper()
	return &publisher{t: t, pub: streamsvk.NewPublisher(env.ValkeyAdmin(t), app), app: app}
}

// publish writes one event with the time now.
func (p *publisher) publish(id, typ string, data any) {
	p.t.Helper()
	p.publishAt(id, typ, time.Now().UTC(), data)
}

func (p *publisher) publishAt(id, typ string, at time.Time, data any) {
	p.t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		p.t.Fatal(err)
	}
	ev := fmt.Sprintf(`{"specversion":"1.0","id":%q,"source":"/%s","type":%q,"time":%q,"datacontenttype":"application/json","actor":"u1","actortype":"user","data":%s}`,
		id, p.app, typ, at.Format(time.RFC3339Nano), raw)
	if err := p.pub.Publish(context.Background(), [][]byte{[]byte(ev)}); err != nil {
		p.t.Fatalf("publish: %v", err)
	}
}

// pending returns the number of pending messages of the group events.webhooks
// on the stream of the app.
func pending(t *testing.T, app string) int64 {
	t.Helper()
	c := env.ValkeyAdmin(t)
	res, err := c.Do(context.Background(), c.B().Arbitrary("XPENDING").Keys(streams.StreamKey(app)).Args("events.webhooks").Build()).ToArray()
	if err != nil {
		t.Fatalf("XPENDING: %v", err)
	}
	n, err := res[0].AsInt64()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// deliveryBody is a delivery of the API.
type deliveryBody struct {
	ID             string     `json:"id"`
	EndpointID     string     `json:"endpointId"`
	MessageID      string     `json:"messageId"`
	EventID        string     `json:"eventId"`
	EventType      string     `json:"eventType"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attemptCount"`
	LastErrorKind  *string    `json:"lastErrorKind"`
	LastStatusCode *int       `json:"lastStatusCode"`
	NextAttemptAt  *time.Time `json:"nextAttemptAt"`
	CompletedAt    *time.Time `json:"completedAt"`
	CreatedAt      time.Time  `json:"createdAt"`
}

type attemptBody struct {
	Number     int     `json:"number"`
	StatusCode *int    `json:"statusCode"`
	ErrorKind  *string `json:"errorKind"`
	Trigger    string  `json:"trigger"`
	DurationMs int     `json:"durationMs"`
}

type deliveryDetail struct {
	deliveryBody
	Attempts []attemptBody  `json:"attempts"`
	Event    map[string]any `json:"event"`
}

type deliveryPage struct {
	Items         []deliveryBody `json:"items"`
	NextPageToken string         `json:"nextPageToken"`
}

// dl sends a request with a token of the webhook admin client. Without scopes,
// the token has the read and the replay scope of the deliveries.
func dl(t *testing.T, srv *testserver.Server, method, path string, body any, scopes ...string) testserver.Response {
	t.Helper()
	if len(scopes) == 0 {
		scopes = []string{readDScope, replayDScope}
	}
	return wh(t, srv, method, path, body, scopes...)
}

func deliveriesPath(endpointID string) string { return endpointsURL + "/" + endpointID + "/deliveries" }

// listDeliveries lists the deliveries of an endpoint.
func listDeliveries(t *testing.T, srv *testserver.Server, endpointID, query string) []deliveryBody {
	t.Helper()
	resp := dl(t, srv, http.MethodGet, deliveriesPath(endpointID)+query, nil)
	if resp.Status != http.StatusOK {
		t.Fatalf("list deliveries: status = %d, body = %s", resp.Status, resp.Body)
	}
	var p deliveryPage
	resp.JSON(t, &p)
	return p.Items
}

// waitStatus waits until the endpoint has n deliveries with the status.
func waitStatus(t *testing.T, srv *testserver.Server, endpointID, status string, n int) []deliveryBody {
	t.Helper()
	var got []deliveryBody
	eventually(t, 30*time.Second, fmt.Sprintf("%d deliveries with the status %s", n, status), func() bool {
		got = listDeliveries(t, srv, endpointID, "?status="+status)
		return len(got) >= n
	})
	return got
}

func getDelivery(t *testing.T, srv *testserver.Server, endpointID, id string) deliveryDetail {
	t.Helper()
	resp := dl(t, srv, http.MethodGet, deliveriesPath(endpointID)+"/"+id, nil)
	if resp.Status != http.StatusOK {
		t.Fatalf("get delivery: status = %d, body = %s", resp.Status, resp.Body)
	}
	var d deliveryDetail
	resp.JSON(t, &d)
	return d
}

// verify checks the signature of a recorded request with the secret of an
// endpoint.
func verify(t *testing.T, r recorded, secret string) {
	t.Helper()
	s, err := webhook.ParseSecret(secret)
	if err != nil {
		t.Fatal(err)
	}
	if err := webhook.Verify(r.Header, r.Body, time.Now(), time.Minute, s); err != nil {
		t.Fatalf("the signature is not valid: %v", err)
	}
}

// scalar reads one value of the database.
func scalar[T any](t *testing.T, srv *testserver.Server, query string, args ...any) T {
	t.Helper()
	var v T
	if err := connect(t, srv).QueryRow(context.Background(), query, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return v
}

func contains(s string, parts ...string) bool {
	for _, p := range parts {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}
