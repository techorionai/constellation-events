package webhookhttp_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/egress"
	"github.com/techorionai/constellation-platform-go/webhook"

	"github.com/techorionai/constellation-events/internal/adapters/webhookhttp"
	"github.com/techorionai/constellation-events/internal/ports/webhooksender"
)

var sendTime = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

type seen struct {
	mu   sync.Mutex
	reqs []*http.Request
	body []byte
}

func (s *seen) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reqs)
}

func receiver(t *testing.T, status int, headers map[string]string) (*httptest.Server, *seen) {
	t.Helper()
	s := &seen{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 1<<10)
		n, _ := r.Body.Read(buf)
		s.mu.Lock()
		s.reqs = append(s.reqs, r.Clone(context.Background()))
		s.body = append([]byte(nil), buf[:n]...)
		s.mu.Unlock()
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, s
}

func localSender(t *testing.T) *webhookhttp.Sender {
	t.Helper()
	s := webhookhttp.New(webhookhttp.Config{
		Policy:    egress.Policy{Allowed: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}},
		AllowHTTP: true, Timeout: 2 * time.Second, Version: "1.2.3", Now: func() time.Time { return sendTime },
	})
	t.Cleanup(s.Close)
	return s
}

func request(url string, secrets ...string) webhooksender.Request {
	return webhooksender.Request{
		URL: url, MessageID: "msg_30000000-0000-4000-8000-000000000001", Body: []byte(`{"id":"e1"}`),
		Secrets: secrets, Time: sendTime,
	}
}

// U11: the header has one item for one secret and 2 items for 2 secrets. A
// receiver with only the old secret accepts the request.
func TestSender_U11_Signature(t *testing.T) {
	srv, got := receiver(t, 200, nil)
	cur, prev := webhook.GenerateSecret(), webhook.GenerateSecret()
	s := localSender(t)
	for _, tc := range []struct {
		secrets []string
		items   int
	}{{[]string{cur, prev}, 2}, {[]string{cur}, 1}} {
		resp := s.Send(context.Background(), request(srv.URL, tc.secrets...))
		if resp.Result.Outcome != webhook.Success || resp.StatusCode != 200 {
			t.Fatalf("response = %+v", resp)
		}
		got.mu.Lock()
		r := got.reqs[len(got.reqs)-1]
		body := got.body
		got.mu.Unlock()
		sig := r.Header.Get(webhook.HeaderSignature)
		if n := len(strings.Fields(sig)); n != tc.items {
			t.Fatalf("signature items = %d, want %d", n, tc.items)
		}
		curS, _ := webhook.ParseSecret(cur)
		prevS, _ := webhook.ParseSecret(prev)
		if err := webhook.Verify(r.Header, body, sendTime, 0, curS); err != nil {
			t.Fatalf("verify with the current secret: %v", err)
		}
		if tc.items == 2 {
			if err := webhook.Verify(r.Header, body, sendTime, 0, prevS); err != nil {
				t.Fatalf("verify with the previous secret: %v", err)
			}
		} else if err := webhook.Verify(r.Header, body, sendTime, 0, prevS); err == nil {
			t.Fatal("the previous secret verifies after the grace time")
		}
	}
}

// U12: the request headers.
func TestSender_U12_Headers(t *testing.T) {
	srv, got := receiver(t, 204, nil)
	resp := localSender(t).Send(context.Background(), request(srv.URL, webhook.GenerateSecret()))
	if resp.Result.Outcome != webhook.Success {
		t.Fatalf("response = %+v", resp)
	}
	r := got.reqs[0]
	if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/cloudevents+json" ||
		!strings.HasPrefix(r.Header.Get("webhook-id"), "msg_") || r.Header.Get("webhook-timestamp") != "1795953600" ||
		r.Header.Get("User-Agent") != "constellation-events/1.2.3" {
		t.Fatalf("headers = %v", r.Header)
	}
}

// A redirect is a failure of the kind redirect. The target gets no request.
func TestSender_NoRedirect(t *testing.T) {
	target, targetSeen := receiver(t, 200, nil)
	srv, _ := receiver(t, http.StatusFound, map[string]string{"Location": target.URL})
	resp := localSender(t).Send(context.Background(), request(srv.URL, webhook.GenerateSecret()))
	if resp.Result.Outcome != webhook.Retry || resp.Result.ErrorKind != webhook.KindRedirect || resp.StatusCode != http.StatusFound {
		t.Fatalf("response = %+v", resp)
	}
	if targetSeen.count() != 0 {
		t.Fatal("the redirect target got a request")
	}
}

// A policy that does not allow loopback refuses the connection.
func TestSender_AddressRefused(t *testing.T) {
	srv, got := receiver(t, 200, nil)
	s := webhookhttp.New(webhookhttp.Config{AllowHTTP: true, Timeout: 2 * time.Second})
	t.Cleanup(s.Close)
	resp := s.Send(context.Background(), request(srv.URL, webhook.GenerateSecret()))
	if resp.Result.Outcome != webhook.Retry || resp.Result.ErrorKind != webhook.KindAddressRefused {
		t.Fatalf("response = %+v", resp)
	}
	if got.count() != 0 {
		t.Fatal("the receiver got a request")
	}
	// The host name localhost resolves to loopback. The dialer refuses it at
	// connect time.
	resp = s.Send(context.Background(), request(strings.Replace(srv.URL, "127.0.0.1", "localhost", 1), webhook.GenerateSecret()))
	if resp.Result.ErrorKind != webhook.KindAddressRefused || got.count() != 0 {
		t.Fatalf("localhost: response = %+v", resp)
	}
}

// The 3 address groups: no setting allows the addresses of group 1, also not a
// permissive policy.
func TestSender_Group1AlwaysRefused(t *testing.T) {
	all := []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0"), netip.MustParsePrefix("::/0")}
	s := webhookhttp.New(webhookhttp.Config{
		Policy: egress.Policy{AllowPrivate: true, Allowed: all}, AllowHTTP: true, Timeout: time.Second,
	})
	t.Cleanup(s.Close)
	for _, host := range []string{
		"169.254.169.254", "192.0.0.192", "168.63.129.16", "169.254.170.2", "169.254.170.23", "100.100.100.200",
		"[fd00:ec2::254]", "0.0.0.0", "0.1.2.3", "[::]", "[::ffff:0.0.0.0]", "[::0.0.0.5]", "[fd00:ec2::23]", "[100::1]", "192.88.99.1", "[2001:10::1]", "224.0.0.1",
	} {
		resp := s.Send(context.Background(), request("http://"+host+"/hook", webhook.GenerateSecret()))
		if resp.Result.Outcome != webhook.Retry || resp.Result.ErrorKind != webhook.KindAddressRefused {
			t.Fatalf("%s: response = %+v", host, resp)
		}
	}
}

// R5: with a loopback allow list, a host that is an unspecified address must
// not reach a local listener. On some systems Go changes such a dial into a
// loopback dial. platform-go v0.15.0 refuses the address before the dial.
// The DNS case (a name that resolves to 0.0.0.0 or ::) has a resolver stub test
// in platform-go. The numeric hosts are refused with no lookup.
func TestSender_R5_UnspecifiedWithLoopbackAllowed(t *testing.T) {
	srv, got := receiver(t, 200, nil)
	port := srv.URL[strings.LastIndex(srv.URL, ":")+1:]
	s := webhookhttp.New(webhookhttp.Config{
		Policy: egress.Policy{Allowed: []netip.Prefix{
			netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128"),
		}},
		AllowHTTP: true, Timeout: 2 * time.Second,
	})
	t.Cleanup(s.Close)
	for _, host := range []string{"0.0.0.0", "[::]", "[::ffff:0.0.0.0]", "0.1.2.3", "127.1", "2130706433", "0x7f.1"} {
		resp := s.Send(context.Background(), request("http://"+host+":"+port+"/hook", webhook.GenerateSecret()))
		if resp.Result.Outcome != webhook.Retry || resp.Result.ErrorKind != webhook.KindAddressRefused {
			t.Fatalf("%s: response = %+v", host, resp)
		}
	}
	if got.count() != 0 {
		t.Fatal("the receiver got a request")
	}
}

// The end of the context gives the outcome Canceled.
func TestSender_Canceled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	resp := localSender(t).Send(ctx, request(srv.URL, webhook.GenerateSecret()))
	if resp.Result.Outcome != webhook.Canceled {
		t.Fatalf("response = %+v", resp)
	}
}

// A URL with a scheme that the service does not allow is not sent.
func TestSender_BadURL(t *testing.T) {
	s := webhookhttp.New(webhookhttp.Config{Timeout: time.Second})
	t.Cleanup(s.Close)
	for _, u := range []string{"http://example.com/h", "ftp://example.com/h", "https://user:pw@example.com/h", "/relative", "https:///x"} {
		resp := s.Send(context.Background(), request(u, webhook.GenerateSecret()))
		if resp.Result.Outcome != webhook.Retry || resp.StatusCode != 0 {
			t.Fatalf("%s: response = %+v", u, resp)
		}
	}
	if resp := s.Send(context.Background(), request("https://example.com/h")); resp.Result.Outcome != webhook.Retry {
		t.Fatalf("no secret: response = %+v", resp)
	}
}
