// Package webhookhttp sends the signed requests of the webhook deliveries. It
// uses the egress client of platform-go. The client checks the address of each
// connection after DNS resolution, follows no redirect, and uses no proxy.
package webhookhttp

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/techorionai/constellation-platform-go/egress"
	"github.com/techorionai/constellation-platform-go/webhook"
	"go.opentelemetry.io/otel/metric"

	"github.com/techorionai/constellation-events/internal/ports/webhooksender"
)

// ContentType is the media type of the body of a request.
const ContentType = "application/cloudevents+json"

// Config is the config of the sender.
type Config struct {
	Policy egress.Policy
	// AllowHTTP lets the sender use an http URL.
	AllowHTTP bool
	// Timeout is the time limit of one attempt, and of the response headers.
	Timeout time.Duration
	// Version is in the header User-Agent.
	Version string
	// MeterProvider is for the metric constellation.egress.refused.
	MeterProvider metric.MeterProvider
	// Now gives the time for the classification. It is time.Now if nil.
	Now func() time.Time
}

// Sender sends the requests. It implements webhooksender.Sender.
type Sender struct {
	client    *egress.Client
	allowHTTP bool
	userAgent string
	now       func() time.Time
}

var _ webhooksender.Sender = (*Sender)(nil)

// New makes the sender.
func New(c Config) *Sender {
	now := c.Now
	if now == nil {
		now = time.Now
	}
	version := c.Version
	if version == "" {
		version = "dev"
	}
	return &Sender{
		client: egress.NewClient(c.Policy, egress.Options{
			Timeout: c.Timeout, ResponseHeaderTimeout: c.Timeout, MeterProvider: c.MeterProvider,
		}),
		allowHTTP: c.AllowHTTP,
		userAgent: "constellation-events/" + version,
		now:       now,
	}
}

// Close closes the idle connections.
func (s *Sender) Close() { s.client.CloseIdleConnections() }

var errBadURL = errors.New("the URL is not valid")

// Send signs and sends the request. The result has the status and the
// classification. It never has the URL, a header value, or a body.
func (s *Sender) Send(ctx context.Context, r webhooksender.Request) webhooksender.Response {
	req, err := s.build(ctx, r)
	if err != nil {
		return webhooksender.Response{Result: webhook.Classify(0, nil, err, s.now())}
	}
	if unspecifiedHost(req.URL.Hostname()) {
		// On some platforms Go changes a dial to an unspecified address into a
		// dial to loopback before the egress check. Refuse the literal host here.
		return webhooksender.Response{Result: webhook.Classify(0, nil, egress.ErrAddressRefused, s.now())}
	}
	resp, err := s.client.Do(req) //nolint:bodyclose // egress.Drain closes the body.
	if err != nil {
		egress.Drain(resp)
		return webhooksender.Response{Result: webhook.Classify(0, nil, err, s.now())}
	}
	status, header := resp.StatusCode, resp.Header
	egress.Drain(resp)
	return webhooksender.Response{StatusCode: status, Result: webhook.Classify(status, header, nil, s.now())}
}

var (
	prefixThisNetwork = netip.MustParsePrefix("0.0.0.0/8")
	prefixCompat      = netip.MustParsePrefix("::/96")
	addrLoopback6     = netip.MustParseAddr("::1")
)

// unspecifiedHost reports whether host is a literal unspecified address:
// 0.0.0.0/8, ::, ::/96 (but not ::1), and the IPv4-mapped forms of them.
func unspecifiedHost(host string) bool {
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	a, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	a = a.Unmap()
	if a.IsUnspecified() {
		return true
	}
	if a.Is4() {
		return prefixThisNetwork.Contains(a)
	}
	return prefixCompat.Contains(a) && a != addrLoopback6
}

// build makes the request with the signature headers.
func (s *Sender) build(ctx context.Context, r webhooksender.Request) (*http.Request, error) {
	u, err := url.Parse(r.URL)
	if err != nil || !u.IsAbs() || u.Host == "" || u.User != nil {
		return nil, errBadURL
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
	case "http":
		if !s.allowHTTP {
			return nil, errBadURL
		}
	default:
		return nil, errBadURL
	}
	secrets := make([]webhook.Secret, 0, len(r.Secrets))
	for _, raw := range r.Secrets {
		sec, err := webhook.ParseSecret(raw)
		if err != nil {
			return nil, errors.New("a signing secret is not valid")
		}
		secrets = append(secrets, sec)
	}
	sig, err := webhook.Sign(r.MessageID, r.Time, r.Body, secrets...)
	if err != nil {
		return nil, errors.New("the request cannot be signed")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.URL, bytes.NewReader(r.Body))
	if err != nil {
		return nil, errBadURL
	}
	req.Header.Set("Content-Type", ContentType)
	req.Header.Set("User-Agent", s.userAgent)
	req.Header.Set(webhook.HeaderID, r.MessageID)
	req.Header.Set(webhook.HeaderTimestamp, strconv.FormatInt(r.Time.Unix(), 10))
	req.Header.Set(webhook.HeaderSignature, sig)
	return req, nil
}
