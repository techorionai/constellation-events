package testserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	clientpg "github.com/techorionai/constellation-platform-go/clients/postgres"
	clientvk "github.com/techorionai/constellation-platform-go/clients/valkey"
	platformconfig "github.com/techorionai/constellation-platform-go/config"
	"github.com/techorionai/constellation-platform-go/retention"
	"github.com/techorionai/constellation-platform-go/secrets"
	"go.opentelemetry.io/otel/metric"

	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/internal/services"
)

type settings struct {
	db           *DB
	logger       *slog.Logger
	maxBodyBytes int64
	client       string
	configure    []func(*config.Config)
	meter        metric.MeterProvider
	lagInterval  time.Duration
	valkeyACL    bool
	services     []services.Option
}

// TestMasterKey is the master key of the secrets store of the test servers. It
// is the base64 text of 32 bytes. It is no secret.
const TestMasterKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="

// Option changes a test server.
type Option func(*settings)

// WithDB uses an existing database, for example for a second instance.
func WithDB(db DB) Option { return func(s *settings) { s.db = &db } }

// WithLogger sets the logger of the service, for example a LogCapture.
func WithLogger(l *slog.Logger) Option { return func(s *settings) { s.logger = l } }

// WithMaxBodyBytes sets the body limit of the registration.
func WithMaxBodyBytes(n int64) Option { return func(s *settings) { s.maxBodyBytes = n } }

// WithMeterProvider sets the meter provider of the lag instruments.
func WithMeterProvider(mp metric.MeterProvider) Option { return func(s *settings) { s.meter = mp } }

// WithLagInterval sets the interval of the lag worker. The default is 500 ms.
func WithLagInterval(d time.Duration) Option { return func(s *settings) { s.lagInterval = d } }

// WithValkeyACL makes the service connect with an ACL user that has the key
// pattern ~events:*, the producer and consumer stream selectors, and the audit producer selector
// of platform-go, as in production. Server.ValkeyUser is the name of the user.
func WithValkeyACL() Option { return func(s *settings) { s.valkeyACL = true } }

// WithServiceOptions passes options to services.Start, for example a clock, a
// tracer provider, or a filter evaluation hook.
func WithServiceOptions(opts ...services.Option) Option {
	return func(s *settings) { s.services = append(s.services, opts...) }
}

// WithConfigure changes the config before the service starts.
func WithConfigure(f func(*config.Config)) Option {
	return func(s *settings) { s.configure = append(s.configure, f) }
}

// Server is a running events service.
type Server struct {
	App        *services.App
	Config     config.Config
	DB         DB
	ValkeyUser string
	PublicURL  string
	AdminURL   string

	stopOnce sync.Once
}

// Start starts the events service in the test process. It uses the client
// events of the identity fixture and a new database. The cleanup of the test
// stops it.
func (e *Env) Start(t testing.TB, opts ...Option) *Server {
	t.Helper()
	srv, err := e.StartE(t, opts...)
	if err != nil {
		t.Fatalf("testserver: start the events service: %v", err)
	}
	t.Cleanup(srv.Stop)
	return srv
}

// StartE is Start with an error result. It is safe to call it from a goroutine
// of a test. The caller stops the server.
func (e *Env) StartE(t testing.TB, opts ...Option) (*Server, error) {
	s := settings{maxBodyBytes: config.DefaultMaxBodyBytes, client: "events", lagInterval: 500 * time.Millisecond}
	for _, o := range opts {
		o(&s)
	}
	var db DB
	if s.db != nil {
		db = *s.db
	} else {
		db = e.NewDB(t)
	}
	cfg := config.Config{
		LogLevel: slog.LevelInfo,
		HTTP:     config.HTTP{Addr: "127.0.0.1:0"},
		Database: clientpg.Config{URL: db.URL, Database: db.Name, MaxConns: 10, ConnectTimeout: 5 * time.Second},
		Valkey:   clientvk.Config{Address: e.ValkeyAddress(t), Password: vkPassword, KeyPrefix: "events", DialTimeout: 5 * time.Second},
		Auth: config.Auth{
			Issuer: e.IssuerURL, RefreshInterval: time.Minute, MinRefetchInterval: time.Second,
			Leeway: 30 * time.Second, HTTPTimeout: 5 * time.Second, AllowInsecureHTTP: true,
		},
		Client:       e.ClientConfig(s.client),
		MaxBodyBytes: s.maxBodyBytes,
	}
	cfg.Audit.RefusedLimitPerMinute = config.DefaultRefusedLimitPerMinute
	cfg.Retention.AuditOutbox = retention.Config{Interval: time.Hour, BatchSize: retention.DefaultBatchSize}
	cfg.Retention.AuditStream = cfg.Retention.AuditOutbox
	cfg.Retention.Outbox = cfg.Retention.AuditOutbox
	cfg.Retention.EventStream = cfg.Retention.AuditOutbox
	cfg.Secrets = secrets.Config{MasterKey: platformconfig.Secret(TestMasterKey), MasterKeyID: "test-key-1"}
	cfg.Retention.WebhookMessages = cfg.Retention.AuditOutbox
	cfg.Webhooks = config.Webhooks{
		MaxEndpoints: config.DefaultMaxEndpoints, SecretGrace: config.DefaultSecretGrace,
		// The intervals are short, so that a test does not wait.
		DiscoveryInterval: 200 * time.Millisecond, PollInterval: 50 * time.Millisecond,
		Workers: config.DefaultWorkers, EndpointConcurrency: config.DefaultEndpointConcurrency,
		AttemptTimeout: 5 * time.Second,
		Retry:          config.Retry{InitialInterval: 100 * time.Millisecond, MaxInterval: time.Second},
		MaxAge:         config.DefaultMaxAge, DisableAfter: config.DefaultDisableAfter,
	}
	cfg.Lag.Interval = s.lagInterval
	valkeyUser := ""
	if s.valkeyACL {
		var pw string
		valkeyUser, pw = e.NewValkeyACLUser(t)
		cfg.Valkey.Username, cfg.Valkey.Password = valkeyUser, platformconfig.Secret(pw)
	}
	cfg.Admin.Addr = "127.0.0.1:0"
	cfg.Admin.CheckTimeout = 2 * time.Second
	cfg.Admin.DrainDelay = time.Millisecond
	cfg.Identity.URL = e.IssuerURL
	cfg.Identity.Timeout = 10 * time.Second
	cfg.Identity.AllowInsecureHTTP = true
	for _, f := range s.configure {
		f(&cfg)
	}
	logger := s.logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	opts2 := []services.Option{services.WithLogger(logger), services.WithFanOutClaimIdle(time.Second)}
	if s.meter != nil {
		opts2 = append(opts2, services.WithMeterProvider(s.meter))
	}
	opts2 = append(opts2, s.services...)
	app, err := services.Start(context.Background(), cfg, opts2...)
	if err != nil {
		return nil, err
	}
	srv := &Server{
		App: app, Config: cfg, DB: db, ValkeyUser: valkeyUser,
		PublicURL: "http://" + app.PublicAddr(), AdminURL: "http://" + app.AdminAddr(),
	}
	return srv, nil
}

// Stop stops the service. It is safe to call it more than one time.
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.App.Shutdown(ctx)
	})
}

// Ready returns the status of /readyz.
func (s *Server) Ready() int {
	resp, err := http.Get(s.AdminURL + "/readyz") //nolint:gosec,noctx // The URL is the local admin port of a test.
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// WaitReady waits until /readyz is 200.
func (s *Server) WaitReady(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if s.Ready() == http.StatusOK {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("testserver: /readyz is %d after 90 seconds", s.Ready())
}

// Response is the answer of a request.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// JSON decodes the body into v.
func (r Response) JSON(t testing.TB, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, v); err != nil {
		t.Fatalf("testserver: body %q is not JSON: %v", r.Body, err)
	}
}

// Code returns the code of a Problem body.
func (r Response) Code(t testing.TB) string {
	t.Helper()
	var p struct {
		Code string `json:"code"`
	}
	r.JSON(t, &p)
	return p.Code
}

// Do sends a request with a bearer token. A token "" sends no header.
func (s *Server) Do(t testing.TB, method, path, token string, body []byte) Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, s.PublicURL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("testserver: %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return Response{Status: resp.StatusCode, Header: resp.Header, Body: data}
}

// LogCapture is a slog handler that keeps the records as text.
type LogCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// NewLogCapture makes a logger that writes JSON records to the capture.
func NewLogCapture() (*slog.Logger, *LogCapture) {
	c := &LogCapture{}
	return slog.New(slog.NewJSONHandler(&lockedWriter{c}, &slog.HandlerOptions{Level: slog.LevelDebug})), c
}

type lockedWriter struct{ c *LogCapture }

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.c.mu.Lock()
	defer w.c.mu.Unlock()
	return w.c.buf.Write(p)
}

// Text returns all records.
func (c *LogCapture) Text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}
