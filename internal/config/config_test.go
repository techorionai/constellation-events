package config_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/techorionai/constellation-events/internal/config"
)

func setRequired(t *testing.T) {
	t.Helper()
	t.Setenv("EVENTS_DATABASE__URL", "postgres://u:p@localhost:5432/events?sslmode=disable")
	t.Setenv("EVENTS_DATABASE__NAME", "events")
	t.Setenv("EVENTS_VALKEY__ADDRESS", "localhost:6379")
	t.Setenv("EVENTS_VALKEY__KEY_PREFIX", "events")
	t.Setenv("EVENTS_AUTH__ISSUER", "https://id.example.com")
	t.Setenv("EVENTS_CLIENT__ID", "events")
	t.Setenv("EVENTS_CLIENT__KEY_ID", "k1")
	t.Setenv("EVENTS_CLIENT__PRIVATE_KEY", "pem")
	t.Setenv("EVENTS_CLIENT__ISSUER", "https://id.example.com")
	t.Setenv("EVENTS_IDENTITY__URL", "https://id.example.com")
	t.Setenv("EVENTS_SECRETS__MASTER_KEY", "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	t.Setenv("EVENTS_SECRETS__MASTER_KEY_ID", "k1")
}

// U6: a bad MaxBodyBytes gives an error that names the variable. The audience
// is the constant events, with or without EVENTS_AUTH__AUDIENCE.
func TestU6_Config(t *testing.T) {
	setRequired(t)
	for _, v := range []string{"1", strconv.Itoa(1<<20 - 1), strconv.Itoa(16<<20 + 1), "-5"} {
		t.Setenv("EVENTS_MAX_BODY_BYTES", v)
		_, err := config.Load()
		if err == nil || !strings.Contains(err.Error(), "EVENTS_MAX_BODY_BYTES") {
			t.Fatalf("value %s: error = %v", v, err)
		}
	}
	t.Setenv("EVENTS_MAX_BODY_BYTES", "")

	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxBodyBytes != config.DefaultMaxBodyBytes || cfg.Auth.JWT().Audience != "events" {
		t.Fatalf("max body = %d, audience = %q", cfg.MaxBodyBytes, cfg.Auth.JWT().Audience)
	}

	t.Setenv("EVENTS_AUTH__AUDIENCE", "identity")
	cfg, err = config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Auth.JWT().Audience; got != "events" {
		t.Fatalf("audience = %q, want events", got)
	}
}

func TestMissingVariable(t *testing.T) {
	setRequired(t)
	if err := os.Unsetenv("EVENTS_AUTH__ISSUER"); err != nil {
		t.Fatal(err)
	}
	_, err := config.Load()
	if err == nil || !strings.Contains(err.Error(), "AUTH__ISSUER") {
		t.Fatalf("error = %v", err)
	}
}

// U13: the interval has a default and limits. A bad value gives an error that
// names the variable.
func TestU13_LagInterval(t *testing.T) {
	setRequired(t)
	cases := []struct {
		value string
		want  time.Duration
		bad   bool
	}{
		{"", 30 * time.Second, false},
		{"5s", 5 * time.Second, false},
		{"2m", 2 * time.Minute, false},
		{"4s", 0, true},
		{"3m", 0, true},
		{"abc", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("EVENTS_LAG__INTERVAL", tc.value)
			cfg, err := config.Load()
			if tc.bad {
				if err == nil || !strings.Contains(err.Error(), "EVENTS_LAG__INTERVAL") {
					t.Fatalf("error = %v", err)
				}
				return
			}
			if err != nil || cfg.Lag.Interval != tc.want {
				t.Fatalf("interval = %v, error = %v", cfg.Lag.Interval, err)
			}
		})
	}
}

// U4: bad values of the audit settings give errors that name the variable.
func TestU4_AuditConfig(t *testing.T) {
	cases := []struct{ name, key, value, want string }{
		{"trusted proxies", "EVENTS_HTTP__TRUSTED_PROXIES", "bad", "TRUSTED_PROXIES"},
		{"max conns", "EVENTS_DATABASE__MAX_CONNS", "2", "MAX_CONNS"},
		{"refused limit zero", "EVENTS_AUDIT__REFUSED_LIMIT_PER_MINUTE", "0", "REFUSED_LIMIT_PER_MINUTE"},
		{"refused limit large", "EVENTS_AUDIT__REFUSED_LIMIT_PER_MINUTE", "10001", "REFUSED_LIMIT_PER_MINUTE"},
		{"outbox interval", "EVENTS_RETENTION__AUDIT_OUTBOX__INTERVAL", "10s", "AUDIT_OUTBOX"},
		{"stream batch", "EVENTS_RETENTION__AUDIT_STREAM__BATCH_SIZE", "0", "AUDIT_STREAM"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setRequired(t)
			t.Setenv(tc.key, tc.value)
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want the text %q", err, tc.want)
			}
		})
	}
	setRequired(t)
	t.Setenv("EVENTS_HTTP__TRUSTED_PROXIES", "10.0.0.0/8,192.168.1.5/32")
	t.Setenv("EVENTS_DATABASE__MAX_CONNS", "4")
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Audit.RefusedLimitPerMinute != 30 {
		t.Fatalf("default limit = %d, want 30", cfg.Audit.RefusedLimitPerMinute)
	}
	if p, err := cfg.HTTP.TrustedProxyPrefixes(); err != nil || len(p) != 2 {
		t.Fatalf("proxies = %v, %v", p, err)
	}
}

// U3: the master key is required.
func TestU3_MasterKeyRequired(t *testing.T) {
	setRequired(t)
	if err := os.Unsetenv("EVENTS_SECRETS__MASTER_KEY"); err != nil {
		t.Fatal(err)
	}
	_, err := config.Load()
	if err == nil || !strings.Contains(err.Error(), "EVENTS_SECRETS__MASTER_KEY") {
		t.Fatalf("error = %v", err)
	}
}

// U4: the limits of the webhook settings. A bad value gives an error that names
// the variable.
func TestU4_WebhookLimits(t *testing.T) {
	setRequired(t)
	cases := []struct{ name, value string }{
		{"EVENTS_WEBHOOKS__SECRET_GRACE", "169h"},
		{"EVENTS_WEBHOOKS__SECRET_GRACE", "-1h"},
		{"EVENTS_WEBHOOKS__MAX_ENDPOINTS", "0"},
		{"EVENTS_WEBHOOKS__MAX_ENDPOINTS", "1001"},
		{"EVENTS_WEBHOOKS__ALLOWED_TARGET_CIDRS", "10.0.0.0/8,not-a-cidr"},
	}
	for _, tc := range cases {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("error = %v", err)
			}
		})
	}
	t.Setenv("EVENTS_WEBHOOKS__SECRET_GRACE", "0")
	t.Setenv("EVENTS_WEBHOOKS__MAX_ENDPOINTS", "1000")
	t.Setenv("EVENTS_WEBHOOKS__ALLOWED_TARGET_CIDRS", "10.0.0.0/8, 127.0.0.0/8")
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if prefixes, err := cfg.Webhooks.TargetPrefixes(); err != nil || len(prefixes) != 2 {
		t.Fatalf("prefixes = %v, err = %v", prefixes, err)
	}
}

// The webhook defaults.
func TestWebhookDefaults(t *testing.T) {
	setRequired(t)
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	w := cfg.Webhooks
	if w.MaxEndpoints != 100 || w.SecretGrace != 24*time.Hour || w.AllowPrivateTargets || w.AllowInsecureHTTP || w.NonDefault() {
		t.Fatalf("webhooks = %+v", w)
	}
}

// U15: the limits of the delivery settings. A value out of the range gives an
// error that names the variable.
func TestWebhookDeliveryLimits(t *testing.T) {
	setRequired(t)
	cases := []struct{ name, value string }{
		{"EVENTS_WEBHOOKS__DISCOVERY_INTERVAL", "4s"},
		{"EVENTS_WEBHOOKS__DISCOVERY_INTERVAL", "6m"},
		{"EVENTS_WEBHOOKS__POLL_INTERVAL", "10ms"},
		{"EVENTS_WEBHOOKS__WORKERS", "0"},
		{"EVENTS_WEBHOOKS__WORKERS", "65"},
		{"EVENTS_WEBHOOKS__ENDPOINT_CONCURRENCY", "0"},
		{"EVENTS_WEBHOOKS__ENDPOINT_CONCURRENCY", "65"},
		{"EVENTS_WEBHOOKS__ATTEMPT_TIMEOUT", "999ms"},
		{"EVENTS_WEBHOOKS__ATTEMPT_TIMEOUT", "61s"},
		{"EVENTS_WEBHOOKS__RETRY__INITIAL_INTERVAL", "0s"},
		{"EVENTS_WEBHOOKS__RETRY__MAX_INTERVAL", "25h"},
		{"EVENTS_WEBHOOKS__MAX_AGE", "59m"},
		{"EVENTS_WEBHOOKS__MAX_AGE", "73h"},
		{"EVENTS_WEBHOOKS__DISABLE_AFTER", "59m"},
		{"EVENTS_WEBHOOKS__DISABLE_AFTER", "721h"},
	}
	for _, tc := range cases {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("error = %v", err)
			}
		})
	}
	// The initial interval must not be larger than the maximum interval.
	t.Setenv("EVENTS_WEBHOOKS__RETRY__INITIAL_INTERVAL", "10m")
	t.Setenv("EVENTS_WEBHOOKS__RETRY__MAX_INTERVAL", "5m")
	if _, err := config.Load(); err == nil || !strings.Contains(err.Error(), "EVENTS_WEBHOOKS__RETRY__INITIAL_INTERVAL") {
		t.Fatalf("error = %v", err)
	}
}

// The defaults of the delivery settings and of the retention job.
func TestWebhookDeliveryDefaults(t *testing.T) {
	setRequired(t)
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	w := cfg.Webhooks
	if w.DiscoveryInterval != 30*time.Second || w.PollInterval != time.Second || w.Workers != 8 || w.EndpointConcurrency != 4 ||
		w.AttemptTimeout != 15*time.Second || w.Retry.InitialInterval != 5*time.Second || w.Retry.MaxInterval != time.Hour ||
		w.MaxAge != 24*time.Hour || w.DisableAfter != 72*time.Hour {
		t.Fatalf("webhooks = %+v", w)
	}
	t.Setenv("EVENTS_RETENTION__WEBHOOK_MESSAGES__BATCH_SIZE", "0")
	t.Setenv("EVENTS_RETENTION__WEBHOOK_MESSAGES__INTERVAL", "1s")
	if _, err := config.Load(); err == nil || !strings.Contains(err.Error(), "EVENTS_RETENTION__WEBHOOK_MESSAGES") {
		t.Fatalf("error = %v", err)
	}
}
