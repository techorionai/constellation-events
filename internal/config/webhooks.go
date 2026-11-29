package config

import (
	"fmt"
	"log/slog"
	"net/netip"
	"strings"
	"time"

	clientpg "github.com/techorionai/constellation-platform-go/clients/postgres"
	platformconfig "github.com/techorionai/constellation-platform-go/config"
	"github.com/techorionai/constellation-platform-go/egress"
	"github.com/techorionai/constellation-platform-go/secrets"
)

// Limits and defaults of the webhook settings.
const (
	DefaultMaxEndpoints = 100
	MinMaxEndpoints     = 1
	MaxMaxEndpoints     = 1000
	DefaultSecretGrace  = 24 * time.Hour
	MaxSecretGrace      = 168 * time.Hour

	DefaultDiscoveryInterval = 30 * time.Second
	MinDiscoveryInterval     = 5 * time.Second
	MaxDiscoveryInterval     = 5 * time.Minute

	DefaultPollInterval = time.Second
	MinPollInterval     = 100 * time.Millisecond
	MaxPollInterval     = time.Minute

	DefaultWorkers = 8
	MinWorkers     = 1
	MaxWorkers     = 64

	DefaultEndpointConcurrency = 4
	MinEndpointConcurrency     = 1
	MaxEndpointConcurrency     = 64

	DefaultAttemptTimeout = 15 * time.Second
	MinAttemptTimeout     = time.Second
	MaxAttemptTimeout     = 60 * time.Second

	DefaultRetryInitialInterval = 5 * time.Second
	DefaultRetryMaxInterval     = time.Hour
	MinRetryInterval            = time.Second
	MaxRetryInterval            = 24 * time.Hour

	DefaultMaxAge = 24 * time.Hour
	MinMaxAge     = time.Hour
	MaxMaxAge     = 72 * time.Hour

	DefaultDisableAfter = 72 * time.Hour
	MinDisableAfter     = time.Hour
	MaxDisableAfter     = 720 * time.Hour
)

// DefaultWebhookMessageRetentionPeriod is the default period of the retention
// job of the webhook messages.
const DefaultWebhookMessageRetentionPeriod = 7 * 24 * time.Hour

// DefaultEventRetentionPeriod is the default period of the retention jobs of
// the event outbox and the event stream.
const DefaultEventRetentionPeriod = 3 * 24 * time.Hour

// Webhooks is the config of the webhook endpoints.
type Webhooks struct {
	// AllowInsecureHTTP lets an endpoint have an http URL.
	AllowInsecureHTTP bool `env:"ALLOW_INSECURE_HTTP" envDefault:"false"`
	// AllowPrivateTargets lets an endpoint point to the private ranges (group 2
	// of the address rules).
	AllowPrivateTargets bool `env:"ALLOW_PRIVATE_TARGETS" envDefault:"false"`
	// AllowedTargetCIDRs is a comma list of CIDR prefixes that the address
	// rules accept, if they are loopback, link-local, or private.
	AllowedTargetCIDRs string `env:"ALLOWED_TARGET_CIDRS"`
	// MaxEndpoints is the largest number of endpoints.
	MaxEndpoints int `env:"MAX_ENDPOINTS" envDefault:"100"`
	// SecretGrace is the time in which the previous secret stays valid after a
	// rotation. 0 turns the grace time off.
	SecretGrace time.Duration `env:"SECRET_GRACE" envDefault:"24h"`
	// DiscoveryInterval is the time between two reads of the registered apps.
	// The fan-out consumer starts for each new app.
	DiscoveryInterval time.Duration `env:"DISCOVERY_INTERVAL" envDefault:"30s"`
	// PollInterval is the time between two claims of due deliveries.
	PollInterval time.Duration `env:"POLL_INTERVAL" envDefault:"1s"`
	// Workers is the largest number of sends that run at the same time in one
	// instance.
	Workers int `env:"WORKERS" envDefault:"8"`
	// EndpointConcurrency is the largest number of open sends to one endpoint.
	EndpointConcurrency int `env:"ENDPOINT_CONCURRENCY" envDefault:"4"`
	// AttemptTimeout is the time limit of one attempt.
	AttemptTimeout time.Duration `env:"ATTEMPT_TIMEOUT" envDefault:"15s"`
	// Retry is the backoff of the retries.
	Retry Retry `envPrefix:"RETRY__"`
	// MaxAge is the time after which the service stops the retries of a
	// delivery.
	MaxAge time.Duration `env:"MAX_AGE" envDefault:"24h"`
	// DisableAfter is the time of failures after which the service disables an
	// endpoint.
	DisableAfter time.Duration `env:"DISABLE_AFTER" envDefault:"72h"`
}

// Retry is the backoff of the retries of a delivery.
type Retry struct {
	InitialInterval time.Duration `env:"INITIAL_INTERVAL" envDefault:"5s"`
	MaxInterval     time.Duration `env:"MAX_INTERVAL" envDefault:"1h"`
}

// TargetPrefixes parses AllowedTargetCIDRs.
func (w Webhooks) TargetPrefixes() ([]netip.Prefix, error) {
	raw := strings.TrimSpace(w.AllowedTargetCIDRs)
	if raw == "" {
		return nil, nil
	}
	var out []netip.Prefix
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		p, err := netip.ParsePrefix(item)
		if err != nil {
			return nil, fmt.Errorf("%q is not a CIDR prefix", item)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// EgressPolicy returns the address policy of the endpoints.
func (w Webhooks) EgressPolicy() (egress.Policy, error) {
	allowed, err := w.TargetPrefixes()
	if err != nil {
		return egress.Policy{}, err
	}
	return egress.Policy{AllowPrivate: w.AllowPrivateTargets, Allowed: allowed}, nil
}

// NonDefault tells whether a setting that weakens the address rules differs
// from its default.
func (w Webhooks) NonDefault() bool {
	return w.AllowPrivateTargets || w.AllowInsecureHTTP || strings.TrimSpace(w.AllowedTargetCIDRs) != ""
}

func (w Webhooks) validate() []error {
	var errs []error
	if w.MaxEndpoints < MinMaxEndpoints || w.MaxEndpoints > MaxMaxEndpoints {
		errs = append(errs, fmt.Errorf("%sWEBHOOKS__MAX_ENDPOINTS: must be from %d to %d", Prefix, MinMaxEndpoints, MaxMaxEndpoints))
	}
	if w.SecretGrace < 0 || w.SecretGrace > MaxSecretGrace {
		errs = append(errs, fmt.Errorf("%sWEBHOOKS__SECRET_GRACE: must be from 0 to %s", Prefix, MaxSecretGrace))
	}
	if _, err := w.TargetPrefixes(); err != nil {
		errs = append(errs, fmt.Errorf("%sWEBHOOKS__ALLOWED_TARGET_CIDRS: %w", Prefix, err))
	}
	durations := []struct {
		name      string
		v, lo, hi time.Duration
	}{
		{"DISCOVERY_INTERVAL", w.DiscoveryInterval, MinDiscoveryInterval, MaxDiscoveryInterval},
		{"POLL_INTERVAL", w.PollInterval, MinPollInterval, MaxPollInterval},
		{"ATTEMPT_TIMEOUT", w.AttemptTimeout, MinAttemptTimeout, MaxAttemptTimeout},
		{"RETRY__INITIAL_INTERVAL", w.Retry.InitialInterval, MinRetryInterval, MaxRetryInterval},
		{"RETRY__MAX_INTERVAL", w.Retry.MaxInterval, MinRetryInterval, MaxRetryInterval},
		{"MAX_AGE", w.MaxAge, MinMaxAge, MaxMaxAge},
		{"DISABLE_AFTER", w.DisableAfter, MinDisableAfter, MaxDisableAfter},
	}
	for _, d := range durations {
		if d.v < d.lo || d.v > d.hi {
			errs = append(errs, fmt.Errorf("%sWEBHOOKS__%s: must be from %s to %s", Prefix, d.name, d.lo, d.hi))
		}
	}
	if w.Retry.InitialInterval > w.Retry.MaxInterval {
		errs = append(errs, fmt.Errorf("%sWEBHOOKS__RETRY__INITIAL_INTERVAL: must not be larger than the maximum interval", Prefix))
	}
	if w.Workers < MinWorkers || w.Workers > MaxWorkers {
		errs = append(errs, fmt.Errorf("%sWEBHOOKS__WORKERS: must be from %d to %d", Prefix, MinWorkers, MaxWorkers))
	}
	if w.EndpointConcurrency < MinEndpointConcurrency || w.EndpointConcurrency > MaxEndpointConcurrency {
		errs = append(errs, fmt.Errorf("%sWEBHOOKS__ENDPOINT_CONCURRENCY: must be from %d to %d", Prefix, MinEndpointConcurrency, MaxEndpointConcurrency))
	}
	return errs
}

// SecretsCLI is the config of the subcommands of the binary that use the
// secrets store. They need the database and the master keys only.
type SecretsCLI struct {
	LogLevel slog.Level      `env:"LOG_LEVEL" envDefault:"INFO"`
	Database clientpg.Config `envPrefix:"DATABASE__"`
	Secrets  secrets.Config  `envPrefix:"SECRETS__"`
}

// LoadSecretsCLI reads the environment for the subcommands.
func LoadSecretsCLI() (SecretsCLI, error) {
	var cfg SecretsCLI
	if err := platformconfig.Load(Prefix, &cfg); err != nil {
		return SecretsCLI{}, err
	}
	return cfg, nil
}
