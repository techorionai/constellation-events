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
)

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
