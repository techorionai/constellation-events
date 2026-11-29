package domain

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/techorionai/constellation-platform-go/celexpr"
	"github.com/techorionai/constellation-platform-go/egress"
)

// Limits of a webhook endpoint.
const (
	MaxWebhookURLLength         = 2048
	MaxWebhookDescriptionLength = 256
	MaxWebhookEventTypes        = 100
	MaxWebhookFilterBytes       = 4096
	maxHostLength               = 253
	maxLabelLength              = 63
)

// Codes of the field errors of a webhook endpoint.
const (
	CodeValidationFailed  = "validation_failed"
	CodeInvalidWebhookURL = "invalid_webhook_url"
	CodeWebhookURLRefused = "webhook_url_refused"
	CodeUnknownEventType  = "unknown_event_type"
	CodeInvalidFilter     = "invalid_filter"
)

// Disabled reasons.
const (
	DisabledByAdmin = "admin"
)

// WebhookEndpoint is a stored webhook endpoint. It never has a secret.
type WebhookEndpoint struct {
	ID                      string
	URL                     string
	Description             *string
	EventTypes              []string
	Filter                  *string
	Enabled                 bool
	DisabledReason          *string
	DisabledAt              *time.Time
	FailingSince            *time.Time
	SecretRotatedAt         *time.Time
	PreviousSecretExpiresAt *time.Time
	Revision                int
	CreatedAt               time.Time
	CreatedBy               string
	UpdatedAt               time.Time
}

// SecretName returns the name of a secret of an endpoint in the secrets store.
// The slot is "current" or "previous". The name binds the ciphertext to the
// endpoint.
func SecretName(endpointID, slot string) string {
	return "webhooks/" + endpointID + "/" + slot
}

// Slots of the secrets of an endpoint.
const (
	SlotCurrent  = "current"
	SlotPrevious = "previous"
)

var resourceIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidResourceID reports whether s is a UUID in lower-case text form.
func ValidResourceID(s string) bool { return resourceIDPattern.MatchString(s) }

// EndpointRules checks the fields of an endpoint.
type EndpointRules struct {
	policy    egress.Policy
	allowHTTP bool
	filter    *FilterCompiler
}

// NewEndpointRules makes the rules with the address policy.
func NewEndpointRules(policy egress.Policy, allowHTTP bool) (*EndpointRules, error) {
	fc, err := NewFilterCompiler()
	if err != nil {
		return nil, err
	}
	return &EndpointRules{policy: policy, allowHTTP: allowHTTP, filter: fc}, nil
}

// CheckURL checks a URL. It returns nil or a field error with the pointer /url.
func (r *EndpointRules) CheckURL(raw string) *FieldError {
	invalid := &FieldError{Field: "/url", Code: CodeInvalidWebhookURL, Message: "The URL is not valid."}
	if raw == "" || len(raw) > MaxWebhookURLLength {
		return invalid
	}
	u, err := url.Parse(raw)
	if err != nil || !canonicalHost(u.Hostname()) {
		return invalid
	}
	if _, err := egress.CheckURL(raw, r.policy, r.allowHTTP); err != nil {
		if errors.Is(err, egress.ErrAddressRefused) {
			return &FieldError{Field: "/url", Code: CodeWebhookURLRefused, Message: "The address of the URL is refused."}
		}
		return invalid
	}
	return nil
}

// canonicalHost tells whether host is a DNS name or a canonical IP literal.
// It lower-cases the host and deletes one final dot first. It refuses the
// decimal, hexadecimal, octal, and short forms of an IPv4 address, and a
// name with a last label that has digits only or starts with 0x.
func canonicalHost(host string) bool {
	host = strings.ToLower(host)
	host = strings.TrimSuffix(host, ".")
	if host == "" || len(host) > maxHostLength {
		return false
	}
	if strings.Contains(host, ":") {
		a, err := netip.ParseAddr(host)
		return err == nil && a.Zone() == ""
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	labels := strings.Split(host, ".")
	for _, l := range labels {
		if l == "" || len(l) > maxLabelLength || l[0] == '-' || l[len(l)-1] == '-' {
			return false
		}
		for i := 0; i < len(l); i++ {
			c := l[i]
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
				return false
			}
		}
	}
	last := labels[len(labels)-1]
	if strings.HasPrefix(last, "0x") || allDigits(last) {
		return false
	}
	return true
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

// CheckDescription checks a description.
func (r *EndpointRules) CheckDescription(s string) *FieldError {
	if utf8.RuneCountInString(s) > MaxWebhookDescriptionLength || strings.ContainsRune(s, 0) {
		return &FieldError{Field: "/description", Code: CodeValidationFailed,
			Message: fmt.Sprintf("The description has a maximum of %d characters.", MaxWebhookDescriptionLength)}
	}
	return nil
}

// CheckEventTypes checks the shape of the list of event types. It does not
// check the catalog.
func (r *EndpointRules) CheckEventTypes(types []string) []FieldError {
	if n := len(types); n < 1 || n > MaxWebhookEventTypes {
		return []FieldError{{Field: "/eventTypes", Code: CodeValidationFailed,
			Message: fmt.Sprintf("An endpoint has 1 to %d event types.", MaxWebhookEventTypes)}}
	}
	var errs []FieldError
	seen := make(map[string]struct{}, len(types))
	for i, t := range types {
		ptr := fmt.Sprintf("/eventTypes/%d", i)
		if !ValidEventType(t) {
			errs = append(errs, FieldError{Field: ptr, Code: CodeValidationFailed, Message: "The event type is not valid."})
			continue
		}
		if _, dup := seen[t]; dup {
			errs = append(errs, FieldError{Field: ptr, Code: CodeValidationFailed, Message: "The event type is in the list two times."})
		}
		seen[t] = struct{}{}
	}
	return errs
}

// CheckFilter checks that a filter compiles.
func (r *EndpointRules) CheckFilter(s string) *FieldError {
	if s == "" {
		return &FieldError{Field: "/filter", Code: CodeValidationFailed, Message: "The filter has 1 or more characters."}
	}
	if strings.ContainsRune(s, 0) {
		return &FieldError{Field: "/filter", Code: CodeInvalidFilter, Message: "The filter has a NUL character."}
	}
	if err := r.filter.Check(s); err != nil {
		msg := "The filter does not compile."
		var ce *celexpr.CompileError
		if errors.As(err, &ce) {
			msg = ce.Message
		}
		return &FieldError{Field: "/filter", Code: CodeInvalidFilter, Message: msg}
	}
	return nil
}

// SafeURL returns the scheme, the host, and the port of the URL, for an audit
// entry. It drops the user info, the path, the query, and the fragment, because
// receivers put a token in the path. It returns an empty text for a URL that does not parse.
func SafeURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Scheme == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}
