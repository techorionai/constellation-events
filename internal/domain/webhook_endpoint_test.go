package domain_test

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/techorionai/constellation-platform-go/egress"

	"github.com/techorionai/constellation-events/internal/domain"
)

func rules(t *testing.T, policy egress.Policy, allowHTTP bool) *domain.EndpointRules {
	t.Helper()
	r, err := domain.NewEndpointRules(policy, allowHTTP)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func code(fe *domain.FieldError) string {
	if fe == nil {
		return ""
	}
	return fe.Code
}

// U5: the shape rules of the fields.
func TestU5_Shape(t *testing.T) {
	r := rules(t, egress.Policy{}, false)
	if errs := r.CheckEventTypes(nil); len(errs) != 1 || errs[0].Field != "/eventTypes" {
		t.Fatalf("0 types: %v", errs)
	}
	many := make([]string, 101)
	for i := range many {
		many[i] = "app.thing.t" + strings.Repeat("a", i%20) + string(rune('a'+i%26)) + strings.Repeat("b", i/26)
	}
	if errs := r.CheckEventTypes(many); len(errs) != 1 || errs[0].Field != "/eventTypes" {
		t.Fatalf("101 types: %v", errs)
	}
	errs := r.CheckEventTypes([]string{"a.b.c", "a.b.d", "a.b.c", "Bad"})
	if len(errs) != 2 || errs[0].Field != "/eventTypes/2" || errs[1].Field != "/eventTypes/3" {
		t.Fatalf("duplicate and bad: %v", errs)
	}
	if fe := r.CheckDescription(strings.Repeat("a", 257)); fe == nil || fe.Field != "/description" {
		t.Fatalf("257 characters: %v", fe)
	}
	if fe := r.CheckDescription(strings.Repeat("é", 256)); fe != nil {
		t.Fatalf("256 characters: %v", fe)
	}
}

// U6: the filter compile.
func TestU6_Filter(t *testing.T) {
	r := rules(t, egress.Policy{}, false)
	if fe := r.CheckFilter(`event.type == "helpdesk.ticket.created" && event.data.priority == "high"`); fe != nil {
		t.Fatalf("valid filter: %v", fe)
	}
	for name, f := range map[string]string{
		"not bool":         "1 + 1",
		"too large":        "event.type == '" + strings.Repeat("a", 4097) + "'",
		"unknown variable": `other.type == "x"`,
		"nul byte":         "event.type == \"a\x00b\"",
	} {
		fe := r.CheckFilter(f)
		if fe == nil || fe.Code != domain.CodeInvalidFilter || fe.Field != "/filter" || fe.Message == "" {
			t.Errorf("%s: %v", name, fe)
		}
	}
}

// U7: the URL table with the default policy.
func TestU7_URLTable(t *testing.T) {
	r := rules(t, egress.Policy{}, false)
	cases := map[string]string{
		"https://hooks.example/h":      "",
		"":                             domain.CodeInvalidWebhookURL,
		"/relative":                    domain.CodeInvalidWebhookURL,
		"ftp://hooks.example/h":        domain.CodeInvalidWebhookURL,
		"https://u:p@hooks.example/h":  domain.CodeInvalidWebhookURL,
		"https://hooks.example/h#frag": domain.CodeInvalidWebhookURL,
		"https://hooks.example/" + strings.Repeat("a", 2048): domain.CodeInvalidWebhookURL,
		"https://127.0.0.1/h":                                domain.CodeWebhookURLRefused,
		"https://10.0.0.5/h":                                 domain.CodeWebhookURLRefused,
		"https://[::1]/h":                                    domain.CodeWebhookURLRefused,
		"https://localhost/h":                                domain.CodeWebhookURLRefused,
		"https://a.localhost/h":                              domain.CodeWebhookURLRefused,
		"https://169.254.169.254/h":                          domain.CodeWebhookURLRefused,
		"https://0.0.0.0/h":                                  domain.CodeWebhookURLRefused,
	}
	for raw, want := range cases {
		fe := r.CheckURL(raw)
		if code(fe) != want {
			t.Errorf("%q: code = %q, want %q", raw, code(fe), want)
		}
		if fe != nil && fe.Field != "/url" {
			t.Errorf("%q: field = %q", raw, fe.Field)
		}
	}
}

// U8: a private target with ALLOW_PRIVATE_TARGETS.
func TestU8_PrivateTargets(t *testing.T) {
	r := rules(t, egress.Policy{AllowPrivate: true}, false)
	if fe := r.CheckURL("https://10.0.0.5/h"); fe != nil {
		t.Fatalf("private target: %v", fe)
	}
}

// U17 and U18: no setting allows a metadata address.
func TestU17_U18_Metadata(t *testing.T) {
	p := func(s ...string) []netip.Prefix {
		var out []netip.Prefix
		for _, x := range s {
			out = append(out, netip.MustParsePrefix(x))
		}
		return out
	}
	r := rules(t, egress.Policy{Allowed: p("169.254.169.254/32")}, false)
	if got := code(r.CheckURL("https://169.254.169.254/")); got != domain.CodeWebhookURLRefused {
		t.Fatalf("U17: %q", got)
	}
	r = rules(t, egress.Policy{Allowed: p("0.0.0.0/0", "::/0")}, false)
	for _, u := range []string{"https://0.0.0.0/", "https://[fd00:ec2::254]/", "https://100.100.100.200/"} {
		if got := code(r.CheckURL(u)); got != domain.CodeWebhookURLRefused {
			t.Errorf("U18 %s: %q", u, got)
		}
	}
	r = rules(t, egress.Policy{Allowed: p("127.0.0.0/8")}, false)
	if fe := r.CheckURL("https://localhost/"); fe != nil {
		t.Fatalf("U18 localhost: %v", fe)
	}
	r = rules(t, egress.Policy{AllowPrivate: true}, false)
	if got := code(r.CheckURL("https://169.254.169.254/")); got != domain.CodeWebhookURLRefused {
		t.Fatalf("U18 private and metadata: %q", got)
	}
}

// U19: an http URL needs ALLOW_INSECURE_HTTP.
func TestU19_HTTP(t *testing.T) {
	if got := code(rules(t, egress.Policy{}, false).CheckURL("http://a.example/")); got != domain.CodeInvalidWebhookURL {
		t.Fatalf("default: %q", got)
	}
	if fe := rules(t, egress.Policy{}, true).CheckURL("http://a.example/"); fe != nil {
		t.Fatalf("allowed: %v", fe)
	}
}

// U20: the canonical host rule.
func TestU20_Hosts(t *testing.T) {
	r := rules(t, egress.Policy{}, false)
	for _, u := range []string{
		"https://2130706433/h", "https://0x7f000001/h", "https://0x7f.1/h", "https://0177.0.0.1/h",
		"https://127.1/h", "https://a.0x1/h", "https://a.123/h", "https://a b/h", "https://exa_mple..com/h",
		"https://[fe80::1%25eth0]/h", "https://hé.example/h",
	} {
		fe := r.CheckURL(u)
		if fe == nil || fe.Code != domain.CodeInvalidWebhookURL || fe.Field != "/url" {
			t.Errorf("%q: %v", u, fe)
		}
	}
	for _, u := range []string{"https://hooks.example/h", "https://Hooks.Example./h", "https://203.0.113.7/h", "https://[2001:db8::1]/h"} {
		// The documentation ranges are in the refused group, so the address
		// rule can still refuse them. The host check must pass.
		if fe := r.CheckURL(u); fe != nil && fe.Code == domain.CodeInvalidWebhookURL {
			t.Errorf("%q: %v", u, fe)
		}
	}
}

// U13: the URL in an audit entry has only the scheme, the host, and the port.
func TestU13_SafeURL(t *testing.T) {
	for in, want := range map[string]string{ //nolint:gosec // The test URL has fake user info.
		"https://u:p@h:8443/x/SECRET?token=abc": "https://h:8443",
		"https://h/x/SECRET?token=abc":          "https://h",
		"https://h/x#f":                         "https://h",
		"://bad":                                "",
		"":                                      "",
	} {
		if got := domain.SafeURL(in); got != want {
			t.Errorf("SafeURL(%q) = %q, want %q", in, got, want)
		}
	}
}
