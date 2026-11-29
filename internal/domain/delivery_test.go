package domain_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/techorionai/constellation-platform-go/webhook"

	"github.com/techorionai/constellation-events/internal/domain"
)

var t0 = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

func policy() domain.RetryPolicy {
	return domain.RetryPolicy{
		Backoff: webhook.Backoff{Initial: 5 * time.Second, Max: time.Hour},
		MaxAge:  24 * time.Hour, DisableAfter: 72 * time.Hour,
	}
}

func mid() float64 { return 0.5 }

// U1: the change of a delivery for each result of webhook.Classify.
func TestDelivery_U1_Resolve(t *testing.T) {
	now := t0
	cases := []struct {
		name       string
		status     int
		err        error
		wantStatus string
		wantKind   string
		wantDone   bool
		wantDis    string
	}{
		{"success", http.StatusNoContent, nil, domain.DeliverySucceeded, "", true, ""},
		{"gone", http.StatusGone, nil, domain.DeliveryDead, webhook.KindHTTPStatus, true, domain.DisabledByGone},
		{"server error", http.StatusInternalServerError, nil, domain.DeliveryPending, webhook.KindHTTPStatus, false, ""},
		{"redirect", http.StatusFound, nil, domain.DeliveryPending, webhook.KindRedirect, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := webhook.Classify(tc.status, http.Header{}, tc.err, now)
			r := policy().Resolve(res, now, 1, now, mid)
			if r.Status != tc.wantStatus || r.ErrorKind != tc.wantKind || r.Completed != tc.wantDone || r.DisableEndpoint != tc.wantDis {
				t.Fatalf("resolution = %+v", r)
			}
			if tc.wantStatus == domain.DeliveryPending {
				if r.NextAttemptAt == nil || !r.NextAttemptAt.After(now) || !r.MarkFailing {
					t.Fatalf("next = %v, markFailing = %v", r.NextAttemptAt, r.MarkFailing)
				}
			} else if r.NextAttemptAt != nil {
				t.Fatalf("a final status has next_attempt_at %v", r.NextAttemptAt)
			}
		})
	}
}

// U1: the backoff of the attempts grows, and the jitter keeps it in the range.
func TestDelivery_U1_BackoffGrows(t *testing.T) {
	p := policy()
	res := webhook.Result{Outcome: webhook.Retry, ErrorKind: webhook.KindTimeout}
	var last time.Duration
	for attempt := 1; attempt <= 4; attempt++ {
		r := p.Resolve(res, t0, attempt, t0, mid)
		wait := r.NextAttemptAt.Sub(t0)
		if wait <= last {
			t.Fatalf("attempt %d: wait %s is not more than %s", attempt, wait, last)
		}
		last = wait
	}
}

// U2: a next attempt after the maximum age makes the delivery dead.
func TestDelivery_U2_MaxAge(t *testing.T) {
	p := policy()
	p.Backoff.Initial = time.Hour
	start := t0
	now := start.Add(23*time.Hour + 30*time.Minute)
	r := p.Resolve(webhook.Result{Outcome: webhook.Retry, ErrorKind: webhook.KindTimeout}, start, 1, now, mid)
	if r.Status != domain.DeliveryDead || r.ErrorKind != domain.ErrorKindMaxAge || !r.Completed || r.NextAttemptAt != nil {
		t.Fatalf("resolution = %+v", r)
	}
}

// U3: a Retry-After of 2 hours with a maximum interval of 1 hour gives 1 hour.
func TestDelivery_U3_RetryAfterCapped(t *testing.T) {
	p := policy()
	p.MaxAge = 72 * time.Hour
	res := webhook.Result{Outcome: webhook.Retry, ErrorKind: webhook.KindHTTPStatus, RetryAfter: 2 * time.Hour}
	r := p.Resolve(res, t0, 1, t0, mid)
	if got := r.NextAttemptAt.Sub(t0); got != time.Hour {
		t.Fatalf("wait = %s, want 1h", got)
	}
	res.RetryAfter = 2 * time.Second
	if got := p.Resolve(res, t0, 1, t0, mid).NextAttemptAt.Sub(t0); got != 2*time.Second {
		t.Fatalf("wait = %s, want 2s", got)
	}
}

// U4 and U5: the disable rule of failing_since.
func TestDelivery_U4U5_ShouldDisable(t *testing.T) {
	p := policy()
	if p.ShouldDisable(nil, t0) {
		t.Fatal("an endpoint with no failing_since is disabled")
	}
	now := t0
	if p.ShouldDisable(ptr(now), now) {
		t.Fatal("failing_since = now disables")
	}
	if p.ShouldDisable(ptr(now.Add(-72*time.Hour)), now) {
		t.Fatal("exactly 72 h disables")
	}
	if !p.ShouldDisable(ptr(now.Add(-73*time.Hour)), now) {
		t.Fatal("73 h does not disable")
	}
}

// U6: a success clears failing_since.
func TestDelivery_U6_SuccessClears(t *testing.T) {
	r := policy().Resolve(webhook.Result{Outcome: webhook.Success}, t0, 1, t0, mid)
	if !r.ClearFailing || r.MarkFailing {
		t.Fatalf("resolution = %+v", r)
	}
}

// The canceled result gives a pending delivery at once. The caller uses
// ReleaseLease, so no counter changes.
func TestDelivery_CanceledResolution(t *testing.T) {
	r := policy().Resolve(webhook.Result{Outcome: webhook.Canceled}, t0, 1, t0, mid)
	if r.Status != domain.DeliveryPending || r.MarkFailing || r.ClearFailing || r.DisableEndpoint != "" || r.Completed {
		t.Fatalf("resolution = %+v", r)
	}
}

func TestDelivery_ReplayStatuses(t *testing.T) {
	got, fe := domain.ReplayStatuses(nil)
	if fe != nil || len(got) != 1 || got[0] != domain.DeliveryDead {
		t.Fatalf("default = %v, %v", got, fe)
	}
	got, fe = domain.ReplayStatuses([]string{"succeeded", "dead", "dead"})
	if fe != nil || len(got) != 2 {
		t.Fatalf("list = %v, %v", got, fe)
	}
	if _, fe = domain.ReplayStatuses([]string{"pending"}); fe == nil || fe.Field != "/statuses/0" {
		t.Fatalf("pending: %v", fe)
	}
}

func TestDelivery_ParseCloudEvent(t *testing.T) {
	raw := []byte(`{"specversion":"1.0","id":"e1","source":"/helpdesk","type":"helpdesk.ticket.created","time":"2026-11-29T12:00:00Z","data":{"n":3,"s":"x"}}`)
	ev, err := domain.ParseCloudEvent(raw)
	if err != nil || ev.ID != "e1" || !ev.Time.Equal(t0) {
		t.Fatalf("event = %+v, err = %v", ev, err)
	}
	vars := ev.FilterVars()
	e, _ := vars["event"].(map[string]any)
	data, _ := e["data"].(map[string]any)
	if data["n"] != int64(3) {
		t.Fatalf("n = %#v", data["n"])
	}
	for _, bad := range []string{`{}`, `[]`, `{"id":"a","source":"/x","type":"x.y.z"}`, `{"id":"a","source":"/x","type":"x.y.z","time":"nope"}`} {
		if _, err := domain.ParseCloudEvent([]byte(bad)); err == nil {
			t.Fatalf("%s is accepted", bad)
		}
	}
}

func ptr[T any](v T) *T { return &v }
