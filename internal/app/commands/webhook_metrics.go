package commands

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Names of the instruments of the webhook delivery.
const (
	MetricWebhookMatched  = "constellation.events.webhook.matched"
	MetricWebhookAttempts = "constellation.events.webhook.attempts"
	MetricWebhookDuration = "constellation.events.webhook.attempt.duration"
	MetricWebhookDead     = "constellation.events.webhook.deliveries.dead"
	MetricWebhookDue      = "constellation.events.webhook.due"
	MetricWebhookDisabled = "constellation.events.webhook.disabled"
)

// Values of the attribute outcome of the metric of the fan-out.
const (
	OutcomeMatched     = "matched"
	OutcomeFiltered    = "filtered"
	OutcomeFilterError = "filter_error"
)

// WebhookMetrics are the instruments of the fan-out and of the delivery
// worker. No attribute has an endpoint ID, a URL, or a host.
type WebhookMetrics struct {
	matched  metric.Int64Counter
	attempts metric.Int64Counter
	duration metric.Float64Histogram
	dead     metric.Int64Counter
	disabled metric.Int64Counter
	meter    metric.Meter
}

// NewWebhookMetrics makes the instruments. A nil provider means the global
// provider.
func NewWebhookMetrics(mp metric.MeterProvider) (*WebhookMetrics, error) {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	m := mp.Meter("events")
	out := &WebhookMetrics{meter: m}
	var err error
	if out.matched, err = m.Int64Counter(MetricWebhookMatched, metric.WithUnit("{event}"),
		metric.WithDescription("Events that the fan-out checked against an endpoint, by outcome.")); err != nil {
		return nil, fmt.Errorf("make the matched counter: %w", err)
	}
	if out.attempts, err = m.Int64Counter(MetricWebhookAttempts, metric.WithUnit("{attempt}"),
		metric.WithDescription("Delivery attempts, by outcome and error kind.")); err != nil {
		return nil, fmt.Errorf("make the attempts counter: %w", err)
	}
	if out.duration, err = m.Float64Histogram(MetricWebhookDuration, metric.WithUnit("s"),
		metric.WithDescription("Duration of the delivery attempts.")); err != nil {
		return nil, fmt.Errorf("make the duration histogram: %w", err)
	}
	if out.dead, err = m.Int64Counter(MetricWebhookDead, metric.WithUnit("{delivery}"),
		metric.WithDescription("Deliveries that became dead, by kind.")); err != nil {
		return nil, fmt.Errorf("make the dead counter: %w", err)
	}
	if out.disabled, err = m.Int64Counter(MetricWebhookDisabled, metric.WithUnit("{endpoint}"),
		metric.WithDescription("Endpoints that the service disabled, by reason.")); err != nil {
		return nil, fmt.Errorf("make the disabled counter: %w", err)
	}
	return out, nil
}

func (m *WebhookMetrics) match(ctx context.Context, outcome string) {
	m.matched.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

func (m *WebhookMetrics) attempt(ctx context.Context, outcome, kind string, d time.Duration) {
	if kind == "" {
		kind = "none"
	}
	ctx = context.WithoutCancel(ctx)
	m.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome), attribute.String("kind", kind)))
	m.duration.Record(ctx, d.Seconds())
}

func (m *WebhookMetrics) deadDeliveries(ctx context.Context, n int, kind string) {
	if n > 0 {
		m.dead.Add(context.WithoutCancel(ctx), int64(n), metric.WithAttributes(attribute.String("kind", kind)))
	}
}

func (m *WebhookMetrics) disable(ctx context.Context, reason string) {
	m.disabled.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(attribute.String("reason", reason)))
}

// Meter returns the meter, for the gauge of the due deliveries.
func (m *WebhookMetrics) Meter() metric.Meter { return m.meter }
