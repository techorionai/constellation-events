package services

import (
	"context"
	"fmt"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	"github.com/techorionai/constellation-platform-go/egress"
	"github.com/techorionai/constellation-platform-go/outbox"
	"github.com/techorionai/constellation-platform-go/streams"
	streamsvk "github.com/techorionai/constellation-platform-go/streams/valkey"
	txpg "github.com/techorionai/constellation-platform-go/transaction/postgres"
	"github.com/techorionai/constellation-platform-go/webhook"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/techorionai/constellation-events/internal/adapters/postgres"
	"github.com/techorionai/constellation-events/internal/adapters/webhookhttp"
	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/domain"
	"github.com/techorionai/constellation-events/internal/handlers/worker/delivery"
	"github.com/techorionai/constellation-events/internal/handlers/worker/fanout"
	"github.com/techorionai/constellation-events/internal/ports/webhookendpoints"
)

// workerDeps are the stores and writers that the webhook workers share with the
// use cases of the API.
type workerDeps struct {
	repo       *postgres.Registrations
	deliveries *postgres.WebhookDeliveries
	secrets    webhookendpoints.Secrets
	writer     audit.Writer
	events     outbox.Writer
	policy     egress.Policy
	notify     func()
}

// startWebhookWorkers starts the fan-out manager and the delivery worker, and
// registers the gauge of the due deliveries. Each runs in a goroutine until
// release.
func (a *App) startWebhookWorkers(ctx context.Context, o options, d workerDeps) error {
	cfg := a.cfg.Webhooks
	mp := o.meter
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	metrics, err := commands.NewWebhookMetrics(mp)
	if err != nil {
		return err
	}
	compiler, err := domain.NewFilterCompiler()
	if err != nil {
		return err
	}
	tx := txpg.NewTransactor(a.db.Pool)
	fan, err := commands.NewFanOut(commands.FanOutDeps{
		Repo: d.deliveries, Tx: tx, Compiler: compiler, Metrics: metrics, Log: a.log, Now: o.clock,
		EvalTimeout: o.evalTimeout, Eval: o.evalHook, Notify: nil,
	})
	if err != nil {
		return err
	}
	a.sender = webhookhttp.New(webhookhttp.Config{
		Policy: d.policy, AllowHTTP: cfg.AllowInsecureHTTP, Timeout: cfg.AttemptTimeout,
		Version: o.version, MeterProvider: mp, Now: o.clock,
	})
	var tracer = o.tracer
	deliverDeps := commands.DeliverDeps{
		Repo: d.deliveries, Secrets: d.secrets, Sender: a.sender, Tx: tx, Writer: d.writer, Events: d.events,
		Metrics: metrics,
		Policy: domain.RetryPolicy{
			Backoff: webhook.Backoff{Initial: cfg.Retry.InitialInterval, Max: cfg.Retry.MaxInterval},
			MaxAge:  cfg.MaxAge, DisableAfter: cfg.DisableAfter,
		},
		ServiceClientID: a.cfg.Client.ID, EndpointConcurrency: cfg.EndpointConcurrency, AttemptTimeout: cfg.AttemptTimeout,
		Notify: d.notify, Log: a.log, Now: o.clock,
	}
	if tracer != nil {
		deliverDeps.Tracer = tracer.Tracer("events")
	}
	deliver, err := commands.NewDeliver(deliverDeps)
	if err != nil {
		return err
	}
	worker, err := delivery.New(delivery.Config{
		Deliver: deliver, Workers: cfg.Workers, Poll: cfg.PollInterval, StopWait: cfg.AttemptTimeout, Log: a.log,
	})
	if err != nil {
		return fmt.Errorf("make the delivery worker: %w", err)
	}
	manager, err := fanout.New(fanout.Config{
		Apps: d.repo.ListApps,
		NewGroup: func(app string) (streams.Group, error) {
			return streamsvk.NewGroup(a.kv.Raw, streamsvk.GroupConfig{
				App: appName, Stream: app, Group: appName + "." + webhookGroup, StartID: "0",
			})
		},
		Handler:  fan.Handle,
		Interval: cfg.DiscoveryInterval,
		Options: streams.ConsumerOptions{
			NeverDrop: true, ClaimIdle: o.fanoutIdle, Logger: a.log, MeterProvider: mp,
		},
		Log: a.log,
	})
	if err != nil {
		return fmt.Errorf("make the fan-out manager: %w", err)
	}
	if err := a.registerDueGauge(d.deliveries, mp.Meter(appName), o); err != nil {
		return err
	}

	fanCtx, stopFan := context.WithCancel(context.WithoutCancel(ctx))
	a.stopFanout = stopFan
	a.fanoutWG.Add(1)
	go func() {
		defer a.fanoutWG.Done()
		manager.Run(fanCtx)
	}()
	delCtx, stopDel := context.WithCancel(context.WithoutCancel(ctx))
	a.stopDeliver = stopDel
	a.deliverWG.Add(1)
	go func() {
		defer a.deliverWG.Done()
		worker.Run(delCtx)
	}()
	return nil
}

// registerDueGauge registers the gauge of the age of the oldest due delivery.
func (a *App) registerDueGauge(repo *postgres.WebhookDeliveries, meter metric.Meter, o options) error {
	g, err := meter.Float64ObservableGauge(commands.MetricWebhookDue, metric.WithUnit("s"),
		metric.WithDescription("Age of the oldest due webhook delivery. 0 if no delivery is due."))
	if err != nil {
		return fmt.Errorf("make the due gauge: %w", err)
	}
	now := o.clock
	if now == nil {
		now = time.Now
	}
	reg, err := meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		t := now()
		oldest, err := repo.OldestDue(ctx, t)
		if err != nil {
			a.log.WarnContext(ctx, "the age of the due webhook deliveries failed", "error_type", fmt.Sprintf("%T", err))
			return nil
		}
		age := 0.0
		if oldest != nil {
			age = max(t.Sub(*oldest).Seconds(), 0)
		}
		obs.ObserveFloat64(g, age)
		return nil
	}, g)
	if err != nil {
		return fmt.Errorf("register the due gauge: %w", err)
	}
	a.dueReg = reg
	return nil
}
