// Package services is the composition root. It makes all adapters and use
// cases and connects them.
package services

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/techorionai/constellation-platform-go/audit"
	auditpg "github.com/techorionai/constellation-platform-go/audit/postgres"
	"github.com/techorionai/constellation-platform-go/auth/clientcred"
	"github.com/techorionai/constellation-platform-go/auth/jwt"
	"github.com/techorionai/constellation-platform-go/celexpr"
	"github.com/techorionai/constellation-platform-go/clientinfo"
	"github.com/techorionai/constellation-platform-go/clients/identity"
	clientpg "github.com/techorionai/constellation-platform-go/clients/postgres"
	clientvk "github.com/techorionai/constellation-platform-go/clients/valkey"
	"github.com/techorionai/constellation-platform-go/decorators"
	"github.com/techorionai/constellation-platform-go/eventtypes"
	"github.com/techorionai/constellation-platform-go/executor"
	"github.com/techorionai/constellation-platform-go/health"
	healthpg "github.com/techorionai/constellation-platform-go/health/postgres"
	healthvk "github.com/techorionai/constellation-platform-go/health/valkey"
	"github.com/techorionai/constellation-platform-go/manifest"
	"github.com/techorionai/constellation-platform-go/migrate"
	migratepg "github.com/techorionai/constellation-platform-go/migrate/postgres"
	"github.com/techorionai/constellation-platform-go/outbox"
	outboxpg "github.com/techorionai/constellation-platform-go/outbox/postgres"
	"github.com/techorionai/constellation-platform-go/requestid"
	"github.com/techorionai/constellation-platform-go/retention"
	retentionpg "github.com/techorionai/constellation-platform-go/retention/postgres"
	"github.com/techorionai/constellation-platform-go/secrets"
	secretspg "github.com/techorionai/constellation-platform-go/secrets/postgres"
	"github.com/techorionai/constellation-platform-go/streams"
	streamsvk "github.com/techorionai/constellation-platform-go/streams/valkey"
	txpg "github.com/techorionai/constellation-platform-go/transaction/postgres"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/techorionai/constellation-events/api/openapi"
	"github.com/techorionai/constellation-events/internal/adapters/postgres"
	secretsadapter "github.com/techorionai/constellation-events/internal/adapters/secrets"
	vkadapter "github.com/techorionai/constellation-events/internal/adapters/valkey"
	"github.com/techorionai/constellation-events/internal/adapters/webhookhttp"
	"github.com/techorionai/constellation-events/internal/app/commands"
	"github.com/techorionai/constellation-events/internal/app/queries"
	apperrors "github.com/techorionai/constellation-events/internal/common/errors"
	"github.com/techorionai/constellation-events/internal/config"
	"github.com/techorionai/constellation-events/internal/domain"
	httpapi "github.com/techorionai/constellation-events/internal/handlers/http"
	"github.com/techorionai/constellation-events/internal/handlers/selfregister"
	"github.com/techorionai/constellation-events/internal/handlers/worker/lag"
	"github.com/techorionai/constellation-events/migrations"
)

// appName is the app key of the service.
const appName = "events"

// webhookGroup is the name of the consumer group of the fan-out.
const webhookGroup = "webhooks"

// defaultFanOutClaimIdle is the idle time after which the fan-out takes a
// pending message again.
const defaultFanOutClaimIdle = 30 * time.Second

type options struct {
	log         *slog.Logger
	clock       func() time.Time
	meter       metric.MeterProvider
	version     string
	fanoutIdle  time.Duration
	tracer      trace.TracerProvider
	evalHook    func(ctx context.Context, p *celexpr.Program, vars map[string]any) (bool, error)
	evalTimeout time.Duration
}

// Option changes the composition. The options are for tests. Production code
// uses the config.
type Option func(*options)

// WithLogger sets the logger of the service.
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.log = l } }

// WithClock sets the clock of the registration command.
func WithClock(now func() time.Time) Option { return func(o *options) { o.clock = now } }

// WithMeterProvider sets the meter provider of the lag instruments. The default
// is the global provider.
func WithMeterProvider(mp metric.MeterProvider) Option { return func(o *options) { o.meter = mp } }

// WithVersion sets the version for the header User-Agent of the webhook
// requests.
func WithVersion(v string) Option { return func(o *options) { o.version = v } }

// WithFanOutClaimIdle sets the idle time after which the fan-out takes a
// pending message again. It is for tests. The default is 30 seconds.
func WithFanOutClaimIdle(d time.Duration) Option { return func(o *options) { o.fanoutIdle = d } }

// WithTracerProvider sets the tracer provider of the delivery spans. The default
// is the global provider.
func WithTracerProvider(tp trace.TracerProvider) Option { return func(o *options) { o.tracer = tp } }

// WithFilterEval replaces the evaluation of the webhook filters and sets the
// time limit of one evaluation. It is for tests.
func WithFilterEval(timeout time.Duration, f func(ctx context.Context, p *celexpr.Program, vars map[string]any) (bool, error)) Option {
	return func(o *options) { o.evalTimeout, o.evalHook = timeout, f }
}

func newOptions(opts []Option) options {
	o := options{log: slog.Default(), fanoutIdle: defaultFanOutClaimIdle}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// App is a running service.
type App struct {
	cfg    config.Config
	log    *slog.Logger
	db     *clientpg.Client
	kv     *clientvk.Client
	pgChk  *healthpg.Checker
	state  *health.State
	adminL net.Listener
	admin  *http.Server
	pubL   net.Listener
	pub    *http.Server
	verify *jwt.Verifier

	stopPublisher context.CancelFunc
	stopTypes     context.CancelFunc
	publisherWG   sync.WaitGroup

	stopAudit context.CancelFunc
	auditWG   sync.WaitGroup

	gaugeReg metric.Registration

	stopLag context.CancelFunc
	lagWG   sync.WaitGroup
	lag     *lag.Worker

	stopFanout  context.CancelFunc
	fanoutWG    sync.WaitGroup
	stopDeliver context.CancelFunc
	deliverWG   sync.WaitGroup
	sender      *webhookhttp.Sender
	dueReg      metric.Registration

	serveWG   sync.WaitGroup
	closeOnce sync.Once
}

// PublicAddr returns the address of the public listener.
func (a *App) PublicAddr() string { return a.pubL.Addr().String() }

// AdminAddr returns the address of the admin listener.
func (a *App) AdminAddr() string { return a.adminL.Addr().String() }

type funcChecker struct {
	name string
	fn   func() error
}

func (c funcChecker) Name() string                { return c.name }
func (c funcChecker) Check(context.Context) error { return c.fn() }

// errorLevel logs an error that the caller caused at the info level.
func errorLevel(err error) slog.Level {
	if _, ok := apperrors.AsValidationError(err); ok {
		return slog.LevelInfo
	}
	if pe, ok := apperrors.AsProblem(err); ok && pe.Status < http.StatusInternalServerError {
		return slog.LevelInfo
	}
	return slog.LevelError
}

// Start runs the startup order of the service and returns when the public
// server runs. On an error it releases everything that it made. The readiness
// stays 503 until the own manifest is published.
func Start(ctx context.Context, cfg config.Config, opts ...Option) (_ *App, err error) {
	o := newOptions(opts)
	log := o.log
	a := &App{cfg: cfg, log: log}
	defer func() {
		if err != nil {
			a.release(context.WithoutCancel(ctx))
		}
	}()

	// The checks of the embedded files stop the start before any connection.
	scopes, err := httpapi.NewScopeTable(openapi.Spec)
	if err != nil {
		return nil, err
	}
	perms, err := manifest.Load(openapi.Files, openapi.EventsManifestPath)
	if err != nil {
		return nil, fmt.Errorf("own manifest: %w", err)
	}
	ownTypes, err := eventtypes.Load(openapi.Files, openapi.EventsEventTypesPath)
	if err != nil {
		return nil, fmt.Errorf("own event types: %w", err)
	}
	if ownTypes.App != appName {
		return nil, fmt.Errorf("own event types: the app is %q, want %q", ownTypes.App, appName)
	}
	policy, err := cfg.Webhooks.EgressPolicy()
	if err != nil {
		return nil, fmt.Errorf("%sWEBHOOKS__ALLOWED_TARGET_CIDRS: %w", config.Prefix, err)
	}
	rules, err := domain.NewEndpointRules(policy, cfg.Webhooks.AllowInsecureHTTP)
	if err != nil {
		return nil, err
	}
	if cfg.Webhooks.NonDefault() {
		log.Warn("a webhook address setting is not the default",
			"allow_private_targets", cfg.Webhooks.AllowPrivateTargets,
			"allow_insecure_http", cfg.Webhooks.AllowInsecureHTTP,
			"allowed_target_cidrs", cfg.Webhooks.AllowedTargetCIDRs)
	}
	ring, err := secrets.NewKeyRing(cfg.Secrets)
	if err != nil {
		return nil, fmt.Errorf("secrets: %w", err)
	}
	tokens, err := clientcred.New(cfg.Client)
	if err != nil {
		return nil, fmt.Errorf("client credentials: %w", err)
	}
	idc, err := identity.New(cfg.Identity, tokens, []string{"identity:manifest:publish"})
	if err != nil {
		return nil, fmt.Errorf("identity client: %w", err)
	}
	publisher := manifest.NewPublisher(identity.NewManifestRegistry(idc), perms, manifest.WithLogger(log))
	selfReg := selfregister.New(cfg.Client.ID, appName)
	typesPublisher := eventtypes.NewPublisher(selfReg, ownTypes, eventtypes.WithLogger(log))

	// 1. Connect to PostgreSQL and Valkey.
	if a.db, err = clientpg.New(ctx, cfg.Database); err != nil {
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	if a.kv, err = clientvk.New(ctx, cfg.Valkey); err != nil {
		return nil, fmt.Errorf("connect to Valkey: %w", err)
	}
	if a.pgChk, err = healthpg.NewChecker(ctx, a.db.Pool); err != nil {
		return nil, fmt.Errorf("make PostgreSQL checker: %w", err)
	}

	// 2. Start the admin server. /livez is 200. /readyz is 503.
	var migrated atomic.Bool
	a.state = health.NewState(
		a.pgChk,
		healthvk.NewChecker(a.kv.Raw),
		funcChecker{"migrations", func() error {
			if !migrated.Load() {
				return errors.New("migrations are not done")
			}
			return nil
		}},
		publisher.Checker(),
		typesPublisher.Checker(),
	)
	if a.adminL, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Admin.Addr); err != nil {
		return nil, fmt.Errorf("listen on the admin address: %w", err)
	}
	a.admin = &http.Server{
		Handler:           health.NewHandler(a.state, cfg.Admin),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	a.serve(a.admin, a.adminL, "admin")

	// 3. Run the migrations with the advisory lock.
	if err := RunMigrations(ctx, a.db); err != nil {
		return nil, err
	}
	migrated.Store(true)

	// 4. Register the lag instruments and start the lag worker. It reads the
	// registrations table, thus it starts after the migrations.
	repo := postgres.New(a.db.Pool)
	if err := a.startLag(ctx, repo, o); err != nil {
		return nil, err
	}

	// 4b. Start the relays and the retention jobs of the audit outbox, the audit
	// stream, the event outbox, and the event stream. They read the outbox
	// tables, thus they start after the migrations.
	auditRelay, eventsRelay, err := a.startRelays(ctx, o)
	if err != nil {
		return nil, err
	}
	notify := func() {
		auditRelay.Notify()
		eventsRelay.Notify()
	}

	// 5. Publish the own manifest in the background. A producer gets a token
	// for the audience events only after this publish.
	pubCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	a.stopPublisher = stop
	a.publisherWG.Add(1)
	go func() {
		defer a.publisherWG.Done()
		if err := publisher.Run(pubCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("the own manifest is not published", "error", err)
		}
	}()

	// 6. Make the use cases and start the public server.
	writer, err := audit.New(auditpg.NewInserter(), audit.Config{App: "events", ClientID: cfg.Client.ID})
	if err != nil {
		return nil, fmt.Errorf("make the audit writer: %w", err)
	}
	limiter := commands.NewRefusedLimiter(cfg.Audit.RefusedLimitPerMinute, nil)
	register, err := commands.NewRegisterEventTypes(commands.Deps{
		Repo: repo, Tx: txpg.NewTransactor(a.db.Pool), Writer: writer,
		Limiter: limiter,
		Notify:  notify, Log: log, Now: o.clock,
	})
	if err != nil {
		return nil, err
	}
	eventWriter, err := outboxpg.NewWriter(a.db.Pool, outbox.Config{App: appName, Types: ownTypes.Types()})
	if err != nil {
		return nil, fmt.Errorf("make the event writer: %w", err)
	}
	endpointRepo := postgres.NewWebhookEndpoints(a.db.Pool)
	deliveryRepo := postgres.NewWebhookDeliveries(a.db.Pool)
	secretStore := secretsadapter.New(secrets.NewService(ring, secretspg.NewRepository(a.db.Pool)))
	endpoints, err := commands.NewWebhookEndpoints(commands.WebhookEndpointsDeps{
		Repo: endpointRepo, Secrets: secretStore, Deliveries: deliveryRepo,
		Tx: txpg.NewTransactor(a.db.Pool), Writer: writer, Events: eventWriter, Rules: rules,
		Limiter: limiter, MaxEndpoints: cfg.Webhooks.MaxEndpoints, SecretGrace: cfg.Webhooks.SecretGrace,
		Notify: notify, Log: log, Now: o.clock,
	})
	if err != nil {
		return nil, err
	}
	selfReg.Set(register)
	// 5b. Register the own event types in the own catalog. The use case is set
	// first, so the first attempt can succeed.
	typesCtx, stopTypes := context.WithCancel(context.WithoutCancel(ctx))
	a.stopTypes = stopTypes
	a.publisherWG.Add(1)
	go func() {
		defer a.publisherWG.Done()
		if err := typesPublisher.Run(typesCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("the own event types are not registered", "error", err)
		}
	}()

	if err := a.startWebhookGauge(endpointRepo, o); err != nil {
		return nil, err
	}
	replay, err := commands.NewReplay(commands.ReplayDeps{
		Repo: deliveryRepo, Endpoints: endpointRepo, Tx: txpg.NewTransactor(a.db.Pool), Writer: writer,
		Limiter: limiter, Notify: notify, Log: log, Now: o.clock,
	})
	if err != nil {
		return nil, err
	}
	if err := a.startWebhookWorkers(ctx, o, workerDeps{
		repo: repo, deliveries: deliveryRepo, secrets: secretStore, writer: writer, events: eventWriter,
		policy: policy, notify: notify,
	}); err != nil {
		return nil, err
	}
	proxies, err := cfg.HTTP.TrustedProxyPrefixes()
	if err != nil {
		return nil, fmt.Errorf("%sHTTP__TRUSTED_PROXIES: %w", config.Prefix, err)
	}
	if a.verify, err = jwt.New(cfg.Auth.JWT()); err != nil {
		return nil, fmt.Errorf("make the token verifier: %w", err)
	}
	a.verify.Start(context.WithoutCancel(ctx))
	observe := []decorators.Option{decorators.WithLogger(log), decorators.WithErrorLevel(errorLevel)}
	api := httpapi.New(httpapi.Deps{
		Register: decorators.ApplyTracing(decorators.ApplyLogging(register, "RegisterEventTypes", observe...), "RegisterEventTypes"),
		ListEventTypes: decorators.ApplyTracing(decorators.ApplyLogging(
			queries.NewListEventTypes(repo), "ListEventTypes", observe...), "ListEventTypes"),
		GetEventType: decorators.ApplyTracing(decorators.ApplyLogging(
			queries.NewGetEventType(repo), "GetEventType", observe...), "GetEventType"),
		ListRegistrations: decorators.ApplyTracing(decorators.ApplyLogging(
			queries.NewListRegistrations(repo), "ListRegistrations", observe...), "ListRegistrations"),
		GetRegistration: decorators.ApplyTracing(decorators.ApplyLogging(
			queries.NewGetRegistration(repo), "GetRegistration", observe...), "GetRegistration"),
		CreateEndpoint:      wrap(endpoints.Create(), "CreateWebhookEndpoint", observe),
		UpdateEndpoint:      wrap(endpoints.Update(), "UpdateWebhookEndpoint", observe),
		DeleteEndpoint:      wrap(endpoints.Delete(), "DeleteWebhookEndpoint", observe),
		EnableEndpoint:      wrap(endpoints.Enable(), "EnableWebhookEndpoint", observe),
		DisableEndpoint:     wrap(endpoints.Disable(), "DisableWebhookEndpoint", observe),
		RotateEndpoint:      wrap(endpoints.RotateSecret(), "RotateWebhookEndpointSecret", observe),
		GetEndpoint:         wrap(queries.NewGetWebhookEndpoint(endpointRepo), "GetWebhookEndpoint", observe),
		ListEndpoints:       wrap(queries.NewListWebhookEndpoints(endpointRepo), "ListWebhookEndpoints", observe),
		ListDeliveries:      wrap(queries.NewListWebhookDeliveries(deliveryRepo, endpointRepo), "ListWebhookDeliveries", observe),
		GetDelivery:         wrap(queries.NewGetWebhookDelivery(deliveryRepo, endpointRepo), "GetWebhookDelivery", observe),
		ReplayDelivery:      wrap(replay.One(), "ReplayWebhookDelivery", observe),
		ReplayRange:         wrap(replay.Range(), "ReplayWebhookDeliveryRange", observe),
		AuditDeniedReplay:   replay.AuditDenied,
		MaxBodyBytes:        cfg.MaxBodyBytes,
		Verifier:            a.verify,
		Scopes:              scopes,
		Log:                 log,
		AuditDenied:         register.AuditDenied,
		AuditDeniedEndpoint: endpoints.AuditDenied,
	})
	handler := otelhttp.NewHandler(
		requestid.Middleware()(clientinfo.Middleware(clientinfo.Config{TrustedProxies: proxies})(api.Handler())), "events")
	if a.pubL, err = (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.HTTP.Addr); err != nil {
		return nil, fmt.Errorf("listen on the public address: %w", err)
	}
	a.pub = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	a.serve(a.pub, a.pubL, "public")
	a.state.MarkStarted()
	return a, nil
}

func (a *App) serve(srv *http.Server, l net.Listener, name string) {
	a.serveWG.Add(1)
	go func() {
		defer a.serveWG.Done()
		if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			a.log.Error("server stopped", "server", name, "error", err)
		}
	}()
}

// Shutdown stops the service in the order of the platform-go guide: drain the
// admin server, stop the public server, stop the publisher, close the
// clients, and stop the admin server last.
func (a *App) Shutdown(ctx context.Context) error {
	var errs []error
	if a.state != nil {
		a.state.MarkDraining()
		t := time.NewTimer(a.cfg.Admin.DrainDelay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
	}
	if a.pub != nil {
		errs = append(errs, a.pub.Shutdown(ctx))
	}
	a.release(ctx)
	return errors.Join(errs...)
}

// release stops everything that Start made. It is safe to call it more than
// one time.
func (a *App) release(ctx context.Context) {
	a.closeOnce.Do(func() {
		if a.pub != nil {
			_ = a.pub.Close()
		}
		if a.stopTypes != nil {
			a.stopTypes()
		}
		// The fan-out stops first, then the delivery worker. The worker cancels
		// the open sends and gives their leases back before the clients close.
		if a.stopFanout != nil {
			a.stopFanout()
			a.fanoutWG.Wait()
		}
		if a.stopDeliver != nil {
			a.stopDeliver()
			a.deliverWG.Wait()
		}
		if a.sender != nil {
			a.sender.Close()
		}
		if a.dueReg != nil {
			_ = a.dueReg.Unregister()
		}
		if a.stopPublisher != nil {
			a.stopPublisher()
			a.publisherWG.Wait()
		}
		if a.gaugeReg != nil {
			_ = a.gaugeReg.Unregister()
		}
		if a.stopAudit != nil {
			a.stopAudit()
			a.auditWG.Wait()
		}
		if a.stopLag != nil {
			// The cancel ends the calls of the worker. Wait for the worker, so
			// that the clients close after the last call.
			a.stopLag()
			a.lagWG.Wait()
		}
		if a.lag != nil {
			_ = a.lag.Close()
		}
		if a.verify != nil {
			a.verify.Close()
		}
		if a.pgChk != nil {
			a.pgChk.Close()
		}
		if a.kv != nil {
			a.kv.Close()
		}
		if a.db != nil {
			a.db.Close()
		}
		if a.admin != nil {
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = a.admin.Shutdown(sctx)
			cancel()
		}
		if a.adminL != nil {
			_ = a.adminL.Close()
		}
		if a.pubL != nil {
			_ = a.pubL.Close()
		}
		a.serveWG.Wait()
	})
}

// RunMigrations runs the migrations of the service with the advisory lock.
func RunMigrations(ctx context.Context, db *clientpg.Client) error {
	auditMigrator, err := migratepg.NewMigrator(db.Pool, auditpg.Migrations(),
		migratepg.MigratorOptions{MigrationsTable: auditpg.MigrationsTable})
	if err != nil {
		return fmt.Errorf("make the audit outbox migrator: %w", err)
	}
	if _, err := migrate.Run(ctx, migratepg.NewLocker(db.Pool, auditpg.MigrationsTable), auditMigrator,
		migrate.Options{Name: auditpg.MigrationsTable}); err != nil {
		return fmt.Errorf("run the audit outbox migrations: %w", err)
	}
	if err := runSet(ctx, db, outboxpg.Migrations(), outboxpg.MigrationsTable, "event outbox"); err != nil {
		return err
	}
	if err := runSet(ctx, db, secretspg.Migrations(), secretspg.MigrationsTable, "secrets"); err != nil {
		return err
	}
	migrator, err := migratepg.NewMigrator(db.Pool, migrations.Files, migratepg.MigratorOptions{})
	if err != nil {
		return fmt.Errorf("make the migrator: %w", err)
	}
	if _, err := migrate.Run(ctx, migratepg.NewLocker(db.Pool, ""), migrator, migrate.Options{}); err != nil {
		return fmt.Errorf("run the migrations: %w", err)
	}
	return nil
}

// startLag registers the lag instruments and starts the lag worker in a
// goroutine.
func (a *App) startLag(ctx context.Context, repo *postgres.Registrations, o options) error {
	mp := o.meter
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	collect := queries.NewCollectConsumerLag(repo, vkadapter.NewStreams(a.kv.Raw))
	observe := []decorators.Option{decorators.WithLogger(a.log)}
	w, err := lag.New(lag.Config{
		Collect:  decorators.ApplyTracing(decorators.ApplyLogging(collect, "CollectConsumerLag", observe...), "CollectConsumerLag"),
		Interval: a.cfg.Lag.Interval,
		Meter:    mp.Meter("events"),
		Log:      a.log,
	})
	if err != nil {
		return fmt.Errorf("make the lag worker: %w", err)
	}
	a.lag = w
	lagCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	a.stopLag = stop
	a.lagWG.Add(1)
	go func() {
		defer a.lagWG.Done()
		w.Run(lagCtx)
	}()
	return nil
}

// runSet runs one set of migrations of a platform-go package with its own
// table.
func runSet(ctx context.Context, db *clientpg.Client, files fs.FS, table, name string) error {
	m, err := migratepg.NewMigrator(db.Pool, files, migratepg.MigratorOptions{MigrationsTable: table})
	if err != nil {
		return fmt.Errorf("make the %s migrator: %w", name, err)
	}
	if _, err := migrate.Run(ctx, migratepg.NewLocker(db.Pool, table), m, migrate.Options{Name: table}); err != nil {
		return fmt.Errorf("run the %s migrations: %w", name, err)
	}
	return nil
}

// wrap adds the tracing and the logging decorators to a use case.
func wrap[P, R any](e executor.ExecutorWithReturn[P, R], name string, opts []decorators.Option) executor.ExecutorWithReturn[P, R] {
	return decorators.ApplyTracing(decorators.ApplyLogging(e, name, opts...), name)
}

// startRelays starts the audit relay, the event relay, and the retention jobs
// of the two outboxes and the two streams. It returns the relays, so that a
// commit can tell them about a new row.
func (a *App) startRelays(ctx context.Context, _ options) (auditRelay, eventsRelay *outbox.Relay, err error) {
	auditStore, err := outboxpg.NewStoreFor(a.db.Pool, auditpg.Table)
	if err != nil {
		return nil, nil, fmt.Errorf("make the audit outbox store: %w", err)
	}
	auditRelay, err = outbox.NewRelay(auditStore, streamsvk.NewPublisher(a.kv.Raw, appName, streamsvk.WithFamily(streams.Audit)),
		outbox.RelayOptions{Name: "audit", Logger: a.log})
	if err != nil {
		return nil, nil, fmt.Errorf("make the audit relay: %w", err)
	}
	eventsRelay, err = outbox.NewRelay(outboxpg.NewStore(a.db.Pool), streamsvk.NewPublisher(a.kv.Raw, appName),
		outbox.RelayOptions{Name: "events", Logger: a.log})
	if err != nil {
		return nil, nil, fmt.Errorf("make the event relay: %w", err)
	}
	auditPurger, err := retentionpg.NewTablePurger(a.db.Pool, retentionpg.TableSpec{Table: auditpg.Table, TimeColumn: "published_at"})
	if err != nil {
		return nil, nil, fmt.Errorf("make the audit outbox purger: %w", err)
	}
	outboxPurger, err := retentionpg.NewTablePurger(a.db.Pool, retentionpg.TableSpec{Table: outboxpg.Table, TimeColumn: "published_at"})
	if err != nil {
		return nil, nil, fmt.Errorf("make the event outbox purger: %w", err)
	}
	messagePurger, err := retentionpg.NewTablePurger(a.db.Pool, retentionpg.TableSpec{Table: "webhook_messages", TimeColumn: "received_at"})
	if err != nil {
		return nil, nil, fmt.Errorf("make the webhook message purger: %w", err)
	}
	locker, err := retentionpg.NewLocker(a.db.Pool)
	if err != nil {
		return nil, nil, fmt.Errorf("make the retention locker: %w", err)
	}
	r := a.cfg.Retention
	runner, err := retention.NewRunner(locker, []retention.Job{
		{Name: "audit_outbox", Config: r.AuditOutbox, DefaultPeriod: config.DefaultRetentionPeriod, Purger: auditPurger},
		{
			Name: "audit_stream", Config: r.AuditStream, DefaultPeriod: config.DefaultRetentionPeriod,
			Purger: streamsvk.NewTrimPurger(a.kv.Raw, appName, streamsvk.WithFamily(streams.Audit)),
		},
		{Name: "outbox", Config: r.Outbox, DefaultPeriod: config.DefaultEventRetentionPeriod, Purger: outboxPurger},
		{
			Name: "event_stream", Config: r.EventStream, DefaultPeriod: config.DefaultEventRetentionPeriod,
			Purger: streamsvk.NewTrimPurger(a.kv.Raw, appName),
		},
		{
			Name: "webhook_messages", Config: r.WebhookMessages, DefaultPeriod: config.DefaultWebhookMessageRetentionPeriod,
			Purger: messagePurger,
		},
	}, retention.RunnerOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("make the retention runner: %w", err)
	}
	bgCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	a.stopAudit = stop
	a.auditWG.Add(3)
	go func() {
		defer a.auditWG.Done()
		_ = auditRelay.Run(bgCtx)
	}()
	go func() {
		defer a.auditWG.Done()
		_ = eventsRelay.Run(bgCtx)
	}()
	go func() {
		defer a.auditWG.Done()
		_ = runner.Run(bgCtx)
	}()
	return auditRelay, eventsRelay, nil
}

// startWebhookGauge registers the gauge of the number of endpoints for each
// state. The callback reads the count from the store at each collection.
func (a *App) startWebhookGauge(repo *postgres.WebhookEndpoints, o options) error {
	mp := o.meter
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meter := mp.Meter(appName)
	g, err := meter.Int64ObservableGauge("constellation.events.webhook.endpoints",
		metric.WithUnit("{endpoint}"), metric.WithDescription("Number of webhook endpoints, by state."))
	if err != nil {
		return fmt.Errorf("make the endpoint gauge: %w", err)
	}
	reg, err := meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		enabled, disabled, err := repo.CountByState(ctx)
		if err != nil {
			// A failed count gives no observation. The error must not stop the
			// collection of the other instruments.
			a.log.WarnContext(ctx, "the count of the webhook endpoints failed", "error_type", fmt.Sprintf("%T", err))
			return nil
		}
		obs.ObserveInt64(g, int64(enabled), metric.WithAttributes(attribute.String("state", "enabled")))
		obs.ObserveInt64(g, int64(disabled), metric.WithAttributes(attribute.String("state", "disabled")))
		return nil
	}, g)
	if err != nil {
		return fmt.Errorf("register the endpoint gauge: %w", err)
	}
	a.gaugeReg = reg
	return nil
}
