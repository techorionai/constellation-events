# Architecture

The events service keeps the central event catalog of the platform. Each service registers its event types and their JSON Schemas at start. Agents, TechOrion AI, and admins read the catalog through the API. Events do not go through this service. They go through the outbox and the Valkey streams. The service also keeps the webhook endpoints of the platform. See section 9 of `VISION.md` in the planner repository.

## Layout

The code follows the hexagonal architecture guide of the planner repository.

| Folder | Content |
| ------ | ------- |
| `cmd/events/` | `main.go` (`serve`), `healthcheck.go`, and `secrets.go` (`rewrap-secrets`). |
| `api/openapi/` | Copy of the OpenAPI file, the permission manifest, and the event type registration of the service from `constellation-contracts`. `CONTRACTS_VERSION` gives the release tag. |
| `internal/domain/` | The rules of a registration, the JSON Schema check, the canonical hash, the rules of a webhook endpoint (URL, event types, CEL filter), and the CEL environment. It imports the standard library, the JSON Schema library, and the `egress` and `celexpr` packages of platform-go. |
| `internal/ports/registrations/` | The port of the catalog store. It has the method `ListApps` for the lag collector. |
| `internal/ports/streams/` | The port of the event streams: the groups of a stream and the lag of a group. |
| `internal/ports/webhookendpoints/` | The port of the endpoint store and of the store of the signing secrets. |
| `internal/adapters/postgres/` | The PostgreSQL adapters of the registrations port and of the endpoint port. |
| `internal/adapters/secrets/` | The adapter of the secrets port on `secrets.Service` of platform-go (envelope encryption). |
| `internal/adapters/valkey/` | The Valkey adapter of the streams port. It uses `streams/valkey` of platform-go. |
| `internal/app/commands/` | The use case `RegisterEventTypes` and the use cases of the endpoints: create, update, delete, enable, disable, and rotate the secret. |
| `internal/app/queries/` | The read use cases (catalog and endpoints), the page builder, and the query `CollectConsumerLag`. |
| `internal/handlers/worker/lag/` | The lag worker: the timer, the snapshot, the instruments, and the logs. |
| `internal/handlers/http/` | The HTTP handlers, the scope table, the register body decode, the page tokens, the no-store headers, and the `denied` step of the endpoint routes. |
| `internal/handlers/http/gen/` | The generated server code. |
| `internal/handlers/selfregister/` | The in-process registry that registers the own event types in the own catalog. |
| `internal/services/` | The composition root: startup, shutdown, readiness. |
| `internal/config/` | The configuration. |
| `migrations/` | The SQL migrations. |
| `resources/test/` | The test helpers (including the mocks of the ports) and the lint and image tests. |

The depguard rules of `.golangci.yml` check the layers. The lint test in `resources/test/lint` tests the rules.

## Routes

| Route | Operation | Scope |
| ----- | --------- | ----- |
| `PUT /v1/event-type-registrations/{app}` | `EventTypeRegistrations_register` | `events:event_type:register` |
| `GET /v1/event-type-registrations` | `EventTypeRegistrations_list` | `events:catalog:read` |
| `GET /v1/event-type-registrations/{app}` | `EventTypeRegistrations_get` | `events:catalog:read` |
| `GET /v1/event-types` | `EventTypes_list` | `events:catalog:read` |
| `GET /v1/event-types/{type}` | `EventTypes_get` | `events:catalog:read` |
| `POST /v1/webhook-endpoints` | `WebhookEndpoints_create` | `events:webhook_endpoint:write` |
| `GET /v1/webhook-endpoints` | `WebhookEndpoints_list` | `events:webhook_endpoint:read` |
| `GET /v1/webhook-endpoints/{id}` | `WebhookEndpoints_get` | `events:webhook_endpoint:read` |
| `PATCH /v1/webhook-endpoints/{id}` | `WebhookEndpoints_update` | `events:webhook_endpoint:write` |
| `DELETE /v1/webhook-endpoints/{id}` | `WebhookEndpoints_delete` | `events:webhook_endpoint:write` |
| `POST /v1/webhook-endpoints/{id}/enable` | `WebhookEndpoints_enable` | `events:webhook_endpoint:write` |
| `POST /v1/webhook-endpoints/{id}/disable` | `WebhookEndpoints_disable` | `events:webhook_endpoint:write` |
| `POST /v1/webhook-endpoints/{id}/rotate-secret` | `WebhookEndpoints_rotateSecret` | `events:webhook_endpoint:write` |
| `GET /v1/webhook-endpoints/{id}/deliveries` and 3 more delivery routes | `WebhookDeliveries_*` | `events:webhook_delivery:read` or `events:webhook_delivery:replay` |

The 4 delivery routes give 501 `not_implemented` in this version. The delivery is `techorionai/constellation-events#10`. See `webhooks.md` for the endpoint resource.

The scope table reads the `x-required-scopes` value of each operation from the embedded OpenAPI file. A `/v1` route with no entry gives 500 (fail closed).

Each response of the 8 endpoint operations, also each error, has `Cache-Control: no-store` and `Pragma: no-cache`. A middleware in front of the router sets them, so the 401, the 403, the 500, and the 400 of the parameter parse have them too.

The service accepts JWT access tokens with the single audience `events`. It does not accept personal API tokens.

## Startup order

1. Load the config. Set up telemetry with the service name `events`.
2. Connect PostgreSQL and Valkey. Start the admin server. `/readyz` is 503.
3. Run the migrations with the advisory lock. The sets of platform-go run before the migrations of the service, each with its own migrations table: the audit outbox (`platform_audit_outbox_schema_migrations`), the event outbox (`platform_outbox_schema_migrations`), and the secrets store (`platform_secrets_schema_migrations`).
4. Register the lag instruments and start the lag worker in a goroutine. It starts after the migrations, because it reads the `registrations` table.
5. Start the audit relay, the event relay, and the retention runner in goroutines. They read the outbox tables, so they start after the migrations.
6. Start the publisher of the own permission manifest. The checker of the publisher is part of the readiness.
7. Make the use cases. Set the registration use case in the in-process registry, and start the publisher of the own event types. The checker of this publisher is part of the readiness. The events service does not call itself over HTTP. The registration has the same rules and the same audit entry as the registration of another app.
8. Start the public server with the `clientinfo` middleware. Mark the service as started. `/readyz` is 200 when all checks pass.

Shutdown: drain the admin server, stop the public server, stop the publishers, stop the relays and the retention runner, stop the lag worker (cancel its context and wait at most 5 s), unregister the instruments, close the clients, stop the admin server.

Identity gives a token for the audience `events` only after it has the manifest of the events service. A producer thus waits for the first publish of the manifest.

## Data model

| Table | Columns |
| ----- | ------- |
| `registrations` | `app` (key), `source`, `version`, `hash`, `registered_at`, `registered_by` |
| `event_types` | `type` (key), `app`, `description`, `data_schema` (jsonb), `deprecated`, `created_at`, `updated_at`, `removed_at` |
| `webhook_endpoints` | `id` (uuid), `url`, `description`, `event_types` (text array with a GIN index), `filter`, `enabled`, `disabled_reason`, `disabled_at`, `failing_since`, `secret_rotated_at`, `previous_secret_expires_at`, `revision`, `created_at`, `created_by`, `updated_at` |

A registration runs in one transaction. The transaction locks the row of the app. Registrations of one app run one after the other. A create of an endpoint counts the endpoints and inserts the row under an advisory lock, so the maximum holds for parallel requests. The service has no consumer group. The lag worker only reads the streams. See `consumer-lag.md`.

The signing secrets are not in `webhook_endpoints`. The secrets store of platform-go keeps them in the table `platform_secrets` with envelope encryption. The names are `webhooks/<endpoint id>/current` and `webhooks/<endpoint id>/previous`. The name binds the ciphertext to the endpoint.

## Audit and events

The service has two outboxes: the audit outbox (table `platform_audit_outbox`) and the event outbox (table `platform_outbox`). The event outbox holds the events `events.webhook_endpoint.*`.

- A `transaction.Transactor` of `platform-go` starts the transaction. The repository methods join the transaction in the context. `Registrations.Register` returns the names of the added, removed, and modified types from the same statements that change the catalog.
- The audit writer and the event writer add their rows in the same transaction. The `AfterCommit` hook calls `Notify` of the two relays.
- The audit relay copies the rows of the audit outbox to the Valkey stream `audit.stream:events`. Only the audit service reads it. The Valkey user of the events service needs the audit producer selectors of `platform-go`. The event relay copies the rows of the event outbox to `events.stream:events`.
- The retention runner has four jobs: `audit_outbox` and `audit_stream` (default period 7 days), and `outbox` and `event_stream` (default period 3 days).
- The `denied` step of the HTTP server runs between the token check and `auth.RequireScopes`. It runs for the registration route and for the 6 write routes of the endpoints. It compares the scopes of the principal with the scopes of the route. When a scope is missing, it writes the entry and then lets `RequireScopes` send the 403. The write does not depend on the cancel of the request. A 403 on a read route writes no entry.
- A 422 of a create or an update of an endpoint writes one `invalid` entry with the action, the error code, and the field pointers. The entry has no value of the request.
- A limiter in the process limits the entries of refused requests for each principal. The registration and the endpoint operations share it.
- The audit details of an endpoint have the endpoint ID, the names of the changed fields, the event types, and the URL without user info, query, and fragment. The event data has no URL.

See `event-catalog.md` for the content of the entries and the events.

## Telemetry

- A span for each request (`otelhttp`) and for each use case.
- The metric `constellation.events.registration` counts the registrations by the attribute `outcome`: `changed`, `unchanged`, `invalid`, or `error`.
- The gauge `constellation.events.webhook.endpoints` (unit `{endpoint}`, attribute `state` is `enabled` or `disabled`) counts the endpoints. The count runs at each collection. A failed count gives no observation.
- The metric `constellation.events.audit.refused_dropped` counts the entries of refused requests that the limit of each principal dropped. The relays and the retention runner use the metrics of `platform-go`: `constellation.outbox.lag` with `outbox=audit` or `outbox=events`, and `retention.*`.
- The logs and the spans have no JSON Schema, no description, and no text of the schema compiler. The logs, the spans, and the metrics have no signing secret, no URL query, and no filter text.
- The metrics of the lag worker: `constellation.events.consumer.lag`, `constellation.events.lag.collected`, `constellation.events.lag.groups`, and `constellation.events.lag.errors`. See `consumer-lag.md`. A lag error has no effect on `/readyz`.
