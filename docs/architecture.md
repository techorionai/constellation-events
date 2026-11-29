# Architecture

The events service keeps the central event catalog of the platform. Each service registers its event types and their JSON Schemas at start. Agents, TechOrion AI, and admins read the catalog through the API. Events do not go through this service. They go through the outbox and the Valkey streams. The service also keeps the webhook endpoints of the platform. See section 9 of `VISION.md` in the planner repository.

## Layout

The code follows the hexagonal architecture guide of the planner repository.

| Folder | Content |
| ------ | ------- |
| `cmd/events/` | `main.go` (`serve`), `healthcheck.go`, and `secrets.go` (`rewrap-secrets`). |
| `api/openapi/` | Copy of the OpenAPI file, the permission manifest, and the event type registration of the service from `constellation-contracts`. `CONTRACTS_VERSION` gives the release tag. |
| `internal/domain/` | The rules of a registration, the JSON Schema check, the canonical hash, the rules of a webhook endpoint (URL, event types, CEL filter), the CEL environment, and the rules of a delivery (statuses, retries, age, and the automatic disable). It imports the standard library, the JSON Schema library, and the `egress`, `celexpr`, and `webhook` packages of platform-go. |
| `internal/ports/registrations/` | The port of the catalog store. It has the method `ListApps` for the lag collector. |
| `internal/ports/streams/` | The port of the event streams: the groups of a stream and the lag of a group. |
| `internal/ports/webhookendpoints/` | The port of the endpoint store and of the store of the signing secrets. |
| `internal/ports/webhookdeliveries/` | The port of the store of the messages, the deliveries, and the attempts. |
| `internal/ports/webhooksender/` | The port that sends one signed request. |
| `internal/adapters/postgres/` | The PostgreSQL adapters of the registrations port, the endpoint port, and the delivery port. |
| `internal/adapters/webhookhttp/` | The sender: it signs the request and uses the `egress` client of platform-go. |
| `internal/adapters/secrets/` | The adapter of the secrets port on `secrets.Service` of platform-go (envelope encryption). |
| `internal/adapters/valkey/` | The Valkey adapter of the streams port. It uses `streams/valkey` of platform-go. |
| `internal/app/commands/` | The use case `RegisterEventTypes` the use cases of the endpoints (create, update, delete, enable, disable, and rotate the secret), the fan-out, the delivery, and the replay. |
| `internal/app/queries/` | The read use cases (catalog, endpoints, and deliveries), the page builder, and the query `CollectConsumerLag`. |
| `internal/handlers/worker/lag/` | The lag worker: the timer, the snapshot, the instruments, and the logs. |
| `internal/handlers/worker/fanout/` | The manager that runs one stream consumer for each registered app. |
| `internal/handlers/worker/delivery/` | The worker that claims due deliveries and sends them. |
| `internal/handlers/http/` | The HTTP handlers, the scope table, the register body decode, the page tokens, the no-store headers, and the `denied` step of the endpoint routes and the replay routes. |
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
| `GET /v1/webhook-endpoints/{id}/deliveries` | `WebhookDeliveries_list` | `events:webhook_delivery:read` |
| `GET /v1/webhook-endpoints/{id}/deliveries/{deliveryId}` | `WebhookDeliveries_get` | `events:webhook_delivery:read` |
| `POST /v1/webhook-endpoints/{id}/deliveries/{deliveryId}/replay` | `WebhookDeliveries_replay` | `events:webhook_delivery:replay` |
| `POST /v1/webhook-endpoints/{id}/deliveries/replay` | `WebhookDeliveries_replayRange` | `events:webhook_delivery:replay` |

See `webhooks.md` for the endpoint resource and the delivery.

The scope table reads the `x-required-scopes` value of each operation from the embedded OpenAPI file. A `/v1` route with no entry gives 500 (fail closed).

Each response of the 8 endpoint operations and of the 4 delivery operations, also each error, has `Cache-Control: no-store` and `Pragma: no-cache`. A middleware in front of the router sets them, so the 401, the 403, the 500, and the 400 of the parameter parse have them too.

The service accepts JWT access tokens with the single audience `events`. It does not accept personal API tokens.

## Startup order

1. Load the config. Set up telemetry with the service name `events`.
2. Connect PostgreSQL and Valkey. Start the admin server. `/readyz` is 503.
3. Run the migrations with the advisory lock. The sets of platform-go run before the migrations of the service, each with its own migrations table: the audit outbox (`platform_audit_outbox_schema_migrations`), the event outbox (`platform_outbox_schema_migrations`), and the secrets store (`platform_secrets_schema_migrations`).
4. Register the lag instruments and start the lag worker in a goroutine. It starts after the migrations, because it reads the `registrations` table.
5. Start the audit relay, the event relay, and the retention runner in goroutines. They read the outbox tables, so they start after the migrations.
6. Start the publisher of the own permission manifest. The checker of the publisher is part of the readiness.
7. Make the use cases. Set the registration use case in the in-process registry, and start the publisher of the own event types. The checker of this publisher is part of the readiness. The events service does not call itself over HTTP. The registration has the same rules and the same audit entry as the registration of another app.
8. Start the fan-out manager and the delivery worker in goroutines. The manager reads the registered apps and runs one consumer for each app. The worker claims due deliveries and sends them.
9. Start the public server with the `clientinfo` middleware. Mark the service as started. `/readyz` is 200 when all checks pass.

Shutdown: drain the admin server, stop the public server, stop the publishers, stop the fan-out manager and its consumers, stop the delivery worker (cancel the open sends, give their leases back, and wait at most the attempt time-out), stop the relays and the retention runner, stop the lag worker (cancel its context and wait at most 5 s), unregister the instruments, close the clients, stop the admin server.

Identity gives a token for the audience `events` only after it has the manifest of the events service. A producer thus waits for the first publish of the manifest.

## Data model

| Table | Columns |
| ----- | ------- |
| `registrations` | `app` (key), `source`, `version`, `hash`, `registered_at`, `registered_by` |
| `event_types` | `type` (key), `app`, `description`, `data_schema` (jsonb), `deprecated`, `created_at`, `updated_at`, `removed_at` |
| `webhook_endpoints` | `id` (uuid), `url`, `description`, `event_types` (text array with a GIN index), `filter`, `enabled`, `disabled_reason`, `disabled_at`, `failing_since`, `secret_rotated_at`, `previous_secret_expires_at`, `revision`, `created_at`, `created_by`, `updated_at` |

| `webhook_messages` | `id` (uuid), `event_source`, `event_id` (unique together), `event_type`, `event_time`, `payload` (jsonb), `received_at` |
| `webhook_deliveries` | `id`, `endpoint_id` and `message_id` (unique together, both `ON DELETE CASCADE`), `status`, `attempt_count`, `window_attempts`, `replay_pending`, `window_started_at`, `next_attempt_at`, `lease_until`, `last_status_code`, `last_error_kind`, `created_at`, `updated_at`, `completed_at` |
| `webhook_attempts` | `delivery_id` and `number` (key, `ON DELETE CASCADE`), `started_at`, `duration_ms`, `status_code`, `error_kind`, `trigger` |

The tables of the deliveries have no response body and no header of the receiver. The retention job `webhook_messages` deletes old messages, and the cascade deletes the rest.

A registration runs in one transaction. The transaction locks the row of the app. Registrations of one app run one after the other. A create of an endpoint counts the endpoints and inserts the row under an advisory lock, so the maximum holds for parallel requests. The fan-out has the consumer group `events.webhooks` on each stream. The lag worker reads the streams. See `consumer-lag.md`.

### Fan-out and delivery worker

- The fan-out manager (`internal/handlers/worker/fanout`) reads `ListApps` at start and each `EVENTS_WEBHOOKS__DISCOVERY_INTERVAL`. For each app it runs one stream consumer with the group `events.webhooks`, the start ID `0`, and `NeverDrop`. The handler (`internal/app/commands/fanout.go`) is idempotent by the `source` and the `id` of the event.
- Compiled filters stay in a cache with the key (endpoint ID, revision), a maximum of 1000 programs. Each evaluation has a time limit of 100 ms and the cost limit of `celexpr`.
- The delivery worker (`internal/handlers/worker/delivery`) polls each `EVENTS_WEBHOOKS__POLL_INTERVAL`. In one transaction it locks the rows of the enabled endpoints that have due deliveries (`FOR NO KEY UPDATE SKIP LOCKED`), counts the sends with a valid lease for each endpoint, and claims due deliveries up to `EVENTS_WEBHOOKS__ENDPOINT_CONCURRENCY` (`FOR UPDATE SKIP LOCKED`). The claim sets `sending`, adds 1 to `attempt_count`, and sets a lease. It sends after the commit, with no open transaction. A delivery with an old lease is due again.
- A result write changes the delivery only if its status is `sending` and its `attempt_count` is the count of the claim. A late result writes the attempt row only.
- A disable (`failing`, `gone`, or by an admin) changes the endpoint row only if it is enabled. Only then it sets the open deliveries to `dead` and writes the entry and the event. A replay locks the endpoint row with `FOR SHARE`, so a replay and a disable do not overlap.
- The sender (`internal/adapters/webhookhttp`) signs the request and uses the `egress` client of `platform-go`.

The signing secrets are not in `webhook_endpoints`. The secrets store of platform-go keeps them in the table `platform_secrets` with envelope encryption. The names are `webhooks/<endpoint id>/current` and `webhooks/<endpoint id>/previous`. The name binds the ciphertext to the endpoint.

## Audit and events

The service has two outboxes: the audit outbox (table `platform_audit_outbox`) and the event outbox (table `platform_outbox`). The event outbox holds the events `events.webhook_endpoint.*`.

- A `transaction.Transactor` of `platform-go` starts the transaction. The repository methods join the transaction in the context. `Registrations.Register` returns the names of the added, removed, and modified types from the same statements that change the catalog.
- The audit writer and the event writer add their rows in the same transaction. The `AfterCommit` hook calls `Notify` of the two relays.
- The audit relay copies the rows of the audit outbox to the Valkey stream `audit.stream:events`. Only the audit service reads it. The Valkey user of the events service needs the audit producer selectors of `platform-go`. The event relay copies the rows of the event outbox to `events.stream:events`.
- The retention runner has five jobs: `audit_outbox` and `audit_stream` (default period 7 days), `outbox` and `event_stream` (default period 3 days), and `webhook_messages` (default period 7 days).
- The `denied` step of the HTTP server runs between the token check and `auth.RequireScopes`. It runs for the registration route, for the 6 write routes of the endpoints, and for the 2 replay routes. It compares the scopes of the principal with the scopes of the route. When a scope is missing, it writes the entry and then lets `RequireScopes` send the 403. The write does not depend on the cancel of the request. A 403 on a read route (also the list and the get of the deliveries) writes no entry.
- A 422 of a range replay writes one `invalid` entry with the action `events:webhook_delivery:replay`, the code, and the pointer.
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
- The metrics of the webhook delivery are in `webhooks.md`. The spans `webhook.deliver` have the endpoint ID, the delivery ID, the status code, and the error kind only. The delivery client has no `otelhttp` transport, so no span has a URL.
- The metrics of the lag worker: `constellation.events.consumer.lag`, `constellation.events.lag.collected`, `constellation.events.lag.groups`, and `constellation.events.lag.errors`. See `consumer-lag.md`. A lag error has no effect on `/readyz`.
