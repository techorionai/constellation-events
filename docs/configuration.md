# Configuration

The service reads its settings from environment variables with the prefix `EVENTS_`. A double underscore `__` separates the levels of a nested name. A variable with a `_FILE` form reads its value from a file where the platform-go package says so.

## Variables

| Variable | Default | Rule | Use |
| -------- | ------- | ---- | --- |
| `EVENTS_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARN`, or `ERROR` | Log level. |
| `EVENTS_HTTP__ADDR` | `:8080` | | Public listener. |
| `EVENTS_ADMIN__ADDR` | `:9090` | | Listener for `/livez` and `/readyz`. Do not publish it at the edge. |
| `EVENTS_ADMIN__CHECK_TIMEOUT` | `2s` | | Time limit of the readiness checks. |
| `EVENTS_ADMIN__DRAIN_DELAY` | `5s` | | Time that `/readyz` is 503 before the public server stops. |
| `EVENTS_DATABASE__URL`, `EVENTS_DATABASE__NAME` | required | platform-go `clients/postgres` rules | PostgreSQL. Also `EVENTS_DATABASE__URL_FILE`. |
| `EVENTS_DATABASE__MAX_CONNS` | `10` | `4` or more | Size of the pool. A retention tick uses 2 pool connections, and the requests need at least 2 more. |
| `EVENTS_VALKEY__ADDRESS`, `EVENTS_VALKEY__KEY_PREFIX` | required | platform-go `clients/valkey` rules | Valkey. Use the key prefix `events`. The service uses Valkey for the readiness check, to read the consumer groups of the event streams, and to write the audit stream. |
| `EVENTS_AUTH__ISSUER` | required | `https`, or `http` with `EVENTS_AUTH__ALLOW_INSECURE_HTTP` | Issuer of the identity service. It is the `iss` claim that the verifier requires. |
| `EVENTS_AUTH__JWKS_URL` | `<issuer>/.well-known/jwks.json` | | URL of the key set of identity. |
| `EVENTS_AUTH__REFRESH_INTERVAL`, `EVENTS_AUTH__MIN_REFETCH_INTERVAL`, `EVENTS_AUTH__LEEWAY`, `EVENTS_AUTH__HTTP_TIMEOUT` | `10m`, `30s`, `30s`, `5s` | Same as `auth/jwt.Config` of platform-go | Verifier settings. |
| `EVENTS_AUTH__ALLOW_INSECURE_HTTP` | `false` | | Allows `http` for the issuer. Use it only for local compose and tests. |
| `EVENTS_CLIENT__*` | required | `auth/clientcred.Config` of platform-go | The service client `events` of identity: `ID`, `KEY_ID`, `PRIVATE_KEY` (or `PRIVATE_KEY_FILE`), `ISSUER`, `TOKEN_URL`. The service uses it to publish its manifest. |
| `EVENTS_IDENTITY__URL` | required | `clients/identity.Config` of platform-go | Internal URL of identity. Also `EVENTS_IDENTITY__ALLOW_INSECURE_HTTP`. |
| `EVENTS_LAG__INTERVAL` | `30s` | `5s` to `2m` | Time between two lag collections. The maximum gives two or more collections in the window of 5 minutes of the alert for the collection time. See `consumer-lag.md`. |
| `EVENTS_HTTP__TRUSTED_PROXIES` | empty | Comma list of CIDR prefixes, for example `10.0.0.0/8,192.168.1.5/32` | The own reverse proxies. Only a request from these addresses can set the client IP address with `X-Forwarded-For`. The audit entries have the client IP address and the user agent. Set only proxies that you control. |
| `EVENTS_RETENTION__AUDIT_OUTBOX__PERIOD`, `EVENTS_RETENTION__AUDIT_STREAM__PERIOD` | `168h` (7 days) | `0` or more | Age after which the job deletes published rows of the audit outbox, or trims the audit stream. The trim also removes entries that the audit service did not read. Use a period that is longer than the longest stop of the audit service. |
| `EVENTS_RETENTION__AUDIT_OUTBOX__INTERVAL`, `EVENTS_RETENTION__AUDIT_STREAM__INTERVAL` | `1h` | `1m` or more | Time between the end of a tick and the start of the next tick. |
| `EVENTS_RETENTION__AUDIT_OUTBOX__BATCH_SIZE`, `EVENTS_RETENTION__AUDIT_STREAM__BATCH_SIZE` | `1000` | `1` to `100000` | Largest number of items that one purge call deletes. |
| `EVENTS_AUDIT__REFUSED_LIMIT_PER_MINUTE` | `30` | `1` to `10000` | Largest number of audit entries of the results `invalid` and `denied` that one principal writes in one minute. The limit is in each process. |
| `EVENTS_MAX_BODY_BYTES` | `4194304` (4 MiB) | 1 MiB to 16 MiB | Largest body of a registration. A larger body gives 413 `content_too_large`. A create or an update of an endpoint has a fixed limit of 1 MiB. |
| `EVENTS_SECRETS__MASTER_KEY` | required | Standard base64 of 32 bytes | Master key of the secrets store. It wraps the data key of each signing secret. Also `EVENTS_SECRETS__MASTER_KEY_FILE`. An install without it does not start. |
| `EVENTS_SECRETS__MASTER_KEY_ID` | required | `^[a-z0-9-]{1,32}$` | ID of the master key. It is in each stored record. |
| `EVENTS_SECRETS__PREVIOUS_KEYS` | empty | Comma list of `<id>:<base64>` | Old master keys, for the rotation. Also `EVENTS_SECRETS__PREVIOUS_KEYS_FILE`. See "Rotate the master key". |
| `EVENTS_WEBHOOKS__ALLOW_INSECURE_HTTP` | `false` | | Lets an endpoint have an `http` URL. Use it only for a local install and for tests. |
| `EVENTS_WEBHOOKS__ALLOW_PRIVATE_TARGETS` | `false` | | Lets an endpoint point to the private ranges (group 2 of the address rules in `webhooks.md`). It never allows a metadata address. |
| `EVENTS_WEBHOOKS__ALLOWED_TARGET_CIDRS` | empty | Comma list of CIDR prefixes | Prefixes that the address rules accept. They accept only loopback, link-local, and group 2 addresses. They never accept a metadata address. The service writes one `warn` log record at start when a webhook address setting is not the default. |
| `EVENTS_WEBHOOKS__MAX_ENDPOINTS` | `100` | `1` to `1000` | Largest number of endpoints. A create over the maximum gives 422 `limit_exceeded`. |
| `EVENTS_WEBHOOKS__SECRET_GRACE` | `24h` | `0` to `168h` | Time in which the previous secret stays valid after a rotation. `0` turns the grace time off. |
| `EVENTS_WEBHOOKS__DISCOVERY_INTERVAL` | `30s` | `5s` to `5m` | Time between two reads of the registered apps. The fan-out starts one consumer for each new app. |
| `EVENTS_WEBHOOKS__POLL_INTERVAL` | `1s` | `100ms` to `1m` | Time between two claims of due deliveries. |
| `EVENTS_WEBHOOKS__WORKERS` | `8` | `1` to `64` | Largest number of sends that run at the same time in one instance. |
| `EVENTS_WEBHOOKS__ENDPOINT_CONCURRENCY` | `4` | `1` to `64` | Largest number of open sends to one endpoint, across all instances. |
| `EVENTS_WEBHOOKS__ATTEMPT_TIMEOUT` | `15s` | `1s` to `60s` | Time limit of one attempt, and of the response headers. The lease of a claim is this time plus 30 s. |
| `EVENTS_WEBHOOKS__RETRY__INITIAL_INTERVAL`, `EVENTS_WEBHOOKS__RETRY__MAX_INTERVAL` | `5s`, `1h` | `1s` to `24h`. The initial interval is not larger than the maximum interval. | Backoff of the retries. |
| `EVENTS_WEBHOOKS__MAX_AGE` | `24h` | `1h` to `72h` | Time after which the service stops the retries of a delivery. The delivery is then `dead`. |
| `EVENTS_WEBHOOKS__DISABLE_AFTER` | `72h` | `1h` to `720h` | Time of failures after which the service disables an endpoint. |
| `EVENTS_RETENTION__WEBHOOK_MESSAGES__PERIOD` | `168h` (7 days) | `0` or more | Age after which the job deletes the webhook messages. The cascade deletes their deliveries and attempts. `INTERVAL` and `BATCH_SIZE` have the same rules and defaults as the other jobs. |
| `EVENTS_RETENTION__OUTBOX__PERIOD`, `EVENTS_RETENTION__EVENT_STREAM__PERIOD` | `72h` (3 days) | `0` or more | Age after which the job deletes published rows of the event outbox, or trims the event stream `events.stream:events`. `INTERVAL` and `BATCH_SIZE` have the same rules and defaults as the audit jobs. |

The audience of the service is the constant `events`. The service does not read `EVENTS_AUTH__AUDIENCE`. A value in that variable has no effect.

The service stops at start with a message that names the variable when a rule fails.

## The Valkey user

The Valkey user of the events service needs the key pattern `~events:*`, the stream selectors from `ACLSelectors("events", ConsumeAllStreams())`, and the audit producer selector from `AuditProducerSelectors("events")` of `platform-go`:

```txt
(~events.stream:events +xadd +xtrim)
(~events.stream:* <consumer commands>)
(~audit.stream:events +xadd +xtrim)
```

The first selector lets the service write its own stream. The second selector lets the service read the stream of each app. The text of `<consumer commands>` is the text that `ConsumeAllStreams()` of `platform-go` `v0.17.0` and later gives. Without this option, `ACLSelectors("events")` gives only the producer selector.

The `constellation-deploy` install gives these selectors. Give them before you start the image. The service cannot read any audit stream. The service sends no command to an audit index.

The audit service reads only the audit streams of the apps in the trusted set `audit.apps`. Only the provisioner writes this set. As the Valkey admin, register the events service:

```txt
SADD audit.apps events
```

If `events` is not in `audit.apps`, the audit service does not read the audit stream of the events service. The entries stay in the stream until the retention job trims them.

The image `0.2.0` uses `platform-go` `v0.7.0`. It sends `SADD audit.streams events` and needs the second selector `(~audit.streams +sadd)`. Keep that selector until no image `0.2.0` runs. Later images do not need it. See the section "Upgrade from v0.8.0 to v0.9.0" in `docs/usage.md` of `platform-go` for the order of the steps.

## Commands

| Command | Use |
| ------- | --- |
| `events` | Start the server. |
| `events healthcheck` | Exit 0 if `/readyz` of the local admin port is 200. Else exit 1. The container health check uses it. It reads `EVENTS_ADMIN__ADDR`. |
| `events rewrap-secrets [--batch-size N]` | Wraps the data key of each stored secret with the current master key. `N` is from 1 to 1000 (default 100). It needs `EVENTS_DATABASE__*` and `EVENTS_SECRETS__*` only. It runs again until no record has a conflict, and prints `rewrapped`, `conflicts`, and `failed`. It exits 1 if `failed` is more than 0, or if an error stops it. The output has no secret and no key. |

Telemetry uses the standard `OTEL_*` variables. See the `telemetry` package of `constellation-platform-go`.

## The service client

The service needs a client in the clients file of identity:

```yaml
clients:
  - id: events
    app: events
    name: Events service
    keys:
      - kid: events-2026-11
        jwk: { kty: EC, crv: P-256, x: "...", y: "..." }
```

The client needs no role. The implicit role `identity:service` lets it publish its manifest. Each producer service needs the role `events:producer`. A reader needs the role `events:reader`.

## Rotate the master key

1. Make a new master key. Give it a new ID, for example `k2`. Set `EVENTS_SECRETS__MASTER_KEY` and `EVENTS_SECRETS__MASTER_KEY_ID` to the new key. Move the old key to `EVENTS_SECRETS__PREVIOUS_KEYS` in the form `k1:<base64>`.
2. Restart the service. It opens the old records with the old key and writes new records with the new key.
3. Run `events rewrap-secrets`. Run it again if `conflicts` is more than 0. Do not go on until `failed` is 0.
4. Delete the old key from `EVENTS_SECRETS__PREVIOUS_KEYS` and restart the service.

## Roles

The role `events:webhook_admin` gives the permissions to manage webhook endpoints and the delivery log. The role has the key `webhook_admin` in the manifest of the events service. Give the role only to a trusted admin client, because the response of the read operations has the URL of each receiver, and the URL can hold a token.
