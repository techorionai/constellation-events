# Webhook endpoints

An admin makes webhook endpoints with the API of the events service. An endpoint has a URL, a list of event types, and an optional CEL filter. The service signs each request to the URL with a secret of the endpoint. The service has the endpoint resource, the signing secret, and the own events. It also has the delivery: the fan-out of the events, the signed send, the retries, the dead state, the automatic disable, the replay, and the delivery log.

The contract is in `constellation-contracts` (`docs/conventions.md`, section "Outgoing webhooks"). See `architecture.md` for the routes and `event-catalog.md` for the audit entries and the events.

## Roles and scopes

| Scope | Operations |
| ----- | ---------- |
| `events:webhook_endpoint:read` | Get and list. The response has the URL of each receiver. The URL can hold a token. |
| `events:webhook_endpoint:write` | Create, update, delete, enable, disable, and rotate the secret. |

The role `events:webhook_admin` has both scopes, the two scopes of the delivery log, and `events:catalog:read`.

Each response of the 8 endpoint operations and of the 4 delivery operations, also each error, has `Cache-Control: no-store` and `Pragma: no-cache`.

## The endpoint

| Field | Rule |
| ----- | ---- |
| `url` | Required. A maximum of 2048 characters. See "URL rules". |
| `description` | A maximum of 256 characters. The text is untrusted. A consumer must escape it. |
| `eventTypes` | Required. 1 to 100 different types. Each type must be in the catalog and must not have `removedAt`. Else 422 `unknown_event_type` with one field error for each type, with the pointer `/eventTypes/<i>`. |
| `filter` | A CEL expression. A maximum of 4096 bytes. See "CEL filter". |

A create makes an enabled endpoint and returns the `secret` one time. The service stores the secret as an envelope with the master key (see `configuration.md`). A get or a list never has the secret. The service has a maximum of `EVENTS_WEBHOOKS__MAX_ENDPOINTS` endpoints (default 100). The count and the insert run under a lock, so parallel creates keep the maximum.

An update changes the fields that are in the body. `null` for `description` or `filter` deletes the value. An update with no real change gives 200 and writes no audit entry and no event. The list of event types is a set: the same types in another order are no change.

An enable clears `disabledReason`, `disabledAt`, and `failingSince`. A disable sets `disabledReason` to `admin`. An enable of an enabled endpoint and a disable of a disabled endpoint give 200 and change nothing.

A delete removes the endpoint and both secrets in one transaction.

## URL rules

The service checks the URL at create and at update.

1. The URL is an absolute `https` URL. It has no user info and no fragment. An `http` URL needs `EVENTS_WEBHOOKS__ALLOW_INSECURE_HTTP`.
2. The host is a DNS name or a canonical IP literal. The service lower-cases the host and deletes one final dot before the check. It refuses the decimal form (`2130706433`), the hexadecimal forms (`0x7f000001`, `0x7f.1`), the octal form (`0177.0.0.1`), the short form (`127.1`), and a name with a last label that has only digits or starts with `0x`. The answer is 422 `invalid_webhook_url` with the pointer `/url`.
3. The address rules of `platform-go` (`egress`) check an IP literal and the names `localhost` and `*.localhost`. The answer is 422 `webhook_url_refused`. The send checks each resolved address again at the connection.

The address rules have 3 groups:

| Group | Addresses | Rule |
| ----- | --------- | ---- |
| 1 | `0.0.0.0/8`, multicast (`224.0.0.0/4`, `ff00::/8`), reserved (`240.0.0.0/4`), `::/96`, the transition and special ranges (`2002::/16`, `2001::/23`, `64:ff9b:1::/48`, `fec0::/10`, `100::/64`, `3fff::/20`, `5f00::/16`, `192.88.99.0/24`), and the metadata addresses (`169.254.169.254`, `fd00:ec2::254`, `100.100.100.200`, `169.254.170.2`, `169.254.170.23`, `fd00:ec2::23`, `192.0.0.192`, `168.63.129.16`). | Always refused. No setting allows a metadata address. |
| 2 | Private ranges: `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10`, `fc00::/7`, `198.18.0.0/15`, `192.0.0.0/24`, and the documentation ranges (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32`). | Refused unless `EVENTS_WEBHOOKS__ALLOW_PRIVATE_TARGETS` is `true`, or the address is in `EVENTS_WEBHOOKS__ALLOWED_TARGET_CIDRS`. |
| 3 | Loopback and link-local (`127.0.0.0/8`, `::1`, `169.254.0.0/16`, `fe80::/10`). | Refused unless the address is in `EVENTS_WEBHOOKS__ALLOWED_TARGET_CIDRS`. |

An IPv4-mapped, NAT64, or SIIT address counts as the embedded IPv4 address. The service writes one `warn` log record at start when a webhook address setting is not the default.

## CEL filter

The filter is a CEL expression. The service compiles it at create and at update. A filter that has a NUL character or does not compile gives 422 `invalid_filter` with the compiler message (a maximum of 512 characters) in the field error. The stored text is the input text. The result type must be `bool`.

The environment has one variable, `event`, of the type `map(string, dyn)`. The keys are the CloudEvent attributes `id`, `source`, `type`, `subject`, `time` (a timestamp), `actor`, `actortype`, `act`, and `acttype`, and `data`.

Examples:

```txt
event.type == "helpdesk.ticket.created" && event.data.priority == "high"
event.actortype == "user" && event.subject.startsWith("ticket-")
```

The environment has the standard CEL macros and functions only. The limits of the parser (nesting 32), the cost (10000), and the run time are in the contract. The delivery worker evaluates the filter of each endpoint for each event with a time limit of 100 ms.

A filter that reads a key which the event does not have gives an error at run time. An event with a filter error is not sent to that endpoint. Use `has()` for a key that an event can omit:

```txt
has(event.data.priority) && event.data.priority == "high"
```

A filter error, the cost limit, and the time limit have the same result: the endpoint gets no delivery for that event, and the other endpoints are not changed. The metric `constellation.events.webhook.matched` counts the result with the outcome `filter_error`. The service writes one `warn` log record for each endpoint and revision, and then `debug` records. The records have the endpoint ID and the revision only.

## The signing secret

A secret has the form `whsec_` and the standard base64 of 32 random bytes. The service makes it with `webhook.GenerateSecret` of `platform-go`.

- Create: the service stores the secret as `webhooks/<endpoint id>/current` and shows it one time.
- Rotate: the old current secret becomes `webhooks/<endpoint id>/previous`. The row gets `previous_secret_expires_at` = now + `EVENTS_WEBHOOKS__SECRET_GRACE` (default 24 hours). A new current secret is stored and shown one time. A second rotation in the grace time replaces the previous secret with the secret of that time. With `SECRET_GRACE` `0`, the service has no previous secret.
- No log record, span, metric, audit entry, or event has a secret, a URL path, a URL query, or a filter text.
- To rotate the master key, see "Rotate the master key" in `configuration.md`.

## Delivery

The fan-out reads the event streams of all registered apps with the consumer group `events.webhooks`. The service starts one consumer for each app and looks for new apps each `EVENTS_WEBHOOKS__DISCOVERY_INTERVAL`. A new group starts at the first entry of the stream.

For each event, the service finds the endpoints that have the event type. An endpoint matches when it was created at or before the event time, and its filter is empty or gives `true`. For each match, the service stores one message (unique for the `source` and the `id` of the event) and one delivery, in one transaction. Then it acknowledges the stream message. The same event two times gives one delivery for each endpoint. A match on a disabled endpoint gives a delivery that is `dead` with the error kind `endpoint_disabled`. An admin can send these deliveries with a range replay after the enable.

The delivery worker sends the deliveries. Delivery is at least once with no order. A receiver must delete duplicates by the header `webhook-id`.

### The request

The request is a `POST` to the URL of the endpoint. The body is the CloudEvent of the stream.

| Header | Value |
| ------ | ----- |
| `Content-Type` | `application/cloudevents+json` |
| `User-Agent` | `constellation-events/<version>` |
| `webhook-id` | `msg_` and the UUID of the message. A retry and a replay have the same value. |
| `webhook-timestamp` | The send time in seconds since the epoch. Each attempt has its own value. |
| `webhook-signature` | `v1,<base64>` for each secret, separated by spaces. |

The signature is the HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>` with the secret. During the grace time after a rotation, the header has two items: the signature of the current secret and the signature of the previous secret. A receiver that has only one of the secrets accepts the request.

Check the request in a receiver with `webhook.Verify` of `platform-go`:

```go
secret, err := webhook.ParseSecret(os.Getenv("WEBHOOK_SECRET"))
if err != nil {
	return err
}
body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
if err != nil {
	http.Error(w, "bad request", http.StatusBadRequest)
	return nil
}
if err := webhook.Verify(r.Header, body, time.Now(), webhook.DefaultTolerance, secret); err != nil {
	http.Error(w, "bad signature", http.StatusUnauthorized)
	return nil
}
// Delete duplicates by r.Header.Get("webhook-id"), then handle the event.
w.WriteHeader(http.StatusNoContent)
```

### The result of an attempt

| Result of the receiver | Result in the service |
| ---------------------- | --------------------- |
| 2xx | The delivery is `succeeded`. `failingSince` of the endpoint is cleared. |
| 410 | The delivery is `dead`. The endpoint is disabled with the reason `gone`. |
| 3xx | A failure with the kind `redirect`. The service does not follow a redirect. |
| 429 or 503 with `Retry-After` | A failure. The next attempt waits for the `Retry-After` time, up to `EVENTS_WEBHOOKS__RETRY__MAX_INTERVAL`. |
| Other status, timeout, connection error, TLS error, or a refused address | A failure with the kind `http_status`, `timeout`, `connection`, `tls`, or `address_refused`. |

A shutdown of the service that ends a send is not a failure. The delivery goes back to `pending` at once, with the old attempt count. It writes no attempt and changes no `failingSince`.

The service keeps the status code and the error kind of each attempt. It never keeps the response body or a response header.

### Retries and the dead state

After a failure, the next attempt waits for a time with jitter: the first wait is about `EVENTS_WEBHOOKS__RETRY__INITIAL_INTERVAL` (default 5 s), and each next wait doubles up to `EVENTS_WEBHOOKS__RETRY__MAX_INTERVAL` (default 1 hour). When the next attempt is later than `EVENTS_WEBHOOKS__MAX_AGE` (default 24 hours) after the start of the age window, the delivery is `dead` with the error kind `max_age`. A replay starts a new age window.

A receiver that is down for more than the maximum age gets the events with a range replay.

### Automatic disable

A failed attempt sets `failingSince` of the endpoint if it is empty. A success clears it. When an attempt fails and `failingSince` is older than `EVENTS_WEBHOOKS__DISABLE_AFTER` (default 72 hours), the service disables the endpoint with the reason `failing`. A 410 disables the endpoint with the reason `gone`. An admin disable has the reason `admin`.

Each disable sets the open deliveries (`pending` and `sending`) of the endpoint to `dead` with the error kind `endpoint_disabled`. The service sends nothing to a disabled endpoint. The automatic disable writes one audit entry `events:webhook_endpoint:disable` (actor: the service client) and the event `events.webhook_endpoint.disabled`. The pager uses this event. If more than one instance runs, only the instance that changes the row writes the entry and the event.

### Replay

| Route | Use |
| ----- | --- |
| `POST /v1/webhook-endpoints/{id}/deliveries/{deliveryId}/replay` | Replay one delivery. The response is 202 with the delivery. |
| `POST /v1/webhook-endpoints/{id}/deliveries/replay` | Replay the deliveries of a time range. The body has `from` (inclusive), `to` (exclusive), and `statuses` (`dead` and `succeeded`, default `["dead"]`). The response is 202 with `count`. |

A replay sets the deliveries to `pending` and starts a new age window. The next attempt has the trigger `replay`. It has the same `webhook-id` as the first attempt. The receiver must delete duplicates.

| Case | Answer |
| ---- | ------ |
| The endpoint is disabled | 409 `webhook_endpoint_disabled`. Nothing changes. |
| The delivery is `pending` or `sending` | 409 `webhook_delivery_in_progress`. |
| The delivery is of another endpoint | 404 `webhook_delivery_not_found`. |
| `from` is not before `to` | 422 `validation_failed` with the pointer `/from`. |
| More than 10000 deliveries match | 422 `replay_range_too_large`. Nothing changes. Use a shorter range. |

Each replay writes the audit entry `events:webhook_delivery:replay`. The target is the delivery for one replay and the endpoint for a range replay. A 422 writes an `invalid` entry, and a 403 writes a `denied` entry.

### Delivery log

`GET /v1/webhook-endpoints/{id}/deliveries` lists the deliveries of an endpoint, newest first. The filters are `status`, `from` (inclusive), and `to` (exclusive). The filters `from` and `to` use `createdAt`. A `from` that is not before `to` gives 400 `invalid_parameter`. `GET /v1/webhook-endpoints/{id}/deliveries/{deliveryId}` gives the delivery with the last 100 attempts and the event. The event has the `data`, which can hold personal data. The scope `events:webhook_delivery:read` gives the `data` of each event of each endpoint.

The service deletes a message, and with it its deliveries and attempts, after `EVENTS_RETENTION__WEBHOOK_MESSAGES__PERIOD` (default 7 days). The list does not show a delivery after that time.

### The send and the address rules

The delivery client of `platform-go` (`egress`) checks the address of each connection after the DNS resolution, with the 3 address groups of "URL rules". A host name that resolves to a refused address gives the error kind `address_refused`, also if the name was valid at the create. The client follows no redirect and uses no proxy. No setting allows a metadata address.

The service never writes the URL, a header value, a body, or a secret in a log record, a span, a metric attribute, an audit entry, or the delivery log. The spans of a delivery (`webhook.deliver`) have the endpoint ID, the delivery ID, the status code, and the error kind only.

### Metrics

| Metric | Attributes |
| ------ | ---------- |
| `constellation.events.webhook.matched` | `outcome`: `matched`, `filtered`, or `filter_error` |
| `constellation.events.webhook.attempts` | `outcome`: `success`, `retry`, or `gone`. `kind`: the error kind or `none`. |
| `constellation.events.webhook.attempt.duration` (seconds) | None |
| `constellation.events.webhook.deliveries.dead` | `kind`: `max_age`, `endpoint_disabled`, or `http_status` |
| `constellation.events.webhook.due` (seconds, gauge) | None. The age of the oldest due delivery. |
| `constellation.events.webhook.disabled` | `reason`: `failing` or `gone` |

The metric `constellation.egress.refused` of `platform-go` counts the connections that the address rules refused.
