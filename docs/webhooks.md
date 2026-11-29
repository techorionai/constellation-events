# Webhook endpoints

An admin makes webhook endpoints with the API of the events service. An endpoint has a URL, a list of event types, and an optional CEL filter. The service signs each request to the URL with a secret of the endpoint. This version has the endpoint resource, the signing secret, and the own events of the service. The delivery (the send, the retries, the replay, and the delivery log) is `techorionai/constellation-events#10`. The 4 delivery routes give 501 `not_implemented` until then.

The contract is in `constellation-contracts` (`docs/conventions.md`, section "Outgoing webhooks"). See `architecture.md` for the routes and `event-catalog.md` for the audit entries and the events.

## Roles and scopes

| Scope | Operations |
| ----- | ---------- |
| `events:webhook_endpoint:read` | Get and list. The response has the URL of each receiver. The URL can hold a token. |
| `events:webhook_endpoint:write` | Create, update, delete, enable, disable, and rotate the secret. |

The role `events:webhook_admin` has both scopes, the two scopes of the delivery log, and `events:catalog:read`.

Each response of the 8 endpoint operations, also each error, has `Cache-Control: no-store` and `Pragma: no-cache`.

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

The environment has the standard CEL macros and functions only. The limits of the parser (nesting 32), the cost, and the run time are in the contract. The run-time part is part of the delivery (`techorionai/constellation-events#10`).

## The signing secret

A secret has the form `whsec_` and the standard base64 of 32 random bytes. The service makes it with `webhook.GenerateSecret` of `platform-go`.

- Create: the service stores the secret as `webhooks/<endpoint id>/current` and shows it one time.
- Rotate: the old current secret becomes `webhooks/<endpoint id>/previous`. The row gets `previous_secret_expires_at` = now + `EVENTS_WEBHOOKS__SECRET_GRACE` (default 24 hours). A new current secret is stored and shown one time. A second rotation in the grace time replaces the previous secret with the secret of that time. With `SECRET_GRACE` `0`, the service has no previous secret.
- No log record, span, metric, audit entry, or event has a secret, a URL path, a URL query, or a filter text.
- To rotate the master key, see "Rotate the master key" in `configuration.md`.
