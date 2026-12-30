# Consistency, Recovery, Identity, and Error Boundaries

This is the canonical cross-service policy for synchronous admission, recovery, identity ownership,
and error-message audiences in SimpleMatch. Service documentation may add implementation detail but
must not weaken or contradict these rules.

The policy describes the current target/runtime contract established by the durable Risk admission,
reconciliation, state-aware Gateway recovery, and canonical Account identity work. Transaction
mechanics remain governed by
[`docs/reference/transaction-and-consistency-policy.md`](../../../docs/reference/transaction-and-consistency-policy.md).

## Core invariants

1. A missing remote response is not a business rejection.
2. Only an authoritative owner may declare its business outcome or canonical identity.
3. A retry is permitted only when the caller can prove that retry is safe for the same idempotency
   identity.
4. `PENDING` means the authoritative owner has durable ownership; it is never retry permission.
5. Client-facing messages and operator diagnostics are different contracts and must be produced
   separately.
6. Durable state and required outbox events commit atomically inside the owning service.
7. Retired compatibility publication must not be reintroduced as a second admission or recovery
   path.

## Order ingress and admission

The current FIX new-order path is:

```text
FIX client
  -> QuickFIX Gateway validation
  -> commit original intent and UNKNOWN claim in PostgreSQL
  -> RiskCommandMapper
  -> Risk v2 SubmitNewOrder
  -> Risk admission journal PENDING
  -> Account reservation RPC
  -> Risk terminal journal + outbox transaction
  -> Risk ACCEPTED or REJECTED response
  -> FIX response
```

Client-shape validation that can be decided without authoritative service state happens before the
command enters durable admission. This includes required FIX fields and canonical UUID shape for
`Account(1)`. Invalid client input is not recorded as transport uncertainty.

The Gateway's PostgreSQL intent store atomically records normalized command facts
and possible submission before calling Risk. It stores the latest known Risk
outcome in the same database, but never replaces the authoritative Risk
admission journal or spans the RPC with a local transaction. Outcome-write
failure fences further local ingress until restart and reconciliation.

The Gateway uses native JdbcStore/JdbcLog and the existing delivery ledger
with its Boot-managed PostgreSQL DataSource. PostgreSQL failure stops new
order and cancellation admission and submission; no receipt-only mode or
local deferred queue. A storage fault may require a fresh process.

The intent schema is a Gateway-owned persistence model, not a serialized
service contract. It retains the complete authenticated FIX SessionID and
original trading identity. Live submission and restart resubmission both map
the durable `WalRecord` value directly into typed v2 `NewOrderCommand` or
`CancelOrderCommand` messages. Legacy JSON WAL and SQLite mechanisms are
retired. Fresh isolated installations require no historical compatibility
or data migration; existing data cannot be arbitrarily discarded.

Risk writes `PENDING` before the remote Account call. The Account call remains outside the Risk
database transaction. Risk later commits the terminal admission state and the required outbox event
atomically before returning the terminal result.

## Outcome semantics

The Gateway distinguishes three submission outcomes:

| Gateway outcome | Meaning | Permitted client interpretation |
|---|---|---|
| `ACCEPTED` | Risk explicitly confirmed durable acceptance | The system accepted ownership of the order |
| `REJECTED` | Risk explicitly returned an authoritative business rejection | The order was rejected for the reported business reason |
| `UNKNOWN` | The Gateway cannot prove the authoritative Risk result | The system is responsible for resolving an indeterminate outcome |

A deadline, connection loss, overload, or other transport failure produces `UNKNOWN`,
not `REJECTED`.

For a new order with an unknown Risk result, the current FIX behavior is non-terminal
`ExecutionReport(PendingNew)` with the stable client-safe text:

```text
SYSTEM_ERROR: order outcome is pending confirmation; no client action is required
```

For a cancel with an unknown Risk result, the Gateway does not fabricate a terminal
`OrderCancelReject`. Background reconciliation does not currently guarantee an additional FIX
follow-up message after the outcome later becomes terminal; that is a separate protocol capability.

## Risk reconciliation contract

Risk is authoritative for durable admission state. `GetAdmissionOutcome(command_id)` returns:

| Risk state | Meaning |
|---|---|
| `NOT_FOUND` | Risk has no durable admission row for the command |
| `PENDING` | Risk durably owns the command and its admission saga is not terminal |
| `ACCEPTED` | Risk durably accepted the command |
| `REJECTED` | Risk durably rejected the command |

`NOT_FOUND` is a fact, not automatic retry permission. The caller combines it with its own durable
recovery state before deciding whether a first submission or resubmission is safe.

### Risk admission gRPC failure mapping

New-order submission, cancellation, and outcome lookup use one failure mapping policy:

| Failure | gRPC status |
|---|---|
| Admission identity conflict | `ALREADY_EXISTS` |
| Account reservation unavailable | `UNAVAILABLE` |
| CDC publication backlog exceeds its bound | `RESOURCE_EXHAUSTED` |
| CDC metric missing, invalid, stale, or unavailable | `UNAVAILABLE` |
| Unexpected Risk error | `INTERNAL` |

Invalid new-order and cancel requests retain their existing protobuf business rejection. Invalid
outcome-lookup command IDs retain `INVALID_ARGUMENT`. The four durable reconciliation states remain
unchanged. gRPC error descriptions use fixed, client-safe text without internal exception details.
Before Risk journals an admission, local command validation can return a protobuf business
rejection without a journal row. After Risk commits `PENDING`, an Account reservation RPC
`INVALID_ARGUMENT` is instead translated at the Account adapter into a fixed client-safe
`ReservationOutcome.rejected(INVALID_COMMAND, ...)`. The existing terminal transaction must then
durably commit `REJECTED` before Risk sends the protobuf business rejection. Pending recovery uses
the same Account outcome mapping. A rejected admission creates no Matching command outbox entry.
If finalization fails, Risk returns a transport failure rather than an uncommitted terminal
rejection, so Gateway retains `UNKNOWN` and reconciles. Other Account transport/invariant failures
remain non-terminal. This mapping assumes Account `INVALID_ARGUMENT` identifies invalid request
facts without a committed Account-side reservation; the Account reservation transaction rolls back
on such exceptions. The Account v2 gRPC adapter now emits `INVALID_ARGUMENT` only from request
translation before it invokes the reservation owner. Errors during reservation execution or
response projection are not reclassified as input errors; observer callbacks are outside the
business-error handlers, so a delivery failure cannot fabricate a second validation response.
This protects the current adapter's phase boundary but does not certify every remote/network
failure or any alternate Account implementation. The raw Account gRPC description never crosses
the Risk client boundary.
A successful Account RPC's explicit business-rejection payload remains a separate contract and
is not implicitly certified safe by this transport-error mapping.
The Java enforcement decisions and remaining review-only risks are recorded in
`docs/reference/java-code-quality-rule-catalog.md`.
The native gRPC policy retries only `UNAVAILABLE` for SubmitNewOrder and
SubmitCancel, within the original logical deadline. Transport failures do not
prove a terminal business rejection.

## Gateway transactional intent recovery

The write-before-submit ordering is a recovery invariant:

```text
1. resolve the authenticated business key before allocating a new command ID
2. commit original intent and UNKNOWN claim in PostgreSQL
3. map the durable semantic command to the typed v2 Risk command
4. start the Risk RPC outside the local transaction
```

There is no separate durable command record without a claim in the normal
ingress path. A committed UNKNOWN claim must be reconciled against Risk before
resubmission, even if the process stopped before the first RPC. The original
command identity is retained across retries. No historical compatibility
bridge or current-format recovery reset is needed.

Local outcome states are:

- `UNKNOWN`: Risk may have seen the command, but the Gateway cannot prove its outcome.
- `PENDING`: reconciliation proved that Risk durably owns the command and has not finalized it.
- `ACCEPTED`: reconciliation or the live response proved terminal acceptance.
- `REJECTED`: reconciliation or the live response proved terminal rejection.

Startup recovery follows these rules:

| Local state | Startup action |
|---|---|
| `UNKNOWN` | reconcile with Risk before deciding whether to resubmit |
| `PENDING` | reconcile with Risk; never resubmit from local `PENDING` |
| `ACCEPTED` | terminal; do not submit again |
| `REJECTED` | terminal; do not submit again |

After reconciliation:

- Risk `ACCEPTED`: persist local `ACCEPTED`; do not resubmit.
- Risk `REJECTED`: persist local `REJECTED`; do not resubmit.
- Risk `PENDING`: persist local `PENDING`; leave completion to Risk recovery.
- Risk `NOT_FOUND` after local `UNKNOWN`: retain UNKNOWN while admission is
  closed. Only a fresh explicit OPEN permits resubmission of an authorized
  original command using the same `command_id` and trading day.
- Risk `NOT_FOUND` after local `PENDING`: fail startup because local and authoritative ownership
  disagree.
- A failed reconciliation prevents readiness or OPEN; a failed recovery submission
  interrupts admission. No automatic OPEN.

Live submission and `NOT_FOUND` resubmission use the same `RiskCommandMapper` and
`RiskCommandSubmitter`. Recovery therefore cannot manufacture a different internal order identity or
field conversion from the original live path.

This design makes restart recovery state reconciliation rather than blind command replay.

## Crash windows

The important crash windows are intentional and testable:

- Crash before the atomic intent and `UNKNOWN` claim commit: Risk was not called, and no
  committed intent exists.
- Crash after the claim commit but before or during the Risk RPC: startup reconciles before any
  retry decision.
- Crash after Risk commits but before the Gateway records the terminal local outcome: startup
  recovers the authoritative Risk result through reconciliation.
- Terminal local outcome: startup does not repeat the Risk submission.

A failure to persist a local terminal outcome after Risk has already returned a terminal
answer does not rewrite the authoritative Risk decision into a client failure. Operators diagnose
the local persistence fault. Further admission is fenced until restart and reconciliation.

## Identity ownership

### Command identity

`command_id` identifies one admission attempt and is the idempotency and reconciliation identity.
Retries and recovery reuse the original value; they do not manufacture a new command identity.

### Client-facing and internal order identity

FIX-facing and intent-stored `OrderID(37)` remains `O-<ClOrdID>`. The Gateway does not expose the Risk
internal identifier as a replacement FIX order id.

At the Risk v2 boundary, a `NewOrder` uses its durable Gateway WAL UUIDv7 as the unified
`command_id`, `order_id`, and Account reservation `request_id` (`CommandID = OrderID = RequestID`).
Cancel commands carry their own UUIDv7 `command_id` while targeting the original durable `order_id`
recorded in the Gateway WAL.
The Gateway session registry uses the canonical UUID already committed in the durable
intent, without a FIX-facing fallback key or receipt-timestamp-derived trading day.

### Canonical Account identity

Account Service owns canonical account identity. The canonical `account_id` is UUID-backed from the
Account domain through service boundaries and persistence.

The current contract is:

```text
FIX Account(1) canonical UUID
  -> Gateway validates and preserves it
  -> Risk v2 preserves it
  -> Account gRPC validates it
  -> Account domain AccountId(UUID)
  -> account_service UUID columns
```

Gateway must not hash, alias, or otherwise derive an account UUID from a value such as `ACC-1`.
Risk must not translate the identifier. If a future product requires human-readable external
account codes, Account authority must own the explicit resolution from that external code to the
canonical UUID.

## Durable event path and retired compatibility publication

For accepted Risk admission, the durable cross-service publication path is the Risk journal and
transactional outbox followed by the configured CDC/Kafka delivery path on `matching.commands`.
The explicit partition comes from the loaded daily Market Reference Artifact.
QuickFIX Gateway no longer exposes a runtime path or configuration switch that can publish the
former `orders.commands` compatibility topic.

The QuickFIX production admission path also no longer constructs the v1 `OrderCommand` carrier.
Durable Gateway state maps directly to typed v2 Risk commands. A shared v1 adapter may remain as an
explicit compatibility utility elsewhere in the repository, but retaining that utility is not
permission to restore a second Kafka ingress or a v1 production admission path.

Recovery always reconciles against Risk's durable admission journal; Kafka publication success is
not an admission or recovery source of truth.

## Error-message audience policy

SimpleMatch separates internal diagnostics from external client messages across every service and
protocol boundary.

### Operator-facing diagnostics

Operator, SRE, and developer diagnostics should be precise enough to identify and correlate the
fault. Where appropriate and safe, structured logs include:

- service and operation;
- trace/correlation identity;
- `command_id`, internal order identity, and execution identity;
- canonical account identity where operational policy permits it;
- FIX session identity for FIX-boundary incidents;
- reason code and detailed reason text;
- dependency, deadline, retry, and breaker context; and
- the exception or stack trace in internal logs.

Logs must still follow credential, secret, privacy, and retention policy. Diagnostic detail does not
justify logging passwords, tokens, secret configuration, or prohibited payload data.

### Client-facing messages

External FIX, REST, gRPC, or future client protocols expose only information the client needs to
understand responsibility and choose a safe action.

- Client input errors identify the invalid client-controlled field or business constraint when that
  information is safe and useful.
- Authoritative business rejections may expose a stable client-facing business reason.
- Infrastructure and transport failures use a stable system-side error message. They do not expose
  internal service names, RPC topology, database details, stack traces, breaker state, retry
  internals, or implementation-specific reason text.
- When the client must not retry or otherwise act, the message says so explicitly.
- Protocol status fields are the machine-readable state. Free-form text is explanatory and must not
  become the only representation of an outcome.

Internal service-to-service reason codes and details are not automatically client-safe. Every
external adapter explicitly maps internal state into an external protocol contract.

## Verification requirements

Changes to these boundaries require tests that prove the relevant invariant rather than only the
happy path. Depending on the change, verification includes:

- the original intent and `UNKNOWN` claim commit atomically before Risk submission;
- live submission and recovery preserve the same normalized intent and v2 command identity;
- crash/restart recovery for each durable outcome and local write failure;
- `PENDING` is never treated as retry permission;
- `UNKNOWN + NOT_FOUND` reuses the original `command_id`;
- terminal outcomes do not produce duplicate Account reservations or Risk outbox events;
- new and cancel commands preserve the intended internal order identity relationship;
- malformed account identity is rejected before durable order admission;
- canonical account UUID is preserved through Gateway, Risk, Account gRPC, domain state, and JDBC;
- operator diagnostics retain actionable internal detail; and
- external protocol messages do not leak internal service, RPC, breaker, database, or stack-trace
  details.

See [Testing](testing.md) for the verification-layer model and
[Troubleshooting](troubleshooting.md) for first-line operational diagnosis.
