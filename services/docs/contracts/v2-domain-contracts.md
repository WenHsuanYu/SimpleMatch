# V2 Domain Contracts

This page records the v2 Protobuf contracts that define the current typed admission
vocabulary. QuickFIX Gateway and Risk now use the v2 order-admission contracts on the production
synchronous path. Independently versioned Matching and market-data runtime v1
wire contracts remain in source. The Gateway's transactional intent persistence is
independent of the wire contract. The independent version
names do not imply that the retired Risk admission v1 interface is supported.

## Contract shape

The consolidated Protobuf files live under `proto/simplematch/v1/` (`common.proto`,
`risk.proto`, `account.proto`, `matching.proto`, `marketdata.proto`, and `query.proto`).
Every v2 command or event carries `EventMetadata` (`event_id`, `created_at_unix_ms`,
`source_service`, `correlation_id`, and optional `causation_id`). `schema_version` (`"v2"`)
is carried on `MatchingEvent` and outbox `headers_json`, not on `EventMetadata`.

`NewOrderCommand` and `CancelOrderCommand` are commands. Admission, account, reservation, lifecycle,
and execution messages are facts emitted after an owning service has made a durable state decision.
A rejection is a domain fact, not a transport failure or dead-letter record.

## Domain values

- Internal event, command, order, account, reservation, execution, and snapshot identities are
  UUID-backed. FIX sender/target, trading day, and client order identity remain a separate business
  key.
- `TwdPrice` and `TwdNotional` use signed 64-bit units of `0.0001 TWD`.
- Account reservation uses the typed `AccountReservationService.Reserve` RPC. Its command carries
  UUID-backed request/order/account identity, a venue-qualified instrument, side, whole-share
  quantity, fixed-point limit price, fixed-point notional, and the explicit business `TradingDay`.
  The response is an authoritative `AccountLifecycleEvent` projection; the durable event remains
  written by Account Authority in the same transaction as the reservation. Account persists the
  venue MIC and business trading day with the reservation, so a repeated command with different
  request facts is a stable request conflict rather than an equivalent replay.
  `ShareQuantity` uses signed 64-bit whole shares.
- The optional `AccountLifecycleEvent.capacity` message is a capacity-only event, never a
  reservation response. It carries Account's full daily buy-limit ledger and explicit revision.
  The four notional amounts use canonical decimal TWD strings with four fractional digits and at
  most 38 digits of precision, preserving the aggregate ledger's `NUMERIC(38,4)` range.
  Account emits the snapshot atomically with a daily limit insert or update through the existing
  outbox, keyed by AccountID on `account.lifecycle`. Reservation lifecycle events remain distinct.
- The only v2 currency is `TWD`; phase-one venues are `XTAI` (TWSE) and `ROCO` (TPEx).
  Within each trading day, a symbol belongs to exactly one venue. Symbols contain 1–12 uppercase
  alphanumeric characters. A request must use the symbol/venue pair in the approved artifact.
  Account position identity remains `(account_id, symbol)` under this uniqueness rule.
- Absolute times are UTC milliseconds. `TradingDay` is an ISO date interpreted in `Asia/Taipei`, and
  session state is explicit.
- ROD, IOC, and FOK are all represented by the v2 time-in-force enum.

Account rejection codes and Risk admission failure codes are ASCII tokens matching
`[A-Z][A-Z0-9_]*`; the owning application produces a nonblank human-readable detail. Account
ACCEPTED/APPLIED outcomes have zero-length reason strings. Account RELEASED preserves its existing
release-code semantics and does not require detail. Database columns remain NOT NULL. Database
CHECKs enforce code shape, nonempty rejected detail and exact empty active reasons; application
constructors enforce the stronger nonblank-detail rule. SQL does not reproduce Java's Unicode
whitespace classification. Current Account writers use fixed codes/messages, and Risk persists the
Account result rather than accepting user-authored reason text.

Trading Query requires Account lifecycle metadata event IDs to be lowercase, hyphenated canonical UUIDs
before any inbox/projection/checkpoint mutation. Matching runtime event IDs remain lowercase
64-character SHA-256 values derived by the verified envelope; Trading Query's shared inbox retains text
storage for these two source formats.

## Account reservation saga boundary

Risk owns the durable Admission intent, not the Account reservation transaction. It commits
`PENDING` in one local transaction, calls `AccountReservationService.Reserve` with the typed v2
command outside that transaction, and commits the terminal Risk journal/outbox state in a second
local transaction. Account owns its own `@Transactional` reservation mutation and lifecycle outbox.

If Account succeeds but Risk's terminal transaction fails, the pending row remains recoverable.
Pending recovery sends the original command identity again; Account's request-identity lock and
equivalent-fact check return the existing reservation outcome, so the recovery path cannot reserve
the account twice. The repository-local proof is
`AccountReservationSagaRecoveryIntegrationTest`, together with the Account v2 gRPC and source
cutover tests.

The Account v1 server and its transport contract were removed by #119 after the v2 cutover. No
in-scope production caller may construct that client. External production certification, live
staging/production configuration, and external Kafka/Debezium certification are promotion-template
concerns, not prerequisites for this repository-local scope.

## QuickFIX to Risk production boundary

QuickFIX Gateway does not construct a v1 `OrderCommand` on the production admission path. It keeps a
Gateway-owned durable `WalRecord`, then maps that record directly to a validated v2
`NewOrderCommand` or `CancelOrderCommand` before calling Risk v2. Live submission and startup
resubmission use the same mapper so command identity, typed values, and internal order identity
cannot drift between paths.

The Gateway owns a transactional intent schema independent of the Risk wire
version, using its existing PostgreSQL schema and Boot-managed DataSource.
Only normalized command facts, complete authenticated FIX session, original
identity and outcome knowledge are retained there. File WAL and SQLite
mechanisms are retired; fresh isolated installations need no historical
compatibility path. Current-format recovery state must not be reset.

## Compatibility

The checked-in v2 descriptor inventory is the field-number compatibility baseline. Published message
fields are append-only: a field number must never be reused or assigned a different meaning. A
change that needs incompatible semantics creates a new message or versioned contract rather than
modifying an existing field.

The retired v1 order-command adapter, common v1 enum/metadata contract, and legacy order/execution
messages are no longer part of the shared contract surface. Account owns its internal reservation
status and uses UUID-backed identity values; no legacy venue or implicit trading-day constructors
remain. Production ingress uses typed v2 commands, while Matching transport uses
the deterministic runtime command and final-event contracts.
