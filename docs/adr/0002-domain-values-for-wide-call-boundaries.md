# ADR 0002: Value objects and typed application interfaces

Status: accepted.

The [parameter-safety development reference](../development/domain-parameter-safety-refactor.md) owns the current review policy.

## Context

Positional String, UUID, BigDecimal, timestamp and status interfaces can permit dangerous equal-typed exchanges:

- Request ID and order ID.
- Sender and target.
- Quantity and price.
- Reason code and reason detail.

SimpleMatch separates authoritative state in each service from transport and persistence concerns.
The refactoring must preserve four conditions:

- Do not create a shared enterprise domain model.
- Keep Spring, QuickFIX/J, protobuf, JDBC, and Kafka types outside core business concepts.
- Keep transaction ownership in application services.
- Preserve existing wire, schema, idempotency, and event contracts.

PMD's `ExcessiveParameterList` has a default minimum of ten, but its priority 3
is outside the [current blocking policy](0001-pmd-quality-policy.md).
Parameter count is therefore assessed by design review, which targets six or
fewer parameters for handwritten production Java interfaces.

Members with seven to nine parameters require a recorded review. The review must explain why a
parameter object or simpler module interface would create an artificial abstraction. No review
authorizes ten parameters or an unapproved analyzer policy change. Generated sources remain
outside the review boundary. Tests use the same construction vocabulary as production code.

Parameter-safety refactoring changes handwritten Java interfaces. These external contracts remain
unchanged:

- Market snapshot source JSON fields.
- PostgreSQL schemas and column semantics.
- Spring configuration keys and defaults.
- FIX messages.
- Persisted WAL JSON.
- Protobuf contracts.
- Kafka payloads.

Adapters and codecs flatten and rehydrate the semantic Java values. Changing an external shape
requires a separate compatibility decision. It also requires a versioned migration where
applicable.

## Decision

Use tactical domain-driven design (DDD) where the owning domain has stable language and invariants.
Use adapters and data models for transport, persistence, and configuration concerns. The design
uses four complementary techniques:

1. **Value objects** give values of the same shape distinct Java types. They validate context-free
   invariants at creation. A Java record is a value object only when its domain meaning and value
   semantics support that role.
2. **Application commands** group the values for one use case. They do not group fields merely to
   reduce a parameter count. A command is a use-case input. It is not necessarily a DDD value object.
3. **Adapters and anti-corruption layers** translate external FIX and protobuf models before
   business behavior starts. An anti-corruption layer protects one model from another model's
   semantics. A DTO or value object within that layer is not itself the architectural pattern.
4. **Composition of data models** groups related fields in persistence models, event DTOs, WAL
   records, and configuration properties. Each group has a named responsibility or local invariant.
   Adapters map these groups to and from external formats. Composition alone does not make these
   infrastructure models domain objects.

An introduced parameter object must express a stable concept. A deep module must hide useful
complexity behind a simple interface and reduce what callers need to know. Splitting a class or
reducing a parameter count alone does not establish module depth. Durable Risk Admission is the
project's name for a business workflow, not a separate standard design pattern.

The implemented model is:

- `ReservationRequestIdentity`, `ReservationTerms`, and `ReserveOperation` express “reserve
  authority for this order”.
- `ReservationIdentity`, `ReleaseReservationOperation`, `ExecutionFill`, and `ApplyFillOperation`
  express reservation lifecycle commands. Separate `FillQuantity` and `FillPrice` types make
  positional exchange a compile-time error.
- `AdmissionCommand` combines `Identity`, `Order`, `FixIdentity`, and `RoutingReference`.
  Its typed UUID and FIX identifiers prevent command/order/account and sender/target/client-order
  exchanges.
- `AdmissionFailure` is the transport-independent reason an order cannot enter durable admission.
  Named factories expose the current risk validation vocabulary.
- FIX adapters use `FixOrderSnapshot` and `FixExecutionIdentity` as gateway-specific value objects.
  They support protocol translation without creating a shared order model.
For refactoring, migrate every in-repository caller to the semantic interface before removing a positional Java member.

This intentionally breaks Java source and binary compatibility. Adapters preserve SQL, protobuf,
FIX, WAL, Kafka, and configuration contracts. PMD remains the only automated parameter-count gate.
A deprecated overload never qualifies for a semantic-boundary exception.

### CDC event metadata and delivery tracking

`CdcDeliveryEnvelope` groups six immutable Debezium values:

- Event identity.
- Message key.
- Payload bytes.
- Event type.
- Serialized headers.
- Publication time.

The store must compare these values with the authoritative Risk outbox. `CdcDeliveryObservation`
combines the envelope, exact Kafka position, and observation time. The public observation interface
therefore has three named values. The store keeps its exact-match invariant without a positional
eight-field constructor.

`CdcDeliveryMonitorContext` groups the metric identity, topic, and durable refresh clock for one
monitor. `CdcDeliveryMonitor` accepts that context, three behavior ports, and the transaction
boundary. Its constructor therefore has five parameters. Storage, progress, telemetry, and
transaction ownership remain explicit.

These carriers add stable CDC vocabulary and validation. They are not generic parameter bags or
exceptions to PMD's existing rule.

## Account Authority lifecycle slice

Account Authority keeps Reservation, Account limit, and Account position as separate aggregate
roots. `AccountReservation` combines stable identity, account ownership, immutable reservation
terms, and a `ReservationLifecycle`. That lifecycle owns remaining and filled quantity, held
authority, outcome, and revision history.

The lifecycle rejects impossible combinations:

- Rejected reservations hold no authority and have a stable reason.
- Released reservations have no remaining authority.
- Applied reservations are fully filled.

Release ends unused authority only. It neither reverses a fill nor cancels the matching order.

`AccountLimit` and `AccountPosition` retain separate identity, state, and revision values.
A daily notional ledger is not a symbol-level inventory, although both use optimistic versions.
`AccountReservationApplicationService` owns the transaction and is the only supported reservation
write path.

`AccountLifecycleOutbox` remains account-service infrastructure. It combines event identity,
destination, serialized payload, aggregate reference, and creation time. Only its JDBC adapter
flattens those values.

Preserve Account transaction behavior for reserve, partial fill, release, rejection and duplicate replay.

## Risk Admission journal slice

`AdmissionJournalEntry` combines a validated `AdmissionCommand`, an `AdmissionDeliveryRoute`, and
an `AdmissionLifecycle`. The command retains order facts, FIX business identity, and the opaque
`routingSnapshotId` from ingress. The delivery route contains the explicit partition, artifact
identity, and routing-algorithm version from the approved daily artifact.

The lifecycle uses decisions for each state, not a state enum with unrelated nullable fields:

- Pending admissions have no terminal decision.
- Accepted new orders have a reservation reference.
- Accepted cancellations explicitly require no reservation reference.
- Rejections have a stable, nonblank code and detail.

Revision and timestamps belong to that lifecycle.

`AdmissionResult` is an application result model. It contains Admission identity, decision,
artifact provenance, and delivery route. It does not copy journal revision history or full order
facts. Only the JDBC adapter flattens and rehydrates the journal row.

When an admission starts, risk-service resolves the approved daily artifact exactly once. It
persists the artifact identity, algorithm version, and explicit partition with the pending journal
entry. It publishes with the durable command identity as message key and that explicit partition.
Finalization and pending recovery reuse the recorded route. They do not resolve it again.

The Java route type checks two local invariants:

- An optional partition is non-negative.
- Artifact identity and algorithm version are present together.

The type still permits routes without an assigned partition or artifact provenance. `unassigned()`,
`assigned(int)`, and the single-partition constructor support isolated lifecycle and failure tests.
These routes are not valid for production delivery.

Before inserting a new admission journal row, `AdmissionLifecycleTransactions` requires the resolved
route to have complete artifact provenance, a partition within the startup-selected and verified
Matching topology (partitions 0–4 for `FIVE_PARTITIONS` or 0–14 for `FIFTEEN_PARTITIONS`), and an artifact
trading day matching the validated command. An incomplete or inconsistent resolver result fails
before the Account reservation call or journal insertion. The database constraints and Matching
outbox validation remain independent fail-closed safeguards; this check does not itself prove
that the artifact was approved or that its partition contains the requested instrument.

`DailyArtifactAdmissionRoutingResolver` supplies complete routes for new admissions.
`AdmissionJournalRowMapper` rejects persisted rows without routing provenance.
`AdmissionOutboxFactory` requires the partition, artifact identity, and algorithm version before
creating a Matching command. The resolver owns artifact approval and instrument-to-partition
membership checks. Constructing a route does not prove either condition.

This result model is not an independently maintained CQRS read model. It selects fields from the
journal entry for an application response. It has no separate projection store or update process.

The ingress `routingSnapshotId` remains optional and opaque. It is never an authority for routing.
The current schema excludes the retired nullable `routing_policy_id` compatibility column and
policy projection.

Current regression coverage must preserve:

- Semantic journal and result construction.
- JDBC round-trips for pending, accepted, and rejected states.
- Artifact identity and partition during recovery.
- Accepted outbox records with the command-identity message key and explicit partition.

## Risk Admission application modules

`OrderAdmissionApplicationService` owns synchronous orchestration for new orders and cancels.
It validates commands, applies backpressure, and requests account reservations outside a database
transaction. It delegates pending and terminal local work to `AdmissionLifecycleTransactions`.
That application module owns the transaction template, journal, outbox, event factory, and clock.

Beginning an admission uses one local transaction. Final journal state and its outbox record form
another atomic local transaction.

`PendingAdmissionRecovery` owns scheduled recovery. It retains bounded age and batch limits.
It requests remote reservations outside a transaction. It delegates terminal persistence to
`AdmissionLifecycleTransactions`. Failures remain eligible for a later retry.

`AdmissionJournalEntry` owns aggregate state transitions. Repositories remain thin adapters.

## Configuration properties grouped by responsibility

QuickFIX Gateway configuration has independently injectable property groups. These groups cover
file settings, runtime identity and capabilities, and risk-client resilience. Shared platform
configuration has separate modules for environment, Kafka, PostgreSQL, gRPC, routing,
observability, and market properties. Consumers receive only the capabilities they use.
Validation follows those same groups.

Spring property keys and defaults remain explicit; multiple property records may bind different subsets of a prefix.

## Validation and business invariants

Structural validation checks a value without loading authoritative state. It includes field
validity and local cross-field invariants. Distinct identifier types prevent positional exchanges.
They do not prove ownership of a stored reservation or approval of a routing artifact.

| Term | Owner | Invariant |
|---|---|---|
| Reservation request identity | account-service | Request, order, and account identifiers are present. Their distinct types prevent positional exchanges. |
| Reservation terms | account-service | Symbol and side are present. Quantity is positive. Limit price is absent or positive. |
| Reservation identity | account-service | Request, reservation, and order identifiers are present and have distinct UUID-backed types. |
| Execution fill | account-service | Quantity and price are positive; deduplication belongs to the verified Matching Event, not individual legs. |
| Admission command | risk-service | Required identity, order facts, FIX identity, and trading day are valid. The routing snapshot reference is optional and opaque. |
| Submission reference | risk-service | Request/order reference and normalized command type travel together. |
| FIX submission identity | risk-service | Sender, target, trading day, and client-order identifiers form one business identity. |
| Persisted FIX identity | risk-service | Storage-safe identifiers and the surrogate flag remain inseparable. |
| Submission outcome | risk-service | Acceptance has no rejection. Rejection always has a stable code and detail. |
| Admission failure | risk-service | Validation failure has a stable code and nonblank detail. |
| FIX order snapshot | quickfix-gateway | Execution-report mapping receives one coherent order view instead of positional wire fields. |

State-dependent business invariants require authoritative state and its owning application flow:

| Business invariant | Owner and enforcement |
|---|---|
| Reservation and order belong to the requested account operation | account-service loads or locks authoritative reservation state and checks the supplied identities inside its transaction. |
| Reserve, fill, and release preserve account authority | account-service coordinates reservation, account limit, account position, and required event publication in the owning transaction. |
| An admission uses the approved artifact and assigned partition | risk-service resolves the instrument against the verified daily artifact and persists the complete route. Recovery reuses that recorded route. |

## Boundary and transaction rules

Domain records do not persist data, call networks, write logs, or depend on Spring. gRPC and FIX
adapters parse and map wire values. JDBC adapters flatten and rehydrate persistence rows.
Application services own transactions. They check state-dependent rules after loading or locking
authoritative state.

Context-free validation occurs before transaction work. Examples include nonblank IDs, positive
quantity, and positive price.

SQL rows, protobuf messages, WAL records, event envelopes, and configuration namespaces may remain
wide only as external shapes. A handwritten Java representation should instead compose related
values. Only its adapter flattens and rehydrates the external shape. PMD is the only automated
parameter-count gate. Checkstyle does not set a parameter limit.

## Durable FIX intent persistence

The Gateway owns one PostgreSQL intent store, not a serialized WAL format.
The #341/#353 decision retains the semantic values of the original WAL design
while retiring the JSON codec, raw FIX storage, file and SQLite resources.
Native QuickFIX/J JDBC persistence owns protocol replay.

`WalRecord(WalMetadata, FixSessionIdentity, WalOrderReference, WalCommand)`
groups the normalized command, authenticated session, original broker and
Account provenance and durable identity. A new order contains `WalOrderTerms`;
a cancellation references its original order and retains its ownership context.
These Gateway-local values are not a shared order-domain model. The JDBC
adapter flattens and rehydrates them, while Flyway owns the persistent schema.

The authenticated business key resolves before allocating a command ID.
A first claim commits the original intent and UNKNOWN state in one short
transaction before Risk submission. Equivalent repeats retain identity;
conflicting content cannot create another intent. Risk still owns risk policy,
routing, reservation and authoritative admission results. No transaction spans
an RPC.

The inbound dispatcher delegates to separate new-order and cancel handlers.
`NewOrderDurableAdmission` requires a committed claim and current admission
permission before first submission. `OrderSessionState` remains a Gateway-local
correlation snapshot of authenticated session, order facts and lifecycle.
Recovery restores missing context without resetting live lifecycle state;
it reconciles original identities before manual OPEN and never invents an
outcome or silently repairs a contradictory durable record.

## Rejected alternatives

- **Generic parameter bags:** names such as `Parameters`, `Arguments`, `Context`, or `Dependencies`
  hide the same coupling without adding language or invariants.
- **Builder-only repair:** a builder labels values at the call site. It does not prevent exchanges
  between fields of equal type. It can permit partially initialized invalid states.
- **One shared order model for every service:** this would couple bounded contexts. It would also
  let FIX, persistence, and matching concerns cross service ownership.
- **Wide-carrier exception:** an external format does not justify a handwritten Java interface that
  fails to express a semantic boundary.
- **Mechanical wrapping:** a wrapper must express a related group, lifecycle, or invariant.
  Otherwise, it only hides a wide interface and does not qualify as a repair.

## Consequences

Call sites express intent through domain terms. The compiler rejects the most dangerous
positional mistakes. Tests create one complete semantic value and vary only the fact under
examination. Adapters preserve the external shape and schemas, so persistence and wire contracts
remain compatible.

The cost is more small types and explicit adapter mapping. This decision accepts that cost only
when each field group has stable meaning, a shared lifecycle, or an invariant.

The root [`CONTEXT.md`](../../CONTEXT.md) is the canonical context map and ubiquitous-language
reference. Service READMEs own service-local terminology, while cross-service contracts remain under
`services/docs/contracts/`.

## Current verification

Required verification includes:

- Value-object invariant tests.
- Account transaction integration tests for duplicate and oversized fills.
- Risk validator tests for accepted and rejected outcomes.
- FIX golden-message tests.
- Real PostgreSQL intent, identity, transaction and recovery contracts.
- `./gradlew check -x test`.

Intent tests establish commit-before-RPC, equivalent-repeat identity, conflict rejection,
monotonic outcomes and reconciliation before manual OPEN. Retired file and SQLite mechanics
are not regression or compatibility test targets.

Refactoring must preserve SQL schema, protobuf schema, event payload, transaction boundary,
idempotency key, and FIX field output.

## References

- [PMD ExcessiveParameterList](https://pmd.github.io/pmd/pmd_rules_java_design.html#excessiveparameterlist)
  defines the inclusive reporting threshold.
- [Anti-Corruption Layer](https://learn.microsoft.com/en-us/azure/architecture/patterns/anti-corruption-layer)
  describes semantic isolation between models.
- [Ousterhout: Modular Design](https://web.stanford.edu/~ouster/cgi-bin/cs190-spring16/lecture.php?topic=modularDesign)
  explains simple interfaces, information hiding, and module depth.
- [Jackson JsonNode](https://fasterxml.github.io/jackson-databind/javadoc/2.11/com/fasterxml/jackson/databind/JsonNode.html)
  defines `isIntegralNumber()` and `canConvertToLong()`.
