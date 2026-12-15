# quickfix-gateway

Java + Spring Boot + QuickFix/J based FIX 4.4 gateway.

This service is the target external FIX entrypoint in the current SimpleMatch architecture. It sits
in front of the event-driven trading pipeline, while `matching-engine` remains the native C++
matching core.

The cross-service admission, recovery, identity, and error-message rules are defined by
[Consistency, Recovery, Identity, and Error Boundaries](../docs/platform/consistency-recovery-identity-and-errors.md).
This README describes the Gateway-specific implementation of that policy.

## Role In The System

`quickfix-gateway` is responsible for:

- accepting FIX 4.4 sessions through QuickFix/J;
- validating and normalizing inbound FIX order flow;
- validating canonical UUID `Account(1)` before durable order admission;
- appending valid commands to the local command WAL before Risk submission;
- durably recording recovery state in a sidecar journal;
- mapping durable WAL commands directly to typed Risk v2 new/cancel commands;
- synchronously submitting those commands to the production Risk v2 admission service;
- reconciling indeterminate Risk outcomes against Risk's durable admission journal;
- returning terminal FIX acceptance or rejection only when the authoritative Risk outcome is known;
- keeping unknown new-order outcomes non-terminal rather than fabricating a business rejection; and
- consuming final `matching.events` through a durable delivery ledger and mapping them to outbound
  FIX responses.

The former `orders.commands` compatibility publisher is retired. The Gateway has no runtime switch
that can re-enable that Kafka publication path.

### Target durable-intent design (under review, not implemented)

The owner-approved design is specified in
[#341](https://github.com/WenHsuanYu/SimpleMatch/issues/341).

Retain durable ingress independent of PostgreSQL, including during a bounded
primary-to-synchronous-standby transition. A locally persisted intent is not
Risk acceptance. Prefer the existing owner-local durable storage, native JDK
I/O and strict Jackson mapping; do not migrate intent solely to PostgreSQL.
Retire test-only production constructors and redundant codec tests. The
current QuickFIX/J JDBC message/log stores and pre-WAL admission gate prevent
claiming complete outage-independent ingress today. Evaluate native QuickFIX/J
FileStore with durable writes and credential-safe logging, not automatic
dual-store switching. Separate durable receipt from trading admission and
provide a bounded in-process drain after dependency recovery. Preserve
sequence/resend, stable command identity, authorized cancellation, startup
correlation and Risk reconciliation. Do not rerun startup replay wholesale
against live session state: registration currently replaces the lifecycle
of an existing order. Share reconciliation semantics without resetting live
order progress or racing live submission.
Keep operator pause, integrity interruption, close-day and manual OPEN
authoritative. Follow the target receipt and admission semantics in
[FIX Gateway Contract](../docs/contracts/fix-gateway.md): standard nonterminal
PendingNew after durable receipt, original trading-session binding, business-key
deduplication, and same-session withdrawal of demonstrably unsent intent.
Durably serialize withdrawal against the first possible Risk submission
with a local conditional transaction; persist the possible-submission state
before any RPC. Use the same stable nonterminal receipt identity for retries;
do not emit redundant PendingNew reports solely for internal state changes.
Uncertain remote outcomes require reconciliation; expiration cannot erase an
accepted or uncertain Risk outcome. Do not add a second admission authority.
Evaluate one mature local transactional store in place of the existing
append-only WAL and sidecar, not as another persistent copy. SQLite is the
preferred evaluation candidate; use H2 embedded if a suitable SQLite JDBC
version or deployment/durability combination cannot be established. SQLite
3.51.3 and Xerial 3.51.3.0 contain the WAL-reset fix; the published Xerial
3.55.0.0 is a candidate, not an adopted dependency. Verify the actual loaded
SQLite version, supported platform and filesystem, dependency locks, synchronous
commit and process-crash behavior. Evaluate simple rollback journaling with
synchronous=EXTRA before WAL with synchronous=FULL; do not add custom
checkpoint or compaction logic. H2 requires independent durability proof,
including effective WRITE_DELAY on reopen. Keep a single Boot-managed
PostgreSQL DataSource, default transaction manager, Hikari pool and Spring
Data JDBC infrastructure. The preferred local-store design is one
Gateway-owned component with a native embedded JDBC resource kept within
that component, not a second application DataSource configuration. Use
Spring JDBC and explicit local transactions, or direct JDBC if simpler;
no second pool, global transaction manager, repository scan, routing
DataSource, custom dialect or generic database factory. A native local
transaction helper, if used, is bound only to the embedded resource.
Do not run local store operations inside a PostgreSQL transaction or
hold either transaction across an RPC. If H2 is selected, do not allow
Boot to substitute it for an unconfigured PostgreSQL DataSource.
Compare safe storage durability, startup and runtime costs, bounded
retention and implementation/test maintenance.
The current all-or-nothing observation collector cannot on its own identify
an isolated PostgreSQL outage. Use the existing authenticated operator
boundary for narrowly scoped, expiring buffering authorization, with trusted
outage evidence and durable local recording before it becomes effective.
Keep the existing PostgreSQL append-only operational audit and its
privilege boundary and direct acceptance consumers. Store only the
necessary buffering authorization fact locally; do not introduce
dual-write or audit synchronization. Restrictive safety
transitions must take effect even on audit failure. Missing or contradictory
required source evidence remains fail-closed; operator authorization alone
is insufficient. Do not persist an automatically reusable OPEN permission.
Prefer a planned switchover authorization and the existing observation path
over a new automatic classifier; unplanned outage receipt is not proven.
For an explicitly authorized, trustworthy PostgreSQL transition, receipt
alone may continue while PostgreSQL-dependent progress is temporarily
unavailable. Never treat that progress as fresh or authorize Risk
submission on it; other missing required identity/integrity evidence
still fails closed. The exact evidence and buffer limits remain design
decisions. Bound both pending count/bytes
and retained identity/storage overhead, preserve unresolved outcomes and
the current-session deduplication evidence, and avoid a generic retention
framework. Normal and deferred ingress share one durable intent and conditional
submission/withdrawal path; do not introduce a second command scheduler or
order authority. The normal synchronous submission path remains preferred
when admission and dependencies permit it.
Do not hold a database transaction across a remote admission call or treat its
timeout as a business rejection.

Local verification covers the ingress/reconciliation mechanism with focused
fault evidence, not a new synchronous-replica deployment or recurring HA
failover gate. Do not add a separate infrastructure failover gate. Future PostgreSQL
promotion, fencing, synchronous durability and CDC failover are infrastructure
requirements, not application-managed failover; do not claim them verified.

Prefer native gRPC retry policy with one bounded logical-call deadline.
Evaluate direct removal of the custom circuit breaker and the non-reactive Spring Cloud
CircuitBreaker implementation managed by the existing release train.
Do not stack retries or redundant time limiters, or use breaker recovery as
market admission authority. Preserve stable command identity, unknown
outcomes, admission safety and necessary overload protection.

## Live trading admission observation

The current live collector uses the selected Matching topology profile, not a
hardcoded fifteen-owner request count. The Local overlay sets
`SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE=LOCAL_5_400`; the base application
default is also `LOCAL_5_400`, with no retired Standard fallback.

When `simplematch.quickfix-gateway.live-observation.enabled=true`, the Gateway gathers the Risk
daily identity, every Matching runtime document for the selected profile
(five owners), Kafka command topic topology and Matching command commits,
and the three critical consumers' quarantine, durable PostgreSQL progress, and pending-age status.
Each consumer must have an active verified Kafka assignment and report the pinned event-topic ID.
An independent bounded `read_committed` scan compares those durable cursors with the
committed-visible event history through a captured LSO. Neither consumer-group commits nor
physical event-topic end offsets can substitute for PostgreSQL progress or visible-history proof.
One HTTP
request has a one-second timeout and the complete sample has a three-second deadline. A failed or
partial collection is never published and immediately requires a protective pause. Separately,
the Local eight-second freshness monitor pauses an expired report. The collector never issues
an operator `open` command: three qualifying complete samples
make opening eligible, and an authenticated operator must still explicitly request it.
An expired reporting gap discards the earlier qualifying streak: recovery needs three newly
reported healthy samples, not three status queries, and never opens admission automatically.

Each Matching owner status document supplies Native input/output Ring capacity, occupancy and
high-watermark, plus pending-input and pending-publication counts. The live decoder rejects
missing or impossible capacities and pauses on physical Ring, pending-input or publication
exhaustion. Source-owned values survive in the Gateway's bounded Matching progress history for
progress checks; missing capacity evidence cannot qualify Local admission. A caught-up report with
incomparable source history cannot grant or retain OPEN. Once explicitly OPEN, the Local
controller permits bounded progressing committed-visible command backlog. The eight-second stall
and twelve-second continuous-backlog windows do not replace physical capacity limits.
With a three-second collection deadline and one-second fixed delay, the prior Kafka sample
start can be seven seconds old at the next collection completion. The eight-second freshness
and stall bounds allow one second of scheduling margin. The continuous window budgets
the Kafka request (1s by default), physical drain (3.5s, including margin over the
measured 3.015s), and the next complete observation (2C+I, 7s by default).
Their sum must be strictly below 12s; default settings leave 0.5s for scheduling
and evaluation delays. Longer delays still fail closed.
These are conservative component-supported settings, not a certified live latency guarantee.
The shared #325 public FIX campaign must validate them in the deployed system.
An invalid collection clears the visible progress window, but retains the most recently
accepted source comparison boundary. New observations cannot reuse older Risk/fleet timestamps,
and the same physical Kafka command topic cannot rewind its durable offsets. Owner replacement
starts a new owner-local progress window, not a new Kafka history. This bounded
history is not a durable archive of retired Topic generations. A pre-open Topic
generation change requires a newer Kafka sample and fresh qualification. After
explicit OPEN, the accepted command/event Topic IDs and trading identity remain
pinned for the Gateway process lifetime, including after collection failure.
A different journal or trading identity cannot authorize admission or replace
the Risk-owned close target, even if the new report requires an immediate
integrity interrupt. Restoration of the original source requires fresh
qualification and operator OPEN. This does not certify journal replacement
across Gateway process restarts.

Trading identity is compared between Risk and Matching. Kafka and critical-consumer observations
contain no trading identity and never inherit Risk's identity: they report their own availability,
topology, progress, freshness, and quarantine facts as applicable. Consumer event validation and
conflict handling remain required; full trading identity attestation for these components is outside
the admission scope.

The live adapter is disabled by default in generic local runs and enabled in production and the
Kubernetes Gateway ConfigMap. See [configuration](../../docs/reference/runtime-configuration.md) for endpoint and timing
overrides. The [completion specification](../../docs/verification/gateway-admission-verification.md#completion-gate)
records the source-specific local deployed PRE_OPEN-to-open smoke and its limits. The later
stale-recovery streak fix has separate local controller regression evidence, not a rerun of that
deployment smoke. Unit tests or rendered-manifest checks alone are not deployment evidence.

The runtime QuickFIX session config defaults to `config/quickfix/acceptor.cfg`.
That file enables `UseDataDictionary=Y` but **comments out** the explicit
`DataDictionary=fix-spec/FIX44.xml` override. The repository also retains
`config/quickfix/fix-spec/FIX44.xml`, which live certification fixtures select
explicitly. The file's existence is not proof of the loaded runtime dictionary.
Check effective QuickFIX/J settings for each active deployment.

## FIX authentication and account authorization

FIX listeners require TLS with client certificates and explicit PKCS12 key and trust stores.
The local configuration reads `config/quickfix/tls/server.p12` and `clients.p12`; Kubernetes mounts
the required `quickfix-gateway-fix-tls` Secret's `server.p12` and `clients.p12` at
`/etc/simplematch/fix-tls`. Provision these identities and trust only approved client issuers.
The lifecycle rejects plaintext, disabled client authentication, absent store settings, and raw
unknown-session logging before constructing the acceptor. QuickFIX's normal log destination is
wrapped to redact credential-bearing incoming, outgoing, event, warning, and error entries.

Each counterparty must also supply `Username(553)` and `Password(554)` on every Logon. Provision
`simplematch.quickfix-gateway.fix-security` in an approved external Spring
configuration file. **For Kubernetes**, the named
`quickfix-gateway-secrets` Secret must contain the
`quickfix-gateway.properties` data key (Java properties syntax) alongside
`postgres_dsn`, not an `application.yaml` or generic
`application.properties` entry. The installed Spring Cloud Kubernetes
multi-key Secret parser and the named-GET-only RBAC path are tested against
that exact service-named key. The following YAML is **only an external Spring
configuration example**, not a Kubernetes Secret payload:

```yaml
simplematch:
  quickfix-gateway:
    fix-security:
      key-store-password: ${FIX_TLS_KEY_PASSWORD}
      trust-store-password: ${FIX_TLS_TRUST_PASSWORD}
      counterparties:
        - session-id: "FIX.4.4:SIMPLEMATCH->CLIENT"
          username: ${FIX_CLIENT_USERNAME}
          password: ${FIX_CLIENT_PASSWORD}
          account-ids:
            - "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13"
```

For the Kubernetes Secret's `quickfix-gateway.properties` value, use
equivalent flattened keys such as
`simplematch.quickfix-gateway.fix-security.counterparties[0].session-id`,
`.username`, `.password` and `.account-ids[0]` with the full property
prefix, together with the TLS store-password keys. Generate and provision
the real credentials outside Git; the repository's synthetic Kubernetes
FIX certification fixture verifies the expected properties format.

Use each session's complete acceptor-side `SessionID`, including configured SubIDs, LocationIDs,
and qualifier. Accounts form an immutable UUID allowlist; equivalent UUID spellings use the same
canonical account identity as the WAL. Missing configuration denies all Logons. The adapter checks
the authenticated session and account before invoking order handling, so unauthorized new orders
cannot append WAL or call Risk. Cancellations check the retained order's account against the current
allowlist, including when the client omits Account. Malformed accounts retain the existing rejection.
Logout and failed reauthentication revoke access; a later Logon requires fresh credentials.
Policy or credential rotation requires a gateway restart, which disconnects existing sessions.

The `simplematch-fix-ingress` policy selects gateway pods by name and denies ingress except
TCP 5001 from same-namespace pods labelled `simplematch.io/fix-client: "true"` and management
TCP 8080 from SimpleMatch pods. Restrict who may set the client label. This ingress policy preserves
Kubernetes API bootstrap and dependency egress. Enforcing it requires a NetworkPolicy-capable CNI.

Historical WAL records cannot retroactively prove that their originating peer authenticated.
Before upgrading a previously exposed installation, audit and quarantine untrusted pre-fix WAL
records; the v1 cancellation replay restriction described below remains in effect.

Regression acceptance covers anonymous/invalid Logon, session aliases, logout/failed reconnect,
unauthorized accounts with canonical UUID variants, unchanged authorized multi-account admission,
malformed-account rejection, and credential redaction. Run `:services:quickfix-gateway:test`,
`check -x test`, and the current
`:tools:kubernetes-tests:manifestTest` for rendered Kubernetes schema and probe validation. The former
`scripts/test-kubernetes-overlays.sh` contract test was retired under S4; its
exact-setting assertions were not transferred wholesale to `:tools:kubernetes-tests:manifestTest`.
Live certification clients additionally require
`SIMPLEMATCH_LIVE_FIX_USERNAME`, `SIMPLEMATCH_LIVE_FIX_PASSWORD`, `SIMPLEMATCH_LIVE_FIX_KEY_STORE`,
`SIMPLEMATCH_LIVE_FIX_KEY_STORE_PASSWORD`, `SIMPLEMATCH_LIVE_FIX_TRUST_STORE`, and
`SIMPLEMATCH_LIVE_FIX_TRUST_STORE_PASSWORD`; stores must be PKCS12 and server names must match the
certificate. In an isolated deployment, verify that absent/untrusted client certificates fail and
an unlabelled pod cannot connect to TCP 5001. Unit and rendered-manifest checks do not establish
runtime TLS or NetworkPolicy enforcement.

Current Local session-owner boundary and retained scale-out examples:

- The checked-in Gateway StatefulSet has **one** replica, `quickfix-gateway-0`,
  with a stable owner-specific Service. A second owner such as
  `quickfix-gateway-1` is an **optional future scale-out example**, not a
  current Local deployment or automatic standby.
- Client session routing should target the owner service name, for example
  `quickfix-gateway-owner-0:5001`.
- Startup recovery completes before the QuickFIX acceptor starts, and readiness becomes healthy only
  after recovery succeeds.
- The default QuickFIX acceptor configuration uses continuity defaults
  (`ResetOnLogon/Logout/Disconnect=N`) for same-owner restart semantics.
- Standby promotion, fencing and route transfer are separate future work, not a Local verification gate.
  `FixSessionOwnership` is an in-process claim map; it cannot establish
  cross-Pod exclusivity on its own.

## Durable Admission And Recovery

For a valid inbound command, the write-before-submit ordering is:

```text
1. force command WAL
2. force recovery sidecar UNKNOWN
3. map the WAL record to the typed Risk v2 command
4. start the Risk v2 RPC
```

The command WAL records what normalized command was received. The sidecar records what the Gateway
knows about Risk ownership or outcome. Sidecar states are `UNKNOWN`, `PENDING`, `ACCEPTED`, and
`REJECTED`.

The WAL is a Gateway-owned persistence model, not a serialized Risk protobuf. Its current local
`schemaVersion = v2` stores the complete authenticated FIX `SessionID` in the flat JSON format;
this Gateway-local schema version is independent of the Risk wire contract. Live submission and
restart resubmission both use the same `RiskCommandMapper` and `RiskCommandSubmitter` to produce
typed v2 `NewOrderCommand` or `CancelOrderCommand` messages directly from the durable WAL record.
Only WAL v2 is supported for writing and recovery. This pre-release cutover has no legacy data or
active v1 producer to migrate. A v1 or unknown-version record fails recovery with its physical line
number before any Risk submission or reconciliation; the WAL bytes remain unchanged. There is no
CompID-only session fallback or legacy cancellation authority. Existing v2 WAL remains recoverable
across restart with its exact authenticated SessionID, including SubIDs, LocationIDs, and qualifier.
Future persisted-format changes still require an explicit version and compatibility decision.

Startup recovery is state-aware rather than a blind WAL replay:

- a WAL record with no sidecar state means the process stopped before Risk submission started;
  startup writes `UNKNOWN` and performs the first submission;
- `UNKNOWN` is reconciled with `GetAdmissionOutcome(command_id)` before any retry decision;
- `PENDING` proves Risk durably owns the command and is never retry permission;
- `ACCEPTED` and `REJECTED` are terminal and are not resubmitted;
- authoritative `NOT_FOUND` permits resubmission only after local `UNKNOWN`, reusing the original
  `command_id`; and
- local `PENDING` combined with authoritative `NOT_FOUND` is an ownership contradiction and prevents
  successful startup; and
- cancellation replay requires a v2 authenticated session plus a matching, previously accepted
  new-order record from the same session.

`simplematch.quickfix-gateway.replay-enabled` controls this startup recovery phase and defaults to
`true`.

## FIX Outcome Behavior

The Gateway distinguishes authoritative business outcomes from transport uncertainty.

- Risk `ACCEPTED`: the Gateway can emit the normal accepted/PendingNew FIX response and register the
  accepted order context.
- Risk `REJECTED`: the Gateway can emit the terminal business rejection with a stable client-facing
  reason.
- Transport timeout, connection loss, exhausted retry, or breaker-open conditions: the Gateway uses
  internal `UNKNOWN`; these conditions do not prove Risk rejected the command.

For a new order whose Risk outcome is unknown, the current FIX response remains non-terminal
`ExecutionReport(PendingNew)` with:

```text
SYSTEM_ERROR: order outcome is pending confirmation; no client action is required
```

For a cancel whose outcome is unknown, the Gateway does not fabricate an `OrderCancelReject`.
Background reconciliation does not currently guarantee a later FIX follow-up message after an
unknown outcome becomes terminal.

Operator logs retain the detailed transport or dependency reason needed for diagnosis; FIX client
text intentionally does not expose internal RPC, service, breaker, retry, database, or stack-trace
details.

## Identity

The external FIX/WAL order id remains deterministic `OrderID = O-<ClOrdID>`.

The Gateway accepts `ClOrdID` values up to 64 characters, so the durable FIX delivery ledger stores
the prefixed external `OrderID` in a `VARCHAR(66)` column. This keeps the WAL, FIX mapper, and
versioned Flyway schema aligned at the maximum supported identity length.

The complete QuickFIX/J `SessionID` is stored as `TEXT` in the delivery ledger because it combines
multiple components and can exceed 256 characters. Before creating the acceptor, loaded session
identities (including values inherited from `[DEFAULT]`) are checked against the existing JDBC
component capacities: `BeginString` has 8 characters and each sender/target CompID, SubID,
LocationID and session qualifier has 64. Optional components may be empty. These capacities describe
the Gateway-owned schema; they do not impose a 256-character limit on the combined identity.

At the Risk v2 boundary, `RiskOrderIdentityDeriver` derives a separate opaque internal order UUID
from FIX session identity, the deployment-owned trading day, and the original client `ClOrdID`.
That configured day must identify the same session as the approved Market Reference artifact; it is
not inferred from the wall clock or WAL timestamp. New and cancel commands for the same FIX order
on the same trading day therefore map to the same internal Risk order identity without changing the
FIX-facing `OrderID` contract.

Canonical account identity is owned by Account Service. FIX `Account(1)` carries the canonical UUID;
the Gateway validates and preserves it. The Gateway does not derive an account UUID from a human-
readable alias such as `ACC-1`.

## Kafka Boundary

QuickFIX Gateway no longer publishes accepted FIX commands to `orders.commands`. The authoritative
asynchronous order path begins after Risk durable admission:

```text
Gateway WAL
  -> RiskCommandMapper
  -> v2 NewOrderCommand / CancelOrderCommand
  -> Risk v2 admission journal
  -> Risk terminal journal + transactional outbox
  -> CDC / Kafka matching.commands
  -> matching-engine
```

The production Gateway-to-Risk admission path does not construct the retired v1 `OrderCommand`
message.

## Implemented Behavior

The Java gateway includes:

- QuickFix/J acceptor lifecycle wiring and session logging;
- capability configuration through Spring Config Data;
- `NewOrderSingle (35=D)` and cancel request ingestion;
- gateway-local validation before WAL append;
- command WAL plus append-only recovery sidecar;
- direct WAL-to-v2 Risk command mapping;
- v2 Risk submission with bounded retry and breaker protection;
- Risk admission reconciliation during startup recovery;
- canonical Account UUID validation before durable admission;
- session-owned cancellation resolution with authoritative account and routing context before WAL;
- deterministic FIX `OrderID = O-<ClOrdID>` plus a separate internal Risk order UUID;
- final `matching.events` consumption with durable FIX delivery planning and dispatch; and
- `/healthz`, `/healthz/liveness`, `/readyz`, and `/metrics` management endpoints.

- WAL is stored as one-line JSON records.
- Baseline `PendingNew` uses `ExecID = E-<recordId>` so outbound acknowledgements stay traceable to
  persisted WAL state.

## Configuration

Configuration is resolved only through Spring Config Data. Use canonical Spring properties or
relaxed environment names such as `SIMPLEMATCH_QUICKFIX_GATEWAY_OWNER_ID`; JSON config discovery and
legacy `SIMPLEMATCH_FIX_*` aliases are not supported.

Important Spring properties:

- `simplematch.quickfix-gateway.acceptor-enabled`: start or skip the QuickFix/J acceptor;
- `simplematch.quickfix-gateway.data-plane-enabled`: enable or skip final `matching.events`
  consumption and delivery wiring;
- `simplematch.quickfix-gateway.replay-enabled`: run state-aware WAL recovery before readiness;
  default is on;
- `simplematch.quickfix-gateway.owner-id`: stable logical gateway owner identity;
- `simplematch.quickfix-gateway.ingress.trading-day`: required deployment-owned trading day used by
  new orders, cancels, replay, and accepted-order session identity; production-like Kubernetes
  wiring reads it from the immutable `matching-session-config` shared with Risk and Matching;
- `simplematch.grpc.targets.risk-service`: gRPC target used for Risk submission and reconciliation;
  and
- `simplematch.quickfix-gateway.risk-client.*`: deadline, bounded retry, and breaker settings for
  Risk calls.

There is no `compatibility-publish-enabled` setting. Supplying a legacy value cannot restore the
retired publisher because production wiring no longer creates a Kafka command publisher.

Default paths from `QuickFixGatewayFileProperties` include:

- QuickFIX config: `config/quickfix/acceptor.cfg`;
- WAL path: `data/quickfix/wal/inbound.wal`; and
- the recovery sidecar is maintained beside the configured WAL by Gateway recovery wiring.

## Run

Start the service normally:

```bash
SIMPLEMATCH_QUICKFIX_GATEWAY_INGRESS_TRADING_DAY=YYYY-MM-DD \
  ./gradlew :services:quickfix-gateway:bootRun
```

Start it without opening the FIX acceptor socket:

```bash
SIMPLEMATCH_QUICKFIX_GATEWAY_INGRESS_TRADING_DAY=YYYY-MM-DD \
  ./gradlew :services:quickfix-gateway:bootRun --args='--spring.main.web-application-type=none --simplematch.quickfix-gateway.acceptor-enabled=false'
```

Start it with the acceptor and matching-execution consume path disabled for a dry run:

```bash
SIMPLEMATCH_QUICKFIX_GATEWAY_INGRESS_TRADING_DAY=YYYY-MM-DD \
  ./gradlew :services:quickfix-gateway:bootRun --args='--spring.main.web-application-type=none --simplematch.quickfix-gateway.acceptor-enabled=false --simplematch.quickfix-gateway.data-plane-enabled=false'
```

Disabling `replay-enabled` disables startup WAL recovery and should not be treated as a normal
production recovery mode.

## Verification

Run the full module test suite:

```bash
./gradlew :services:quickfix-gateway:test
```

The ordinary suite includes the self-owned QuickFIX/J socket, TLS and recovery
scenarios. Use native `--tests '*QuickFixCertificationEvidenceTest'` for a focused run.

The verification suite covers the normal FIX path together with durable WAL ordering, direct v2
command mapping, state-aware recovery, identity validation, and the separation between authoritative
Risk outcomes and transport uncertainty. Current CI evidence belongs in execution/certification
material rather than this README.

The `FinalMatchingEventFixConsumerTest` uses the production Kafka listener configuration,
an embedded broker and an authenticated non-owner PostgreSQL Runtime to verify rollback,
same-offset recovery, duplicate delivery and physical PostgreSQL commit before broker
offset commit. Transactional history may contain aborted writes and control records;
the two visible equivalent events at offsets 2 and 4 produce exactly two distinct FIX
report intents from offset 2, durable last-processed offset 4 and broker next offset 5.
The direct listener cases reject raw offset gaps and conflicting bytes for the same EventID.
The restricted migration test exercises actual QuickFIX/J JDBC store/log insertion and
session-state reopen; an interrupted message write before sender sequence advancement
requires `messages.UPDATE` for the vendor's retry path. These are isolated integration
tests, not live FIX acceptor restart or complete Local certification.
Before its live Matching listener accepts events, the Gateway pins the full five-partition
topic instance in one PostgreSQL transaction, verifies retained zero beginnings and delete-only
history, and seeks each assignment to the durable next offset independently of group offsets.
Only its ordered read-committed cursor can prove a visible physical offset beyond that next
offset; the local transaction compares the pinned topic ID and predecessor, claims exact
event bytes, and records every required FIX intent before synchronous Kafka ACK. An ACK
failure stops the listener rather than quarantining the committed event. Raw direct delivery
allows only dense, unpinned history; existing nonempty unpinned checkpoints and replaced or
truncated topics fail closed. Recovery from such a source requires a verified baseline,
not an automatic offset reset. This is the ingestion contract, not a new admission or
deployment readiness guarantee.

## Scope Boundary

This README describes the current Java target gateway in this repository.

- It does not claim venue-specific external certification.
- It does not claim a post-reconciliation FIX follow-up protocol that is not implemented.
- It does not expose `orders.commands` as a supported publication or recovery path.
- It is the target runtime architecture for the FIX boundary in this repo.
