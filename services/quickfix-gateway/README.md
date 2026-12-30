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
- atomically claiming valid commands in the local durable intent store before Risk submission;
- recording Risk outcome knowledge in the same store;
- mapping durable intents directly to typed Risk v2 new/cancel commands;
- synchronously submitting those commands to the production Risk v2 admission service;
- reconciling indeterminate Risk outcomes against Risk's durable admission journal;
- returning terminal FIX acceptance or rejection only when the authoritative Risk outcome is known;
- keeping unknown new-order outcomes non-terminal rather than fabricating a business rejection; and
- consuming final `matching.events` through a durable delivery ledger and mapping them to outbound
  FIX responses.

The former `orders.commands` compatibility publisher is retired. The Gateway has no runtime switch
that can re-enable that Kafka publication path.

### PostgreSQL-owned durable ingress

The owner-approved design is specified in [#341](https://github.com/WenHsuanYu/SimpleMatch/issues/341)
and [#353](https://github.com/WenHsuanYu/SimpleMatch/issues/353).

The Gateway uses its single Boot-managed PostgreSQL DataSource and transaction
manager for durable intent claims and outcomes, native QuickFIX/J message/log
stores, final-event delivery, and append-only operational audit. A durable
claim is not Risk acceptance. No database transaction spans a Risk RPC.
PostgreSQL unavailability stops both new-order and cancellation admission;
there is no separate receipt-only path or local fallback store. A healthy
operator pause still permits cancellations. Recovery reconciles authoritative
Risk outcomes before explicit manual OPEN; only then may authorized original
NOT_FOUND commands be resubmitted using the same identity. An uncertain
claim commit cannot grant first submission or successful receipt. An
uncertain claim or outcome transaction fences that Gateway process until
restart and reconciliation. B0 uses native recovery and manual admission,
not persisted OPEN authorization or automatic resumption. Failed complete
observations interrupt both ingress paths. The approval audit commits while
the gate is closed; revalidate readiness and epoch before publication, and
record completed OPEN only after the transition. A failed completion audit
interrupts admission. Restrictive transitions cannot depend on the audit
writer. Shared PostgreSQL does not imply atomicity across independent FIX
store writes and network delivery.

The Local installation uses forward Flyway migrations on a fresh database;
there is no legacy SQLite migration or dual-write and no Gateway PVC.
Existing data and current-format recovery state must not be arbitrarily
discarded or reset. PostgreSQL promotion, fencing and failover are separate
infrastructure work.

The shared Risk channel uses gRPC method-scoped retry for `SubmitNewOrder` and
`SubmitCancel` only: at most two attempts on `UNAVAILABLE`, with a 50 ms
configured backoff and one logical deadline (default 1,500 ms). A retry uses the
same immutable command. `RESOURCE_EXHAUSTED` is a Risk overload signal, not
retryable admission; deadline exhaustion also ends the call. Outcome lookup
and session Close have no configured retry policy. Native transparent retries
before application delivery do not represent a second observed submission.
After response headers commit a call, transport uncertainty is not retried.
No custom retry loop, circuit breaker, time limiter or independent admission
authority is required:
the single synchronous FIX dispatch, bounded RPC and Risk CDC backpressure
remain the relevant controls. An uncertain result stays UNKNOWN and is
reconciled with Risk; transport recovery cannot reopen trading.

## Live trading admission observation

The current live collector uses the selected Matching topology profile, not a
hardcoded fifteen-owner request count. The Local overlay sets
`SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE=FIVE_PARTITIONS`; the base application
default is also `FIVE_PARTITIONS`. Staging and Production select `FIFTEEN_PARTITIONS`.

When `simplematch.quickfix-gateway.live-observation.enabled=true`, the Gateway gathers the Risk
daily identity, every Matching runtime document for the selected profile
(five Local or fifteen external owners), Kafka command topic topology and Matching command commits,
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
`postgres_jdbc_url`, `postgres_user` and `postgres_password`, not an `application.yaml` or generic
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
      clients:
        - client-id: fixture-firm
          broker-codes: ["1234", "5678"]
          account-ids:
            - "0194a8f0-7c77-7b38-9e2d-2a5fdd0f7c13"
      counterparties:
        - session-id: "FIX.4.4:XTAI->T123401"
          username: ${FIX_CLIENT_USERNAME}
          password: ${FIX_CLIENT_PASSWORD}
          client-id: fixture-firm
```

For the Kubernetes Secret's `quickfix-gateway.properties` value, use
equivalent flattened keys with the full property prefix:
`clients[0].client-id`, `clients[0].broker-codes[0]`, `clients[0].account-ids[0]`,
`counterparties[0].session-id`, `.username`, `.password`, and `.client-id`,
together with the TLS store-password keys. Generate credentials outside Git.

The provisioned acceptor-side identity is FIX.4.4, exchange CompID and the
assigned seven-character broker connection code. Tag 50 is the actual order's
broker code; it is not a configured session component. A Client owns its
broker codes, Account UUIDs and sessions. Conflicting ownership or a session
whose connection broker belongs to another Client prevents configuration.
Before receipt or Risk submission, the adapter checks authenticated session
and Client membership of Tag 50 and Account. Multiple permitted branches and
Accounts may use the same Client's sessions. Account UUID spelling is normalized.
Cancellation additionally requires the original session, broker and Account
from the retained intent, including when Account is omitted. Malformed accounts
retain their existing rejection. Risk and Account retain trading authority;
Trading Query grants are independent. Missing configuration denies Logon.
Logout and failed reauthentication revoke access; a later Logon requires fresh
credentials. Policy or credential rotation requires a gateway restart.

This runtime uses native QuickFIX/J JdbcStore and JdbcLog. No production onboarding or full
TWSE protocol certification is implied.

The `simplematch-fix-ingress` policy selects gateway pods by name and denies ingress except
TCP 5001 from same-namespace pods labelled `simplematch.io/fix-client: "true"` and management
TCP 8080 from SimpleMatch pods. Restrict who may set the client label. This ingress policy preserves
Kubernetes API bootstrap and dependency egress. Enforcing it requires a NetworkPolicy-capable CNI.

Regression acceptance covers anonymous/invalid Logon, session aliases, logout/failed reconnect,
unauthorized accounts with canonical UUID variants, unchanged authorized multi-account admission,
malformed-account rejection, and credential redaction. Run `:services:quickfix-gateway:test`,
`check -x test`, and the current
`:tests:kubernetes:manifestTest` for rendered Kubernetes schema and probe validation. The former
`scripts/test-kubernetes-overlays.sh` contract test was retired under S4; its
exact-setting assertions were not transferred wholesale to `:tests:kubernetes:manifestTest`.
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

For a valid inbound command, the PostgreSQL transaction resolves the business key
(SenderCompID, TargetCompID, trading day, ClOrdID) before allocating any command ID.
It compares the authenticated session and normalized business content, including the
original order for cancellation. An equivalent repeat retains the committed identity;
conflicting reuse is rejected. New and cancel commands share this uniqueness scope.

For a first claim, a single PostgreSQL transaction inserts the original intent and UNKNOWN
state before any Risk RPC. The committed row preserves the original command ID, received
timestamp, trading day, venue, full authenticated session and canonical Risk order ID.
Risk outcome knowledge (UNKNOWN, PENDING, ACCEPTED, REJECTED) and rejection reasons
are recorded in that same store. No database transaction spans the Risk call.
Only normalized business facts are stored; the native FIX session owns protocol
message persistence and resend. The intent database does not duplicate raw FIX.
If an outcome write fails after Risk submission, the store fences further
ingress until restart and reconciliation. The already authoritative Risk
response is not replaced with a fabricated rejection.

Startup recovery restores current-day session context and reconciles uncertain outcomes:

- UNKNOWN is reconciled with GetAdmissionOutcome(command_id) before any retry;
- PENDING proves Risk ownership and is never retry permission;
- ACCEPTED and REJECTED are terminal and are not resubmitted;
- authoritative NOT_FOUND permits resubmission only after local UNKNOWN with the
  original command and identity, and only after manual OPEN;
- contradictory Risk identity, locally PENDING but remotely missing, an unresolved
  prior trading day, or a different retained venue prevents startup;
- cancellation requires the retained original new-order intent owned by the same session.

Live and recovery submission share RiskCommandMapper and RiskCommandSubmitter.
The forward PostgreSQL migration preserves the original broker, session and
business key. Recovery processes the committed intent sequence deterministically
and does not reset an existing live order lifecycle. The sole admission gate
must remain closed during pre-OPEN reconciliation. Stale permission epochs
cannot grant first submission, and recovery failure interrupts admission.

`simplematch.quickfix-gateway.replay-enabled` controls startup recovery and defaults to
`true`.

## FIX Outcome Behavior

The Gateway distinguishes authoritative business outcomes from transport uncertainty.

- Risk `ACCEPTED`: the Gateway can emit the normal accepted/PendingNew FIX response.
- Risk `REJECTED`: the Gateway can emit the terminal business rejection with a stable client-facing
  reason.
- Transport timeout, connection loss, exhausted retry, or overload: the Gateway uses
  internal `UNKNOWN`; these conditions do not prove Risk rejected the command.

For a new order whose Risk outcome is unknown, the current FIX response remains non-terminal
`ExecutionReport(PendingNew)` with:

```text
SYSTEM_ERROR: order outcome is pending confirmation; no client action is required
```

The Gateway uses the authenticated session and canonical order ID from the durable new-order
intent to route subsequent Matching reports, including when the Risk reply was lost. A later
Risk-only rejection still has no automatic FIX follow-up. For a cancel whose outcome is unknown,
the Gateway keeps the outcome pending confirmation.

Operator logs retain the detailed transport or dependency reason needed for diagnosis; FIX client
text intentionally does not expose internal RPC, service, retry, database, or stack-trace
details.

## Identity

The external FIX order id remains deterministic `OrderID = O-<ClOrdID>`.

The Gateway accepts `ClOrdID` values up to 64 characters, so the durable FIX delivery ledger stores
the prefixed external `OrderID` in a `VARCHAR(66)` column. This keeps the durable intent, FIX mapper, and
versioned Flyway schema aligned at the maximum supported identity length.

The delivery ledger retains the existing `TEXT` session identity column and JDBC schema.
Before creating the acceptor, loaded session identities (including values inherited from
`[DEFAULT]`) must satisfy the owner-approved seven-character broker connection contract.
Use fresh isolated state for the pre-release identity change. Native JDBC
sequence/resend and current-format recovery remain required; no historical
compatibility bridge or automatic reset of retained data is provided.

At the Risk v2 boundary, each `NewOrder` reuses its durable WAL UUIDv7 directly as the unified
internal `command_id`, `order_id`, and Account reservation `request_id` without a separate derived
UUID. Cancel commands generate their own `command_id` while targeting the original order's durable
`canonical_order_id` stored in the WAL, keeping the FIX-facing `OrderID` contract unchanged.

Canonical account identity is owned by Account Service. FIX `Account(1)` carries the canonical UUID;
the Gateway validates and preserves it. The Gateway does not derive an account UUID from a human-
readable alias such as `ACC-1`.

## Kafka Boundary

QuickFIX Gateway no longer publishes accepted FIX commands to `orders.commands`. The authoritative
asynchronous order path begins after Risk durable admission:

```text
Gateway durable intent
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
- gateway-local validation before intent claim;
- one transactional PostgreSQL intent store;
- direct durable-intent-to-v2 Risk command mapping;
- v2 Risk submission with native method-level retry and bounded logical deadline;
- Risk admission reconciliation during startup recovery;
- canonical Account UUID validation before durable admission;
- session-owned cancellation resolution with authoritative account and routing context before claim;
- deterministic FIX `OrderID = O-<ClOrdID>` plus a separate internal Risk order UUID;
- final `matching.events` consumption with durable FIX delivery planning and dispatch; and
- `/actuator/health`, `/actuator/health/liveness`, `/actuator/health/readiness`, and `/actuator/prometheus` management endpoints.

- Baseline `PendingNew` uses `ExecID = E-<recordId>` so outbound acknowledgements stay traceable to
  persisted intent state.

## Configuration

Configuration is resolved only through Spring Config Data. Use canonical Spring properties or
relaxed environment names such as `SIMPLEMATCH_QUICKFIX_GATEWAY_OWNER_ID`; JSON config discovery and
legacy `SIMPLEMATCH_FIX_*` aliases are not supported.

Important Spring properties:

- `spring.datasource.url`, `spring.datasource.username` and `spring.datasource.password`:
  Boot-managed PostgreSQL connectivity shared by the FIX session stores, intent store, final-event ledger and
  append-only audit; the Hikari schema is `quickfix_gateway`;
- `simplematch.quickfix-gateway.acceptor-enabled`: start or skip the QuickFix/J acceptor;
- `simplematch.quickfix-gateway.data-plane-enabled`: enable or skip final `matching.events`
  consumption and delivery wiring;
- `simplematch.quickfix-gateway.replay-enabled`: run state-aware intent recovery before readiness;
  default is on;
- `simplematch.quickfix-gateway.owner-id`: stable logical gateway owner identity;
- `simplematch.quickfix-gateway.ingress.trading-day`: required deployment-owned trading day used by
  new orders, cancels, replay, and accepted-order session identity; production-like Kubernetes
  wiring reads it from the immutable `matching-session-config` shared with Risk and Matching;
- `spring.grpc.client.channel.risk.target`: gRPC target used for Risk submission and reconciliation;
  and
- `simplematch.quickfix-gateway.risk-client.deadline-millis`: bounded logical deadline for Risk
  calls (default 1,500 ms). The former retry and breaker property groups are retired
  and rejected during configuration binding; submission retry policy is fixed at the
  channel boundary.

There is no `compatibility-publish-enabled` setting. Supplying a legacy value cannot restore the
retired publisher because production wiring no longer creates a Kafka command publisher.

Default QuickFIX config: `config/quickfix/acceptor.cfg`.

## Run

Supply the PostgreSQL connection using Boot's `SPRING_DATASOURCE_URL`,
`SPRING_DATASOURCE_USERNAME`, and `SPRING_DATASOURCE_PASSWORD` settings.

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

Disabling `replay-enabled` is supported only with the FIX acceptor disabled.
Live admission requires startup intent recovery.

## Verification

Run the full module test suite:

```bash
./gradlew :services:quickfix-gateway:test
```

The ordinary suite includes the self-owned QuickFIX/J socket, TLS and recovery
scenarios. Run `./gradlew :services:quickfix-gateway:integrationTest --tests '*QuickFixCertificationEvidenceTest'` for a focused run.

The verification suite covers the normal FIX path together with durable intent ordering, direct v2
command mapping, state-aware recovery, identity validation, and the separation between authoritative
Risk outcomes and transport uncertainty. Current CI evidence belongs in execution/certification
material rather than this README.

The `FinalMatchingEventFixConsumerTest` uses the production Kafka listener configuration,
an embedded broker and an authenticated non-owner PostgreSQL Runtime to verify rollback,
same-offset recovery, duplicate delivery and physical PostgreSQL commit before broker
offset commit. Transactional history may contain aborted writes and control records;
the two visible equivalent events at offsets 2 and 4 produce exactly two distinct FIX
report intents from offset 2, durable last-processed offset 4 and broker next offset 5.
The verified consumer cases reject stale predecessor proofs and conflicting bytes for the same EventID.
The restricted migration test exercises actual QuickFIX/J JDBC store/log insertion and
session-state reopen; an interrupted message write before sender sequence advancement
requires `messages.UPDATE` for the vendor's retry path. These are isolated integration
tests, not live FIX acceptor restart or complete Local certification.
Before its live Matching listener accepts events, the Gateway pins the full selected
topic instance in one PostgreSQL transaction, verifies retained zero beginnings and delete-only
history, and seeks each assignment to the durable next offset independently of group offsets.
Only its ordered read-committed cursor can prove a visible physical offset beyond that next
offset; the local transaction compares the pinned topic ID and predecessor, claims exact
event bytes, and records every required FIX intent before synchronous Kafka ACK. An ACK
failure stops the listener rather than quarantining the committed event. Existing nonempty
unpinned checkpoints and replaced or
truncated topics fail closed. Recovery from such a source requires a verified baseline,
not an automatic offset reset. This is the ingestion contract, not a new admission or
deployment readiness guarantee.

## Scope Boundary

This README describes the current Java target gateway in this repository.

- It does not claim venue-specific external certification.
- It does not claim a post-reconciliation FIX follow-up protocol that is not implemented.
- It does not expose `orders.commands` as a supported publication or recovery path.
- It is the target runtime architecture for the FIX boundary in this repo.
