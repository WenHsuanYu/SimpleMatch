> **Archive only.** This source-scoped transition record is retained for historical context. It is not an executable current runbook, architecture or acceptance authority. Follow the corresponding active document and source-selected tests instead.

# Risk and Account CDC verification

This guide maps Issue #92 to retained automated evidence for local connector and Kafka interruption.
It also records the observation interface and historical worker-loss evidence from Issue #156.

## Evidence layers

Account application integration and CDC publication integration remain separate seams. The current
Testcontainers scenario does not start Account application code, so its direct SQL outbox fixtures certify
Debezium EventRouter/Kafka mapping and recovery; they are not described as a single-path Account
application-to-Kafka E2E.

- `AccountReservationApplicationServiceTransactionTest` proves Account authority mutation and the
  `account.lifecycle` outbox row commit or roll back together. It independently fixes the existing
  Account topic, message-key, and lifecycle-event contract.
- `OrderAdmissionApplicationServiceTransactionTest` proves terminal Risk admission state and its
  outbox row share one transaction.
- `CdcConnectorContractsTest` verifies each canonical connector reads only its owner's outbox
  and preserves the key, payload, timestamp, partition, and header mappings.
  `CompiledOutboxPublisherGuardTest` rejects direct producer dependencies in compiled Risk and
  Account classes. Source formatting is outside this contract.
- `./gradlew verifyCdc` runs the shared Java contracts and real disposable PostgreSQL, Kafka,
  and Connect scenarios. It applies the owners' versioned Flyway migrations and exercises RF1 and
  RF3, connector pause/resume, broker stop/start, and actual Connect crash-induced redelivery.

Issue #202 retired the standalone Kubernetes Risk CDC observer and its Shell-only fixture
contract. Report `verifyCdc` results at the component scope described above. Claims about deployed Risk CDC lag,
Actuator freshness, or cleanup require current deployment evidence for those checks.
Claims about Kubernetes Connect Pod or task reassignment also require their own deployment evidence.
The [Issue #156 record](#issue-156-reuse-contract) preserves the historical worker-loss scope.

The following Market Data CDC cases verify the retained ADR-0013 implementation.
ADR-0018 supersedes this architecture as the final target. It selects source-backed
Unified Market Data and retires the legacy Market Data outbox path after implementation.
The existing CDC cases remain valid for their recorded scope. They do not certify
Unified Market Data or the current complete Local gate.
The #245/#252–#254 CDC objectives are historical and replaced by the Unified
[Local verification contract](../../plans/local-unified-market-data-spec.md) and its
Gate 4/5/6 owners. References to #252 acceptance and present-tense recovery
procedures below describe the former CDC design, not executable Unified recovery
or outstanding acceptance gates for that retired publication architecture.

Local Market Data under ADR-0013 is an additional outbox owner with a different binary
snapshot contract. Its dedicated two-worker Connect group reads only
`market_data_projection.market_data_events_outbox`. For normal publication (#247), establish a
fresh logical streaming boundary before committing the first intent, invoke the real Projection
Application Service, and compare all committed intents with an independent Kafka consumer.
The key determines the output partition; the original Protobuf payload contains the source
identity, sequence and generation time. Do not require the Risk/Account explicit partition or
header schema for Market Data.

The intact-WAL recovery scenario (#250) must establish a completed streaming baseline in the
RF3 fixture before faults. Record a committed connector source checkpoint, the active slot's
restart/confirmed-flush LSNs and independent Kafka observations. Terminate the run-owned task
worker and observe assignment to its distinct surviving peer; commit additional intents during
the worker interruption. Verify an actual output partition leader change and a total broker
outage, including actual failed producer/consumer operations while PostgreSQL accepts further
intents. Resume the same connector, internal topics, publication and valid slot. Require
checkpoint advance and independent exact-record coverage of the entire committed logical set;
allow identical recovery duplicates without counting them as new logical events. Do not use
an initial snapshot, a recreated slot, reset offsets or projection replay as evidence of resume.
Use the existing `verifyCdc` owner and retain phase observations and exact resource cleanup.
The separately controlled lost-slot/WAL procedure is #251; deployed Kubernetes recovery,
resource protection and complete Local certification remain distinct gates.

The RF3 case verifies eventual delivery, not continuous publication with a broker absent.
Observe the elected leader and ISR, independent Kafka end offsets and a separate producer
probe while the broker remains stopped; preserve delayed publication as an observation.
Require all committed intents and checkpoint advance after broker rejoin. The total-outage
case commits real projection transactions using inputs already received before interruption;
it does not claim new Kafka ingress while all brokers are down. Preserve failed attempts,
and distinguish a physical Kafka position from a logical identity in the final bounded scan.
Fixture-specific one-second offset flush and zero scheduled rebalance delay do not establish
the deployed recovery-time objective.

For a failed total-broker restart, preserve `kafka_output_ready` (output-partition
leader/replicas/ISR) and `kafka_recovery_failure` instead of retrying the entire test.
The latter distinguishes retained-consumer position from a fresh independent Kafka scan,
records only safe status/offset/HTTP failure categories for **both** run-owned Connect
workers, and observes the Connect config/offset/status internal-topic leader/ISR.
The source-offset REST API must advance past the committed WAL write fence; seeing all
physical Kafka records or a `RUNNING` task is insufficient to certify durable resume.
The 2026-12-01 hosted attempts exposed separately 8/6 physical publications and 8/8
publications without a readable durable Connect checkpoint. Neither observation alone
proves lost PostgreSQL history or identifies a vendor-level root cause.

The recovery probe uses `cdc-recovery-probe` partition 0, not the key-selected output partition.
Publish the `ATTEMPTING` observation before the send. Record the ACK offset on success.
On failure, record an `UNKNOWN` ACK outcome. Record the failure origin at the actual
send or Future wait stage. Distinguish synchronous send failure and asynchronous delivery timeout.
Distinguish other completion failures, wait timeout, and interrupted wait.
Preserve the primary exception if diagnostics or evidence publication fail.
Attempt to publish the `FAILED` observation before rethrowing the primary exception.
If storage rejects that write, retain `ATTEMPTING` as the last published observation.
That observation does not prove that the send remains in progress.
The terminal run failure and suppressed write error establish the reporting failure.
They do not establish the ACK outcome.
Verify RF3 and minimum ISR 2 for both topics from the running brokers before fault injection.

Write the candidate report to an owned temporary file in the report directory.
Force the file, then replace the report atomically.
Accept the candidate in memory only after replacement succeeds.
Preserve the previous complete report if publication fails before replacement.
Preserve cleanup errors as suppressed exceptions.
These checks establish atomic visibility and protect reports against ordinary publication failures.
They do not certify power-loss durability.

For shared working-tree diagnostics, retain the revision and input fingerprints before and after
the test and at independent review. Treat changed inputs as unverified source alignment. A
focused recovery PASS does not replace a failed or incomplete `verifyCdc` or Local certification.
The CDC fixture captures its source identity before PostgreSQL startup and compares it again
after dependency setup and cleanup. This detects persistent source drift during setup and
execution; it does not bind the earlier Gradle compilation to those source bytes. Preserve
an independent pre-invocation source manifest when verifying a shared dirty worktree.
Injected timeout and storage failures verify evidence behavior, not the historical Kafka timeout
root cause.

Keep the RF3 fixture's broker internal endpoints stable across container stop/start. Docker
can reassign a stopped broker's dynamic IPv4 address to a different broker when all three
restart, while existing Connect clients still hold earlier addresses. The repeated 6/8 intent
failure also occurred on the pre-#251 fixture; logs showed changing broker address mappings
and failed Connect task shutdown. The fixture now pins addresses in a run-specific Docker
network with an explicitly configured IPv4 subnet, reserving a separate lower range for
dynamic assignment. Docker requires that explicit subnet for pinned container IPs. It
verifies the before/after broker mapping as well as host ports. The
focused original fault sequence recovered all nine logical intents with the same slot and
checkpoint stream, without a Connect restart or timeout extension. This isolates broker
availability from endpoint reassignment; it does not certify recovery from deployed DNS
changes or establish a Kafka Connect vendor bug fix.

The #251 lost-slot case establishes a baseline and two additional undelivered projection intents
before deliberately removing the inactive, run-owned original slot. A distinct recovery connector
retains the old offsets, uses the same publication and EventRouter mapping, and snapshots the
immutable outbox with `snapshot.mode=initial`. The `no_data` negative control reaches streaming
without recovering any retained intent. Verify a PostgreSQL outbox writer fence, every retained
identity after the old Kafka boundary, exact replay overlap, snapshot completion and streaming.
Release the fence, commit two additional intents and require the new durable checkpoint. The
focused RF3 run observes six logical identities and eight physical records, including two exact
retries; an independent bounded scan compares all 15 partitions. The separate consumer seam
owns monotonic visible state. See the [controlled recovery procedure](../../../services/docs/platform/archive/marketdata-projection-rebuild.md#controlled-local-recovery-after-slot-or-wal-loss)
for operator boundaries. No deployed writer-fencing, concurrent critical-load isolation, physical
WAL invalidation (as distinct from actual slot loss), or automatic cleanup is certified here.

The #252 shared-pressure component scenario uses the existing `verifyCdc` owner and a
separate RF3 profile: one PostgreSQL, three Kafka brokers, two Market Data workers and
one worker for the existing Risk/Account group. Assert the actual replication factor of
all six Connect internal topics. The pinned Debezium image translates `CONNECT_*`
properties; the old unprefixed replication-factor variables do not establish the
configured RF for every fixture profile. All disposable CDC fixture workers now set
the effective `CONNECT_*` factors explicitly and advertise run-owned network aliases
using the image's `ADVERTISED_HOST_NAME` input. This correction is scoped to test
fixtures, not a change to deployed critical connectors.

Observe healthy critical publication and the actual Projection application service, then
stop only the Market Data connector. Measure two bounded batches of eight new intents,
derive warning/action thresholds from measured increments, and verify that a healthy
baseline does not spuriously warn when allocated outbox bytes remain unchanged.
Record every slot's restart/confirmed LSN, WAL file inventory, actual allocated WAL bytes,
filesystem headroom, outbox rows and total relation bytes, publication lag, cgroup CPU and
memory, and summed process RSS. The prospective diagnostic gate checks remaining growth
allowance and reserved headroom before each bounded action and aborts after an excessive
observed delta. Its initial ceiling is sixteen measured WAL segments, not a production
quota; sampling cannot rule out transient or concurrent growth between observations.

The storage gate attributes interval growth to WAL LSN, allocated WAL files and the
Outbox relation; a **shared-filesystem free-space decrease is not attributed to the
run-owned PostgreSQL process**. Disk availability remains an independent fail-closed
absolute headroom check at admission and after each action. This separation prevents
other writers on the shared Docker filesystem from falsely exceeding the CDC-owned
interval growth budget while retaining protection against exhausted disk space.

Keep the noncritical writer fence while observing actual critical publication. Preserve the
critical group's existing offset flush interval; confirm both critical restart LSNs move past
the old segment, not merely their confirmed flush positions. Only then inject explicit loss
of the exact stopped run-owned Market Data slot and verify the old segment disappears.
Retain the immutable outbox, complete the T06 distinct-generation recovery and compare
the complete output across all fifteen partitions. A synthetic Risk/Account outbox pulse
proves transport progress, not the actual FIX/Matching/Persistence/Account business flow.
The original isolated Local public-interface protection scenario was a separate
#252 CDC-design acceptance requirement. It is historical, not a current Unified
acceptance gate. See the [archived resource pressure procedure](../../../services/docs/platform/archive/marketdata-projection-rebuild.md#shared-resource-pressure-252).

The historical #252 disposable `RestingBuyKubernetesTest` path selected an additional
four-stage public FIX pressure experiment after the R18 active-order checks and before the delayed BUY.
It uses phase-specific seller IOC identities, exact Matching/Persistence/Account/FIX evidence,
run-owned PostgreSQL slot/WAL/outbox observations, and CRI per-container cumulative CPU
nanoseconds plus point-in-time RSS bytes. Its warning/action thresholds are calibrated from
committed projection work during an actual stopped-capture interval. The recovery helper
now compares Market Data and critical Connect Deployment and active Pod `GROUP_ID`,
three internal topic identities and RF=3 settings before destructive fault phases;
an independent Deployment name alone cannot certify worker-group isolation.
It rejects non-Running, non-Ready or terminating worker Pods instead of
accepting declared Deployment settings as live proof.
The scoped test covered the separation predicate, but its deployed
Pod and broker observations had not been established by a disposable run at supersession.
The recovery helper
requires a complete writer-process fence before explicit fixture-only slot retirement;
it preserves immutable outbox intents and audits all fifteen Kafka partitions without
consumer offset reset. The orchestration samples admission at each interval boundary and
before/after each public IOC; these observations are not a continuous availability trace.
It also freezes the Gateway's durable operational audit at the start of the fault
envelope and requires the same complete ordered audit at every interval boundary.
This detects a recorded PAUSE, INTERRUPT, CLOSE or subsequent OPEN that could
otherwise occur between endpoint samples. It is not proof of transitions that
never reached the durable audit or of availability between all observations.
Each phase now also makes an authenticated, read-only Query request for the
previously observed public FIX BUY execution, nonempty fills and buyer account
summary. It compares those business results against the post-cross R18 Query
baseline before and after fault actions, rather than comparing to the older
pre-cross Query baseline or substituting Query Pod readiness for business state.
This historical source path did **not** establish deployed CDC-design AC4 PASS:
a qualifying result would have needed an isolated, source-bound, independently
reviewed run with successful run-owned cleanup. The accepted Unified successor
requires its own independently observed public FIX pressure/recovery evidence.
The historical #252 public IOC verifier source compared each persisted Market Data
outbox source payload SHA-256 with the original Matching Kafka event payload
SHA-256, not merely its event identifier. The binary Kafka audit decodes the
default console formatter's raw 32-byte `id` header without splitting on an
embedded tab or newline; focused regression tests include non-UTF-8, NUL,
newline and tab bytes. These are source-level and focused-test results, not
evidence that the full deployed recovery has passed. The 2026-11-27 serialized
`verifyCdc` rerun failed one of six tests because Docker could not bind a
Testcontainers port (`127.0.0.1:35017` already allocated). Do not upgrade this
failed component run to a green CDC, Kubernetes, or AC4 acceptance result.
The subsequently serialized `verifyCdc` invocation (2026-11-28) completed
successfully in 11m 3s; its Testcontainers JUnit report records six tests,
zero failed, zero skipped. This replaces the earlier port-collision failure
as the latest recorded component status for that source, but it does **not**
constitute a deployed CDC-design public-path AC4 verification, satisfy the
Unified Gate 4/5/6 successors, or prove any Issue closure.

## Shared CDC verification Module

`CdcPublicationVerifier`, `CdcOutboxProbe`, and `CdcPublicationEvidence` own publication,
selection, and evidence checks. The `recovery-evidence-verifier cdc` CLI exposes these checks.
Issue #202 retired the unused `scripts/lib/cdc-verifier.sh` adapter after its last scenario
caller was removed. Do not call the retired Shell functions from new verification code.

The Module hides PostgreSQL outbox-row parsing, baseline event-id capture, post-transition event-id
discovery, payload hashing, bounded Connect status polling, Kafka offset-window selection, Debezium
event lookup, exact key/header/timestamp/partition/value checks, topology validation, and Kafka
diagnostics. Removing the Module would spread that knowledge back across Compose and Kubernetes
scenario callers.

### Terms and lifecycle

These words describe different responsibilities; they are not interchangeable:

- **Contract** means an executable rule: a schema, predicate, ordering requirement, or failure
  condition that a validator can check. A JSON/YAML file is only the carrier for inputs or evidence;
  it cannot prove its own `PASS` value.
- **Module** means the cohesive implementation that owns those rules behind a small Interface.
  `CdcPublicationVerifier` retains the Java publication checks. Issue #202 retired the
  Kubernetes Connect reassignment diagnostic and its unused Shell adapter. It did not
  remove the Java publication checks.

The retired worker-loss command separated request parsing, REST tunnel ownership, live fault execution, and data evaluation.
`connect-worker-loss-cli.sh` parsed the request.
`connect-rest-tunnel.sh` owned the recoverable tunnel.
`connect-worker-loss-scenario.sh` performed the ordered operations and restored the fixture before PASSED publication.
The retired Java recovery verifier checked task identities, deletion, reassignment, and event linkage.
The shared CDC validator checks exact Kafka bytes and metadata.

The former deployment preflight captured prerequisites and invoked Java before fault injection.
Its report linked recovery observations without repeating the prerequisites.
The former tests checked command results, cleanup, and evidence through their interfaces.

The retired #156 focused contract test applied the same separation to its own test
harness.  It exercises deterministic preflight rejections through the public
`simplematch_focused_preflight` seam using copied fixture inputs, while one
runner-level rejection preserves the observer-ordering check and the valid,
unrelated-source, and verifier-drift cases continue to exercise the complete
runner path.  The expensive phase/evidence fixture is created once and each
negative case mutates only its targeted input.  This shortens local feedback
without skipping a production-like preflight or changing the evidence
contract; a passing focused diagnostic remains diagnostic-only evidence and
never becomes a complete certification PASS.
- **Seam** is a place where callers can replace an implementation without editing the Module.
  The retired Shell adapter accepted `CDC_OUTBOX_EXEC`, `CDC_KAFKA_EXEC`, and
  `CDC_CONNECT_STATUS_EXEC` as its command seams. These environment variables are not
  active interfaces in the current verification workflow.
- **Adapter** implements an Interface at a seam. The retired Kubernetes runner used
  `postgres_exec`, `kafka_exec`, and `connect_status` to access the external systems.
  Those commands did not decide whether publication evidence passed.
- **Runner** orders scenario setup, faults, evidence collection, and cleanup. The old
  Shell runner no longer owns a current acceptance requirement.

Retain a Contract and its Module while they own current requirements. Retire a runner only
after checking its callers and its unique verification responsibility. Preserve historical
reports as incident records. Do not use those reports as current-source acceptance evidence.

The retired Shell adapter injected three dependencies:

- `CDC_OUTBOX_EXEC` executes the Module-owned PostgreSQL query.
- `CDC_CONNECT_STATUS_EXEC` returns one connector status document.
- `CDC_KAFKA_EXEC` executes Kafka CLI reads.

The #156 Kubernetes runner and these collector adapters are retired.
Run the retained Java CDC publication contract directly:

```bash
./gradlew :tools:recovery-evidence-verifier:test --tests '*CdcPublicationCommandsTest'
```

The former Shell forwarding entry has no independent checks.
The new Testcontainers scenario observes JDBC, Kafka, and REST interfaces.
It calls the same Java verifier. The adapters supply observations from each environment.
The verifier does not manage Compose, Pods, worker selection, task reassignment, or namespaces.

## CdcProbeIdentity

The retired `cdc_read_outbox_probe` Shell function produced a temporary JSON observation called a
`CdcProbeIdentity`. It is infrastructure test state, not a domain object and not a production
contract. For a fresh aggregate, callers can use the four-argument form and identify a durable
outbox row by aggregate identity. When an aggregate may already have lifecycle history, callers first
run `cdc_capture_outbox_baseline` and pass its file as the optional fifth argument. The Module then
excludes every event id present in that baseline and requires exactly one post-transition row; zero or
multiple candidates fail closed. For Account reservation publication the locator remains
`account_reservation + reservation_id`, while event selection stays inside the Module.

An outbox baseline is a small JSON document containing the schema, aggregate identity, schema version,
and event-id set that existed before the transition. It contains no payload bytes or business values,
so it can be retained as evidence without expanding the sensitive-data surface. A concurrent extra
lifecycle event is intentionally reported as ambiguity instead of silently selecting the first row.

The Module then discovers the internally generated outbox `event_id` and records:

- event id and business identity,
- Account reservation/account identity where applicable,
- message key and expected topic,
- exact payload bytes plus SHA-256 for safe diagnostics,
- creation timestamp and expected business header,
- optional explicit partition.

The sensitive payload bytes remain inside the temporary probe so exact comparison is possible, but
failure messages never print the raw payload or its complete hexadecimal representation. Payload
mismatches report event identity, topic, partition/offset, SHA-256 values, and byte lengths.

## Exact publication and fault scenarios

The former live transport checks used the retired `cdc_assert_probe_publication` Shell function.
The current Java `verifyCdc` owner checks real transport failures and redelivery:

Risk's current fresh Flyway V1 creates the immutable first-observation SHA-256
function and mutation-rejection triggers without historical V15-to-V16
backfill. The production JDBC observation seam checks that the same EventID
and envelope delivered at a later physical Kafka offset returns
`ALREADY_RECORDED` while preserving the original position; source payload,
topic, partition and other envelope changes return `CONFLICT`. A separate
SQL regression deliberately mutates the Outbox through a privileged,
test-owned session after observation to prove that first-observation
evidence cannot be silently replaced. This is not permission for Runtime
to mutate Outbox data.

The #271 authorization regression instead uses #274's actual PostgreSQL
bootstrap and #275's nonprivileged migrator to install the **production**
Risk V1 with the canonical `RiskRuntimeGrants.current()` policy.
An independently authenticated Runtime inserts a Journal/Outbox transaction
but cannot UPDATE, DELETE or TRUNCATE the Outbox before any observation
(SQLSTATE 42501), cannot gain owner DDL authority, and rolls back atomically.
Schema owners still retain their explicit maintenance authority. The old
V17 role-creation migration and duplicate pg271 V1 test fixture are retired;
ADR-0019 governs new installations. Local Kubernetes credential injection
and startup sequencing remain separately owned by #285.

The retained #271 dedicated `OutboxCdcIntegrationTest.riskRuntimeAppendOnlyRolePreservesRealDebeziumPublication`
reuses the existing disposable PostgreSQL 18.4/Kafka 4.4.0/Debezium 3.6
fixture. It pauses Risk Connect, commits an event as the restricted login,
verifies the three forbidden SQL operations before any observation, checks
the retained event probe, resumes capture and requires exact matching Kafka
record topic, partition, EventID, key, payload bytes, type, timestamp and
headers. The new test uses the same #274/#275 role, migration and grants
path instead of executing the historical Local psql role-provisioner fixture.
The disposable result does not certify #285's actual Local startup ordering.
Existing observer-before-ACK/replay/poison and lag-concurrency tests remain
separate verification owners. The Risk observer transport test now authenticates
its production JDBC observation store as the restricted Runtime role and
verifies durable/ACK/replay/poison through that principal. Neither local
container test proves a
running canonical cluster has rotated away from its former owner credentials;
Kubernetes Gate 4/5/6 remain independently blocked by their Issue contracts.
Broker consumer-group offset commits and live Risk observer restart require separate evidence;
publication-level Kafka redelivery alone does not certify them.
The focused `OutboxCdcIntegrationTest.riskObserverDurablyRecordsBeforeKafkaAckAndReplaysWithoutSkippingConflicts`
case supplies separate real PostgreSQL/Kafka/Connect/Spring Risk Listener results in the
existing `:tools:dependency-tests:cdcTest` owner. Each of the three independently owned
fixtures verifies a committed Observation before manual ACK, a controlled DB-committed/pre-ACK
callback failure, same-group replay, and a later physical offset preserving the first position.
It then injects exactly one payload, topic, or partition conflict into real Kafka. The topic
case uses the alternate, empty fixture topic with the same partition and the production listener's
configured topic property. The partition case uses a different physical partition of the original
topic. The production listener must stop without advancing either affected committed-next offset
or changing the first observation's topic, partition, offset or SHA-256 fingerprint. This does not
simulate Risk JVM `SIGKILL`, Kafka broker loss, multiple Risk replicas or the full Kubernetes Gate.
The append-only and observer fixtures write source-fingerprinted `CdcRunEvidence` receipts only
after verifying that their exact containers, network and attached volumes have been removed and
the recorded source revision and effective input digest remain unchanged.
The Risk listener also selects a dedicated stopping error handler; a default Spring Kafka
recover-and-skip policy is not acceptable when the store rejects a conflicting Debezium event.
Real broker validation must check both the listener's stopped state and the independent
consumer-group committed-next offset, not merely the thrown exception.
The Risk JDBC concurrency regressions also exercise two simultaneous EventID observations and
interleaved lag refreshes. A single PostgreSQL metric-row lock encloses the backlog measurement
and update inside the caller-owned transaction, while an older measured-at timestamp is rejected.
These focused PostgreSQL tests do not by themselves certify the Kafka consumer group's offset
commit order or multi-Pod deployed telemetry freshness.

- Baseline publication preserves exact key, complete known Debezium 3.6 header shape, timestamp,
  topic, payload bytes, event identity, and explicit partition only where the outbox supplies one.
  A NULL Account partition is never converted into an invented expected partition.
- Connector outage observes the connector PAUSED before committing the fixture, reads the durable
  outbox probe while unavailable, resumes the connector, verifies exact publication, rereads the
  outbox, and asserts the same identity/payload survived.
- Kafka producer unavailability stops Kafka while PostgreSQL remains writable, captures the durable
  Risk and Account probes, restores Kafka/Connect, verifies exact publication, and asserts the same
  durable probes remained unchanged.
- Publication-level duplicate delivery first verifies a new durable event, captures Kafka end
  offsets after that publication, terminates Connect with `SIGKILL` before its next configured
  source-offset flush, and requires the same probe event to appear again after restart. One Kafka
  record therefore cannot satisfy both delivery assertions.

The retired Kubernetes Risk observer checked lag, age and refresh timestamps on one pinned Risk
Pod. Its historical recovery criterion accepted a gauge only when the exported timestamp was at
least as new as the corresponding durable `cdc_delivery_lag.updated_at_unix_ms` row, preventing
a stale zero from another replica from satisfying that former recovery assertion. Issue #202
retired the observer and its Shell fixture; current `verifyCdc` does not run this telemetry check.

Connector `RUNNING` is only prerequisite/diagnostic evidence. A scenario succeeds only when the
expected durable change passes the Kafka record verification.

When a caller supplies the optional publication-evidence path, the Module retains the verified
topic, event id, partition, offset, expected key/timestamp/header/payload digest, and individual
exact-record checks. A later report validator can therefore reconstruct which Kafka record was
observed instead of trusting an unlinked `exact_kafka_record=true` flag. Raw payload bytes and
unredacted Kafka headers remain outside this retained artifact.

## Downstream duplicate-safety contract

The narrow consumer-side requirement is tested through the existing `QueryProjectionStore`
Interface; it does not pull Issue #137's full replay, Redis, freshness, or deployment scope into
#92. An equivalent Account event delivered at the next Kafka offset advances transport progress
without a second projection, allowing the following unique event to remain contiguous. Reusing the
same event id with different raw payload fails closed as a conflicting event.

## Issue #156 reuse contract

**Historical only.** Issue #202 retired the dedicated Kubernetes Connect
worker-loss Shell runner, REST tunnel, dedicated Java verifier, and fixtures.
The original #156 outcome is not invalidated, but its executable workflow is
no longer an S5 acceptance owner. `OutboxCdcIntegrationTest` now retains
actual RF1/RF3 broker/connector failures, checkpoint-based worker crash, and
redelivery without asserting Kubernetes Pod/task reassignment. The old
requirements below describe the scoped historical #156 evidence.

The former Issue #156 worker-loss case used the now-retired
`scripts/run-local-connect-worker-loss.sh` diagnostic. Its historical acceptance
required the following observations:

1. the current task owner is known,
2. the owning worker actually disappears,
3. the task is reassigned to another worker,
4. a new post-reassignment Account business transition occurs,
5. an outbox baseline is captured before that transition and its durable change is captured through
   the baseline-aware `cdc_read_outbox_probe`, and
6. `cdc_assert_probe_publication` verifies the corresponding Kafka record.

A Ready replacement Pod, a changed REST task listing, or connector `RUNNING` alone cannot satisfy
that data-plane assertion. The diagnostic owns only task-owner selection, Pod deletion, reassignment,
and the Kubernetes/REST adapters; the baseline-aware Module Interface is the sole event-selection
seam. Its controlled Account outbox fixture is deliberately a transport-level transition probe, so
the resulting report does not claim Account RPC/business-transaction semantics or full-local
certification. #176 intentionally contains no Kubernetes worker-loss orchestration.

The former command required a retained, disposable production-like namespace
with a matching run-id and an empty evidence directory. It is no longer available.

The retired command required matching namespace/run-id and scoped source signatures.
It rejected runtime drift before Pod mutation. It recorded verifier drift and checked the
current contract before changing Pods. The former runner checked Flyway and Kafka prerequisites,
Connect workers, ownership, and Pod identity. It deleted one run-owned Pod with a UID
precondition. It then checked task reassignment and published a post-reassignment outbox
event. The removed Shell adapter selected that event and checked its exact Kafka record.
These observations were diagnostic evidence only. They did not establish complete local
resilience or production certification. No current workflow supports this Pod-reassignment test.

The report links every prerequisite snapshot, the pre-delete UID recheck,
`target-delete-observation.json`, `account-transition.json`, and
`account-publication.json`. The delete observation is a schema-versioned,
run-owned record: it contains the target Pod UID, the replacement outcome (or
an explicit `not-found` outcome), the replacement UID when one exists, and the
fact that the original UID is absent. A `replacement-pod` outcome must also
identify that replacement UID in the after-Pod snapshot; a `not-found` outcome
must prove neither the original name nor UID remains. The raw delete log remains
useful for incident diagnosis, but it is not the machine-readable recovery proof.

The publication artifact uses schema version 2. It is emitted only after the
shared verifier succeeds and records the expected contract plus the actual
Kafka observation: partition, offset, broker timestamp, event identity/type,
and SHA-256 digests for the key, payload, complete headers, and canonical
`headers_json`, together with each exact-record check. It deliberately does
not retain raw payload bytes or unredacted headers. A later consumer can
reconstruct the observation chain without trusting an unlinked
`exact_kafka_record=true` flag or a caller-supplied expected value.

The provenance boundary is intentionally layered:

```text
runtime fingerprint  = source-controlled deployment manifests, schemas, connector registration,
                       and phase inputs that shape the retained namespace
image-lock proof      = the retained PASS identity from registry-image-lock, matched to
                       the exact local-images.lock bytes before any observer or Pod mutation
verifier fingerprint = CDC selection/publication rules, fixture contract, and evidence checks,
                       including selected observer/contract paths and content digests
diagnostic evidence   = a new report produced by the current verifier against the retained runtime
```

較好的後續設計不是關閉 provenance，而是把 fingerprint 分成更精準的 scope。只有 runtime
fingerprint 變更才要求重新建立部署；verifier fingerprint 變更會要求重新執行 focused
diagnostic，並在 `provenance.json` 記錄 retained/current verifier fingerprints 與
`verifier_signature_changed`。contract adapter 的 canonical path 與 SHA-256 也會寫入
`provenance.json`；observer 或 contract 內容、path/override 改變時，fingerprint 必然改變，
而且目前 contract 仍會在 observer/Pod mutation 前執行並要求固定 success marker。這保留
fail-closed correctness，也避免把「新的 verifier 通過」誤寫成「舊的 diagnostic report 仍然有效」。

Focused preflight 不只比較檔案 fingerprint：它必須讀取 retained
`phases/registry-image-lock/result.json`，確認 status 是 `PASS`、output identity 是
`sha256:<sha256(local-images.lock)>`，並再次核對 namespace 實際 workload image。這個
上游 evidence binding 讓 generated image lock 不會被呼叫端悄悄替換。Worker-loss report
目前使用 schema version 2；schema 1 envelope 不會被自動升級或接受。

Focused verdict 也使用 schema version 2，並將實際執行的 observer 與 contract script
複製到該次 diagnostic 目錄（`verifier-observer.sh`、`verifier-contract.sh`）。報告保留
canonical path、內容 SHA-256 與相對 evidence file；後續查驗以副本的 digest 為準，不依賴
工作樹中仍存在的外部檔案。副本只作為可攜式 audit evidence，執行時仍使用已解析且先前
fingerprint 過的 canonical script，避免 script 內部以自身目錄載入 shared library 時改變
語義。

## Final Risk publication contract

Issue #126's completed, retained **historical evidence** establishes that the original
post-cutover Risk path published real Admission/outbox -> Debezium ->
`matching.commands` records with an explicit partition and exact payload bytes,
and that the former combined Risk/Kafka Connect restart/equivalent-replay test passed
for its recorded source. S5 has retired that separate operator and its Job.
The current RM-1 Jupiter entry checks a deployed command-topic path, while the
Risk service and CDC tests separately own replay/idempotency and delivery/recovery.
Neither recreates the former combined restart/replay proof on the current source.
The generic Compose Risk fixtures here preserve transport coverage, not the retired
historical test's complete acceptance.

## GitHub Actions coverage

`Java CI` includes Query-service paths, runs repository-wide `staticAnalysis`, and executes the full
Java test suite, including Account/Risk transaction tests and the narrow Query duplicate-safety
regressions.

`CDC CI` checks the GitHub checkout SHA, connector ownership/no-direct-producer contracts,
the shared verifier Interface, Matching Kafka contracts, and the live Compose CDC scenarios.

`Flyway CI` remains required because this change adds the Risk migration
`V10__record_cdc_delivery_observations.sql` and the strict artifact-route `V11__require_admission_artifact_route.sql`
under the shared Flyway service convention. The migration contract gate must pass
`./gradlew -q :tools:dependency-tests:test`; the PostgreSQL smoke gate must run
`./gradlew -q verifyPostgres`, and Java CI must pass
`com.simplematch.riskservice.store.RiskServiceFlywayMigrationTest`.

The PR is not ready until the latest head has successful Java CI, CDC CI, and Flyway CI results.

## TDD evidence

The reusable CDC Interface and Query duplicate behavior were introduced as vertical tracer bullets.
On the Red head `f2554bc77c1807f753f586310fe2e7eee8961524`, CDC CI #122 failed because
`cdc_read_outbox_probe` did not yet exist, while Java CI #159 passed static analysis and then failed
`equivalentAccountDuplicateAdvancesTransportProgressWithoutSecondProjection` with
`QueryProjectionGapException`. The subsequent implementation is accepted only after the same public
seams and the complete quality gates turn Green.

## Local verification

Run the focused checks first:

```bash
./gradlew :services:account-service:test \
  --tests '*AccountReservationApplicationServiceTransactionTest'
./gradlew :services:risk-service:test \
  --tests '*OrderAdmissionApplicationServiceTransactionTest'
./gradlew :services:query-service:test \
  --tests '*JdbcQueryProjectionStoreTest'
./gradlew :tools:dependency-tests:test :tools:recovery-evidence-verifier:test
git diff --check
```

Then run the live transport fault test with Docker and Java 25:

```bash
./gradlew verifyCdc
```

Follow the [Docker preflight](../../development/development-workflow.md#deployment-tests) before starting the containers.
Each profile creates a new run-owned network and containers. Kafka and Connect use dynamically
selected loopback ports that remain bound to their containers across real stop/start faults.
The live task always executes again. Normal build and dependency caches remain available.
JUnit assertions verify the source fingerprint, actual Kafka publications and exact removal of
run-owned containers, volumes and network. The test produces no separate JSON PASS verdict.
Bounded intermediate recovery observations may still be stored for pre-send auditability and
failure diagnosis under `tools/dependency-tests/build/reports/dependency-tests/cdc/<run-id>/`.
This is dependency transport evidence. It does not establish a complete application path or
Kubernetes recovery certification.

**Historical only (before Issue #202 P5b).** The former 62-phase aggregate could retain a
source-compatible namespace for a focused Risk CDC diagnostic. That diagnostic checked
namespace/run-id ownership, the image lock, deployment inputs, the observer fixture, and
scoped runtime/verifier fingerprints. It checked deployed Risk CDC outbox publication,
lag transitions, Actuator freshness, log redaction, and cleanup.

P5b removed the aggregate and changed the runtime fingerprint. No current command can
produce the compatible retained `run-context`. Issue #202 therefore retired the focused
continuation, observer, and Shell-only tests. Do not execute commands from historical
reports. Historical `FOCUSED_DIAGNOSTIC` verdicts cannot establish current-source
acceptance. For current CDC transport checks, run `./gradlew verifyCdc`. That task does
not validate the retired Kubernetes Risk CDC telemetry scenario.

Finally run the repository Java quality gate:

```bash
./gradlew --no-daemon staticAnalysis
```

The completed #126 `matching.commands` evidence is historical support for #92,
not a reusable PASS for a changed source. For a change to the currently retained
Risk/CDC contracts, run their current source-aligned verification owners.
The original combined Risk/Kafka Connect Pod restart and equivalent-replay gate
cannot be re-run through the retired operator; its lost scope is recorded in S5.
