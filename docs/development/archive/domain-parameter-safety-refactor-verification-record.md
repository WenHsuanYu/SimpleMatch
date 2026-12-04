# Domain parameter-safety migration verification record (historical)

## Completion evidence for Issues #39 and #44

The Account Authority and Risk Admission slices were verified on 2026-07-31:

- A source inventory over Account Authority `authority`/`reservation` and Risk Admission `admission`
  production Java reported `completed-slice-wide-members=0` for handwritten constructors and
  methods over seven parameters.
- `./gradlew -q :services:account-service:test :services:risk-service:test --rerun-tasks` passed.
- `./gradlew -q test --rerun-tasks` passed for the repository test suite.
- `./gradlew -q certificationTest --rerun-tasks` passed for the QuickFIX certification smoke gate.
- `./gradlew -q staticAnalysis` passed.
- The completed-slice source inventory recorded no handwritten constructors or methods over seven
  parameters; this is historical refactoring evidence, not a current Checkstyle gate.
- `bash scripts/test-check-markdown-links.sh` passed after the canonical-document and forwarding-page
  update.

The build still emits existing compiler and runtime warnings, including Error Prone
`SelfAssignment` warnings in semantic record constructors; they are warnings, not failed gates.
That historical verification did not claim that later QuickFIX, Market Reference, shared
configuration, or legacy Risk Submission slices were complete; the selected QuickFIX, Market
Reference, and shared-configuration work is recorded separately below.

## Final migration verification for Issues #69–#76

The final source inventory reviewed the selected handwritten production boundaries and found no
member above six parameters. Representative maximums are `PreparedMarketSnapshot` (6),
`PlatformCapabilityValidator` (6), `WalRecord` (5), `PendingAdmissionRecovery` (4),
`PublishedMarketSnapshot` (4), `SourceInstrument` (4), `OrderSessionState` (4), and
`AdmissionResult` (4). The shared capability records and QuickFIX gateway-local property records
are smaller still. The former `PlatformProperties` facade and all in-repository consumers were
removed; no review exception above six parameters was needed at that verification stage.

The external JSON, SQL, FIX, WAL v1, protobuf, Kafka, transaction, idempotency, routing, and
recovery contracts remain unchanged. Codecs and JDBC adapters continue to flatten and rehydrate
those external shapes at their boundaries. The final verification passed the complete Java test
suite, `staticAnalysis`, QuickFIX `certificationTest`, Markdown link checks, graph refresh, diff
checks, and the bad-smell checklist.
