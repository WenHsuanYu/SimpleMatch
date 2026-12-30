# Daily Market Reference build and deployment

Build one deterministic snapshot per trading day and selected topology.

## Build the current day's artifact

Run one command for the actual Asia/Taipei trading day, with a complete official
source capture or the live TWSE/TPEx endpoints:

```bash
./gradlew :tools:market-reference-builder:run \
  --args='build --trading-day YYYY-MM-DD --partition-count 5 \
    --source-dir /absolute/path/to/captured-official-documents \
    --output-root /absolute/path/to/SimpleMatch/config/market-reference/approved/local'
```

Use `--fetch-live` in place of `--source-dir` when building for the current
day from official endpoints. There is no predecessor input, operator approval,
independent expected SHA-256, or separate preliminary derivation step.

The selected output root matches the Kubernetes default
`config/market-reference/approved/local/YYYY-MM-DD/market_reference.json`.
Output for a day consists of `market_reference.json`.
An existing daily directory must not be overwritten; an attempted second build fails.
The builder writes to `.YYYY-MM-DD.staging` in the same output root before atomically
publishing `YYYY-MM-DD`. If an interrupted run leaves staging behind, verify no build
is active and inspect the incomplete files before removing staging for a retry.
Never remove an already published daily directory for a second build.

Each day's routes are allocated independently by sorting eligible symbols and
assigning them to the least-loaded of five Local or fifteen Staging/Production owners.
The count must be supplied explicitly. Use a separate environment-specific output root
for fifteen partitions; building the artifact does not certify or enable that deployment.
There is no fixed instrument capacity in the Artifact. An instrument
may change owner on a subsequent trading day. Risk and Matching must load the exact
same Artifact during a trading session; the content fingerprint still fences
mismatched command and replay identities.

## Deployment and recovery boundary

Publish the selected raw JSON once as a dated immutable ConfigMap using
[native ConfigMap creation](../../deploy/k8s/README.md#daily-market-reference).
Matching, Risk, Trading Query and the Risk verifier mount that version directly.
Consumers derive their snapshot identity from the mounted bytes. Retain the object
for recovery and do not replace it within a session.

The existing Kafka recovery implementation pins one session to the retained opening
baseline. A different trading day requires its own safe journal/recovery and downstream
generation transition; this new builder does not provide or certify multi-day
session rollover.

Historical approved Standard and Local source artifacts/reports remain unchanged,
but they do not participate in generating current-day routes. See the
[builder guide](../../config/market-reference/README.md) and
[runtime artifact contract](../reference/market-reference-artifact-contract.md).
