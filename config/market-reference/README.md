# Approved Market Reference artifacts

The offline builder writes Standard final directories under `approved/YYYY-MM-DD/` and
independently approved Local 5/400 final directories under `approved/local/YYYY-MM-DD/`. Each
contains canonical JSON, an external checksum, approval evidence, and a delivery manifest. Do not
place preliminary candidates or unapproved Local derivations in either approval tree.

These are the current dual-profile builder interfaces, not the final architecture.
ADR-0018 accepts one five-owner / 400-book target across deployment environments.
Retirement of the Standard selection and its separate approval path remains unverified.
Preserve previously approved artifact bytes and their exact identities as historical evidence.

No sample final artifact is committed here. A checked-in sample could be mistaken for an approved trading-day authority; tests instead use the shared fixture under `shared-java/market-reference-contract/src/test/resources/market-reference-fixtures/`.

## Run the builder

The entry point is `:tools:market-reference-builder:run`. The builder supports four commands:

- `candidate` creates a review-only D-1 artifact. It contains the instrument universe, eligibility,
  stable routing, and review summary, but is not deployable.
- `final` creates the approved trading-day artifact after source, checksum, eligibility, capacity,
  and operator-approval checks pass.
- `derive-local` computes a five-way policy from existing approved Standard FINAL facts, producing
  review-only FINAL-shaped bytes without an approval report or delivery plan.
- `approve-local` verifies the reviewed Local bytes, original parent, and explicitly approved
  checksum before separately retaining a Local FINAL with real operator approval evidence.

The builder accepts exactly one source mode: `--source-dir` for a previously captured source set, or
`--fetch-live` for the official TWSE and TPEx endpoints. A source directory must contain these five
files:

```text
twse-companies.json
tpex-companies.json
twse-daily-limits.json
tpex-daily-limits.json
twse-trading-calendar.json
```

### Candidate from a captured source set

```bash
./gradlew :tools:market-reference-builder:run \
  --args='candidate \
    --trading-day 2026-08-11 \
    --source-dir /secure/captures/2026-08-11 \
    --output-dir /secure/market-reference-review'
```

The candidate is written below:

```text
/secure/market-reference-review/preliminary/2026-08-11/
├── preliminary_market_reference_candidate.json
├── candidate-content.sha256
└── candidate-review.json
```

Use `--previous-artifact /secure/market-reference/approved/YYYY-MM-DD/market_reference.json` when
the route-diff review should compare against the previous approved artifact.

### Final artifact from official live sources

The following 2026-08-11 invocation is retained to illustrate the original live-source
workflow, **not** as a command to rerun for that historical trading day. For a current
live build, substitute the actual trading day that matches the source retrieval date;
FINAL rejects a TWSE daily source retrieved on a different day. To reproduce
2026-08-11, replace `--fetch-live` with
`--source-dir /secure/captures/2026-08-11` only when that complete captured source
set and its original provenance are available. A historical approved directory is
immutable; do not overwrite an earlier approval.

```bash
./gradlew :tools:market-reference-builder:run \
  --args='final \
    --trading-day 2026-08-11 \
    --fetch-live \
    --approved-root /secure/market-reference/approved \
    --approved-by trading-operator'
```

`final` requires `--approved-root` and `--approved-by`. Add `--previous-artifact` when a previous
approved artifact exists. If the final artifact exceeds 900 KiB, also provide a digest-pinned OCI
data image with `--oci-data-image registry.example.com/market-reference-data@sha256:<64-hex-digest>`.
The final command writes the canonical JSON, external checksum, approval report, and delivery plan
under the approved trading-day directory.

The builder prepares the artifact and delivery plan; it does not apply a Kubernetes ConfigMap or OCI
overlay and does not open the market. Apply the reviewed delivery to Risk and all Matching workloads
using the platform deployment procedure.

### Local 5/400 derivation and independent approval

Use the already approved Standard FINAL; the immutable 2026-08-17 reference is retained under
`tools/market-reference-builder/config/market-reference/approved/2026-08-17/`.
Derivation does not re-fetch official sources, modify the Standard bytes, or reuse its approval.

```bash
./gradlew :tools:market-reference-builder:run --args='derive-local \
  --trading-day 2026-08-17 \
  --source-artifact /absolute/path/to/standard/2026-08-17/market_reference.json \
  --expected-parent-sha256 7c6f567d824706b706dae6d0121c4c73f8d290f83959e5c4922190df1c5eefdf \
  --output-dir /absolute/path/to/local-review'
```

Inspect `local-review/2026-08-17/`: `market_reference.json`,
`market_reference.sha256`, and `derivation-review.json`. Confirm the parent identity, all
1,929 eligible routes, loads `386/386/386/386/385`, new Local checksum, identical market
snapshot/rules/official provenance, and `PENDING_OPERATOR_APPROVAL` status. The review is
**not deployable**, even though the approved market facts retain their FINAL release-state field.

Only after a real operator independently approves the **new exact Local checksum**:

```bash
./gradlew :tools:market-reference-builder:run --args='approve-local \
  --trading-day 2026-08-17 \
  --source-artifact /absolute/path/to/standard/2026-08-17/market_reference.json \
  --expected-parent-sha256 7c6f567d824706b706dae6d0121c4c73f8d290f83959e5c4922190df1c5eefdf \
  --review-dir /absolute/path/to/local-review/2026-08-17 \
  --expected-sha256 APPROVED_LOCAL_SHA256 \
  --approved-root /absolute/path/to/config/market-reference/approved \
  --approved-by ACTUAL_OPERATOR_ID'
```

This verifies the reviewed bytes against an independent recomputation from the approved parent
and retains `approved/local/2026-08-17/` with a new `approval-report.json`, parent-linked
`derivation-review.json`, and delivery manifest. Existing approved directories are not
overwritten. For later dates `--previous-artifact` may point only to the earlier approved
**Local** artifact to retain still-eligible routes; a Standard previous policy is rejected.
For all derivations, obtain `--expected-parent-sha256` from the separately approved Standard
artifact identity, not by blindly trusting mutable source-adjacent checksum files. The initial
2026-08-17 parent SHA is additionally pinned by the builder. After the baseline, a previous
approved Local artifact is **mandatory** for subsequent Local trading days: supply both
`--previous-artifact /path/to/previous/local/market_reference.json` and
`--expected-previous-sha256 APPROVED_PREVIOUS_LOCAL_SHA256` from its independent approval
record. The builder verifies both immutable history inputs before retaining prior assignments.
For subsequent days, the operator must select the latest earlier approved Local artifact
in the `approved/local/YYYY-MM-DD/` tree and independently verify its exact checksum
before deriving/approving the next day. The builder verifies the specified predecessor
checksum and records its exact identity for review and audit; it does not discover or
certify the latest version across potentially separate approval roots.
Do not execute `approve-local` using a made-up operator identity or without their approval.
Actual deployment, five-owner readiness and Kafka admission belong to subsequent Gates.

### Gradle cache setting

`GRADLE_USER_HOME=/tmp/simplematch-gradle-cache` is not required by the CLI. Omit it when the default
Gradle user home is writable:

```bash
./gradlew :tools:market-reference-builder:test
```

In a restricted environment where the default Gradle cache is read-only, prefix the command with a
writable cache location:

```bash
GRADLE_USER_HOME=/tmp/simplematch-gradle-cache \
./gradlew :tools:market-reference-builder:test
```

The same prefix can be used with the `run` commands above. This setting changes only Gradle's cache
location; it is not a Market Reference configuration value.
