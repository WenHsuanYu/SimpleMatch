# Daily Market Reference artifacts

The sole current builder command is `build`. Each trading day is independently routed to
the selected five (Local) or fifteen (Staging/Production) Matching owners, without a
fixed per-owner instrument limit. The builder does
not read an earlier trading day's artifact, require a human approval, or accept an externally
approved SHA-256 value. A symbol's owner may change between trading sessions, never during
one session.

The existing historical 2026-08-17 Standard and Local approved artifacts and their reports
are retained unchanged as historical fixtures. They are not prerequisites for building a
new day and the former `candidate`, `final`, `derive-local`, and `approve-local` CLI
commands are retired.

## Build from official source documents

Capture the five official input files for the requested trading day:

```text
twse-companies.json
tpex-companies.json
twse-daily-limits.json
tpex-daily-limits.json
twse-trading-calendar.json
```

From the repository root, provide absolute paths for the source directory and Local
output root. The latter must correspond to the Kubernetes delivery setting
`config/market-reference/approved/local/YYYY-MM-DD/market_reference.json`:

```bash
./gradlew :tools:market-reference-builder:run \
  --args='build --trading-day YYYY-MM-DD --partition-count 5 \
    --source-dir /absolute/path/to/daily-source-capture \
    --output-root /absolute/path/to/SimpleMatch/config/market-reference/approved/local'
```

For a live capture, replace `--source-dir DIR` with `--fetch-live`, using the
actual current trading day. The builder validates official source dates, instrument
eligibility, routing uniqueness and the selected topology. Use `--partition-count 15`
and a separate environment-specific output root for Staging/Production artifacts.
Fifteen-owner runtime deployment is outside this builder change and remains unverified.

Output is immutable within that day:

```text
config/market-reference/approved/local/YYYY-MM-DD/
└── market_reference.json
```

Consumers compute SHA-256 from the actual bytes to identify the snapshot across
Risk, Matching, Query, Kafka command headers and replay.
The builder refuses to overwrite an existing day, including
when the official inputs have changed. The deployment must use the same artifact for
every service in that trading session.

Local verification validates the selected JSON and publishes it as a dated immutable
ConfigMap. Every consumer mounts that version read-only. Publication uses Kubernetes'
native 1 MiB limit; a larger artifact fails rather than switching delivery mechanisms.

The builder prepares all files in a hidden `.YYYY-MM-DD.staging` directory under the
same output root, then atomically publishes the complete day directory. An interrupted
process can leave staging behind but never a partially published FINAL directory.
If staging already exists, the next build fails closed: verify that no builder is
still active, inspect the incomplete files, and only then remove that staging
directory before retrying. Never remove or replace the published day directory.

The offline builder produces the daily snapshot. Deployment publishes the same bytes
using [native ConfigMap creation](../../deploy/k8s/README.md#daily-market-reference)
before starting consumers.

## Verify

```bash
./gradlew :tools:market-reference-builder:test :shared-java:market-reference-contract:test
```

Day-to-day rerouting is independent of prior assignments. Existing Kafka command
journals cannot simply be reused for a new day: a new session requires an explicitly
isolated/reinitialized recovery baseline and downstream generation. The current
single-session recovery contract does not by itself certify continuous multi-day
operation.
