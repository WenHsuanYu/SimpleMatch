# Daily Local Market Reference artifacts

The sole current builder command is `build`. Each trading day is independently routed to
exactly five Matching owners, each with at most 400 eligible symbol books. The builder does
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
  --args='build --trading-day YYYY-MM-DD \
    --source-dir /absolute/path/to/daily-source-capture \
    --output-root /absolute/path/to/SimpleMatch/config/market-reference/approved/local'
```

For a live capture, replace `--source-dir DIR` with `--fetch-live`, using the
actual current trading day. The builder validates official source dates, instrument
eligibility, routing uniqueness, five-partition topology and capacity.

Output is immutable within that day:

```text
config/market-reference/approved/local/YYYY-MM-DD/
├── market_reference.json
└── market_reference.sha256
```

The checksum is **computed automatically**, solely to identify exact bytes across
Risk, Matching, Kafka command headers and replay. It is not an operator approval or
source-authority claim. The builder refuses to overwrite an existing day, including
when the official inputs have changed. The deployment must use the same artifact for
every service in that trading session.

Local verification selects the JSON and its sibling checksum, validates both files,
and builds the OCI data image from the captured bytes using
`deploy/docker/market-reference-data.Dockerfile`. This is the only delivery path,
regardless of artifact size. Historical delivery manifests remain archival inputs,
not supported deployment inputs.

The builder prepares all files in a hidden `.YYYY-MM-DD.staging` directory under the
same output root, then atomically publishes the complete day directory. An interrupted
process can leave staging behind but never a partially published FINAL directory.
If staging already exists, the next build fails closed: verify that no builder is
still active, inspect the incomplete files, and only then remove that staging
directory before retrying. Never remove or replace the published day directory.

The builder does not generate deployment manifests, build images, apply Kubernetes
resources, or open a trading session. Deployment owns the OCI image and init container.

## Verify

```bash
./gradlew :tools:market-reference-builder:test :shared-java:market-reference-contract:test
```

Day-to-day rerouting is independent of prior assignments. Existing Kafka command
journals cannot simply be reused for a new day: a new session requires an explicitly
isolated/reinitialized recovery baseline and downstream generation. The current
single-session recovery contract does not by itself certify continuous multi-day
operation.
