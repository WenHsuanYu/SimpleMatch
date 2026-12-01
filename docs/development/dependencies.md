# Dependencies

## Java and Gradle

This repo's Java dependencies use an explicit ownership model.

- [gradle/libs.versions.toml](../../gradle/libs.versions.toml) owns plugin
  versions, BOM coordinates, and non-BOM dependency versions. Libraries managed by Spring Boot or
  Spring Cloud use versionless catalog aliases; their version is resolved only through the applied
  BOM.
- `simplematch.java-conventions` supplies the Java 25 toolchain, JUnit platform, Mockito agent,
  blocking Error Prone checks, and dependency locking to every Java module. Error Prone ignores generated
  sources and is disabled for any
  `compileGeneratedJava` task.
- `simplematch.java-quality` adds blocking Checkstyle, PMD 7.24.0, and SpotBugs where the module has
  production Java sources that require those checks.
- `simplematch.spring-service` owns common Spring Boot and Spring Cloud native Gradle BOM platforms,
  plus narrow Lombok wiring. JDBC, Kafka, gRPC, QuickFIX/J, and Flyway remain in the service build
  that uses them.
- `simplematch.protobuf-contracts` exports the Spring Boot BOM with its protobuf/gRPC API
  dependencies, so generated contract consumers resolve the same BOM-managed library versions
  without catalog duplication.
- `simplematch.protobuf-contracts` owns the shared protobuf source set and gRPC Java generation
  configuration.
- Protobuf contracts opt into the PMD design gate through `simplematch.java-quality`; their
  historical conventions-only Checkstyle/SpotBugs lifecycle remains disabled to avoid treating
  generated contract support code as service quality scope.
- `simplematch.flyway-service` owns service identity, derived migration locations, owner schema
  wiring, and stable root Flyway task aliases.
- Shared modules under `shared-java/*` are not opted into Lombok by default.
  Follow the [Spring Boot conventions](development-workflow.md#spring-boot-conventions) for Lombok usage.
- For local validation, prefer `./gradlew -q <task>` to keep routine Gradle lifecycle output out of
  the console. `-q`
  does not hide failures, compiler diagnostics, test failures, or tool warnings. CI retains
  `--stacktrace` for failure diagnosis.
- After changing dependency wiring, validate with a focused module compile or test before running
  broader static analysis.
- Query Redis security tests use Testcontainers core as a test-only dependency.
  Versionless catalog aliases use the Spring Boot BOM. Run `./gradlew -q :services:query-service:redisSecurityTest` with Docker and OpenSSL.
  JUnit owns private temporary certificates and credentials. Testcontainers provides Redis startup, mapped ports, and readiness.
  JUnit closes the containers after the suite, including setup failures.
- Query PostgreSQL contracts use Testcontainers PostgreSQL as a test-only dependency.
  `:services:query-service:test` runs the canonical PostgreSQL-backed JDBC and HTTP tests.
  `:services:query-service:postgresJdbcTest` depends on that task without running a second suite.
  Testcontainers owns the disposable database and Flyway applies Query migrations.
  Migration, reset, and HTTP tests retain their existing fixture boundaries. Docker remains
  required for database-backed tests. Neither entry falls back to H2 or skips assertions.
- `tools/query-evidence-verifier` evaluates retained Query certification JSON with Jackson.
  JUnit tests its evidence interface and command exit status.
  It uses the existing version catalog and BOM, outside the Query service runtime.
  Run `./gradlew -q :tools:query-evidence-verifier:check` without Docker.
- `services/query-service` owns the CQRS read-side runtime dependencies: the shared market-reference
  contract, Spring JDBC, Kafka, Redis, Web, and the service-owned Flyway plugin. Its PostgreSQL
  datasource is supplied by the shared `simplematch-config` auto-configuration, not by a second
  datasource implementation.
- Flyway dependencies are versionless catalog aliases and resolve exclusively
  through the Spring Boot BOM. `protoc` remains explicitly versioned because the protobuf BOM does
  not manage the compiler artifact. The Flyway Gradle plugin remains an explicit build-tool
  artifact, aligned with Spring Boot 4.1's Flyway line, because the BOM has no constraint for that
  plugin artifact.
- The retained legacy `services/marketdata-streamer` module uses the shared PostgreSQL datasource, Spring JDBC, and the
  service-owned Flyway plugin. Its existing `test` task includes a disposable PostgreSQL 18.4
  and Kafka 4.4.0 fixture for durable acceptance and listener retry. Docker is required for
  that integration test; it does not substitute H2 or a mock broker. ADR-0018
  retires this separate Streamer from the accepted runtime target. The module's
  continued presence and historical tests are not global cutover evidence.
- Database-backed service tests use isolated PostgreSQL databases through Testcontainers.
  Pure validation and dependency-error cases use mocks; configuration-only tests open no connection.
  H2 dependencies and runtime compatibility are removed. Historical migration SQL remains versioned.
  The [cutover record](../plans/archive/h2-removal.md) distinguishes source changes from completed execution.


The former `QueryCollectorPostgresContractTest` and its Python/SQL selection script were
retired under Issue #202. The selected Jupiter Query scenario observes actual FIX-backed
orders and executions. The service HTTP/JDBC tests retain cross-account authorization
and parent identity checks. The old independent scratch-fixture SQL selection is not repeated.

### Updating dependency locks

The repository tracks each Java module's `gradle.lockfile` and the root and included-build
`settings-gradle.lockfile` catalog locks.

For a lock issue, resolve the affected module with `--update-locks`.
For example, update the PostgreSQL driver lock for Query Service with:

```bash
./gradlew -q :services:query-service:dependencies --update-locks org.postgresql:postgresql
```

Review the lockfile diff for changes to the selected dependency and any required transitive dependencies.
Treat version catalog or BOM changes as separate dependency changes.

For an intentional full refresh, run `--write-locks` on the projects whose configurations need new lock state.
For example, refresh all resolved locks for Query Service with:

```bash
./gradlew -q :services:query-service:dependencies --write-locks
```

When upgrading the Gradle wrapper, update the included build's embedded Kotlin resolution through Gradle:

```bash
./gradlew -q -p build-logic dependencies --update-locks 'org.jetbrains.kotlin:*'
```

## Native Dependencies

This repo is primarily a Gradle/Java workspace today.

- The active FIX runtime dependency is **QuickFix/J** in `services/quickfix-gateway`.
- Spring Boot services carry Actuator and the deployed services carry the web runtime required for
  Kubernetes management probes. Query uses port 8086; the other Java workloads expose Actuator on
  port 8080. QuickFIX retains its application-specific `/healthz` and `/readyz` endpoints.
- The root CMake project builds the deterministic `matching-engine` core, command/event codecs,
  partition runtime, replay coordinator, and optional Kafka adapters; the active target does not
  include the retired runtime routing-policy ingress.
- Native dependencies are installed through **vcpkg** using the manifest at `vcpkg.json`.
- The manifest keeps Protobuf as the native core dependency and groups optional capabilities into
  `tests`, `rpc`, `messaging`, `postgres`, `redis`, `json-config`, and `observability` features.
- CMake consumes vcpkg-provided package configuration directly: Protobuf uses
  `find_package(protobuf CONFIG REQUIRED)`, `protobuf::libprotobuf`, and `protobuf_generate()`, while
  GoogleTest uses `find_package(GTest CONFIG REQUIRED)` and the `GTest::` imported targets. Avoid
  mixing vcpkg Config mode with CMake's legacy `FindProtobuf` Module mode or manually rediscovering
  headers and archives that the package targets already describe.
- CMake presets select only the capability features required by each configuration policy. The
  `ci-fast` preset enables the current core test closure. `full-native-dev` also enables the active
  Kafka adapters and their tests. It does not build unused future RPC, database, cache, or tracing libraries.
- `ci-fast` and `ci-sanitize` use the repository-owned `x64-linux-ci` overlay triplet. SimpleMatch
  remains a Debug build for CI correctness checks, while vcpkg builds third-party target and host
  dependencies as Release-only packages to reduce cold-cache work. Local `dev-debug` and
  `full-native-dev` continue to use vcpkg's standard `x64-linux` triplet semantics.
- Each preset uses its own build tree and default manifest-mode `vcpkg_installed` directory. Binary
  packages may still be shared through the external vcpkg binary cache, so installation isolation
  does not require recompiling an unchanged package ABI.
- GitHub Actions includes `vcpkg.json`, `CMakePresets.json`, and repository triplet files in the
  binary-cache key. A triplet policy change therefore creates a new outer cache generation; vcpkg's
  own package ABI checking remains the finer-grained validation inside that restored cache.

### Verified vcpkg tool image (Local build and promotion boundary)

The `vcpkg-glibc` executable is the **vcpkg package-manager CLI**, not the GNU C runtime and not a
vcpkg binary package. The vcpkg *port binary cache* and `VCPKG_DOWNLOADS` do not cache this bootstrap
tool. GitHub Releases availability therefore remains a separate CI dependency when running
`bootstrap-vcpkg.sh` in a fresh checkout.

`deploy/docker/Dockerfile.vcpkg-builder` builds an isolated Linux/amd64 Ubuntu 26.04 toolchain
image from a pinned Ubuntu OCI digest, the vcpkg registry tag `2026.07.29` (commit
`9e593bb18ea69cc5095e012465dcd675a822ed0d`), and its verified `2026-07-27` vcpkg CLI.
The authoritative Linux glibc CLI SHA-512 is read from
[`microsoft/vcpkg` tool metadata](https://github.com/microsoft/vcpkg/blob/9e593bb18ea69cc5095e012465dcd675a822ed0d/scripts/vcpkg-tool-metadata.txt).
Bootstrap occurs **only while building the tool image**. The tool checksum, checkout commit and
platform are checked fail-closed; a successfully validated builder can subsequently be reused
without fetching `vcpkg-glibc` again.

Build the tool image locally with the Dockerfile as its own minimal context:

```bash
docker build --platform linux/amd64 \
  --file deploy/docker/Dockerfile.vcpkg-builder \
  --tag simplematch-vcpkg-builder:local \
  deploy/docker
```

To exercise a Native container build using that prebuilt toolchain, supply it explicitly as
`SIMPLEMATCH_NATIVE_BUILDER_IMAGE` to `deploy/docker/Dockerfile.matching`. The Dockerfile verifies
the supplied image's embedded vcpkg checkout and tool checksum and falls back to its original
bounded bootstrap when the argument is not set. The builder is used only in the compilation stage;
the separate runtime image and application ABI must still be verified by the relevant tests.

On hosted Ubuntu runners, Native and clang-tidy must retain their selected compiler and triplet.
`tools/ci/vcpkg_tool_image.py` supports extracting *only* a checksum-verified CLI from a promoted
tool image into an exact-revision vcpkg checkout; it never runs that image's toolchain on the host
or resets a pre-existing binary. It rejects copied symbolic links and non-regular files, installs
the verified executable without replacing a concurrent writer's file, and attempts cleanup of
both run-owned temporary resources even when verification fails. Cleanup errors do not mask the
original verification failure. An existing file with the correct checksum but no executable
permission is rejected without changing its mode or contents. Its `--image` must contain an
actual, published GHCR OCI manifest
`@sha256:` digest. The GitHub release asset SHA-256, the CLI SHA-512 and a **local Docker image ID**
are different identifiers and must never be substituted for a registry manifest digest.

Run `python3 -m unittest discover -s tools/ci -p 'test_*.py' -v` to verify the local
tool-extraction contracts. These tests use isolated fakes for Docker/Git failure cases;
they do not prove actual GHCR retrieval or Hosted runner integration. The existing
`ci-local-resource-lifecycle.yml` runs this Python suite on applicable push/PR changes,
while Native and clang-tidy still use their live vcpkg bootstrap paths.

**Promotion is conditional:** the locally tested image is not published, and the hosted CI jobs
currently use their existing bootstrap paths. If a future change selects reusable-image
acquisition, obtain separate authorization to publish and inspect the actual Linux/amd64 OCI
manifest, then pin its returned digest in each consumer that adopts it (potentially Native,
clang-tidy and the Matching image build). Verify tool extraction on the hosted platform and
enforce network-unavailable bootstrap tests on those adopted paths. Record the Dockerfile source,
base digest, CLI checksum, manifest digest, vulnerability review, and an explicit refresh policy
with the owning Issue. Until then, **zero live CLI bootstrap for an image-reuse path is
unverified/blocked**; it is not a requirement of the selected pinned-bootstrap approach.

### CI-T06 acquisition decision (2026-12-02)

Retain the existing pinned bootstrap in Native CI and the LLVM advisory workflow. Both jobs use
the vcpkg `2026.07.29` checkout at `9e593bb18ea69cc5095e012465dcd675a822ed0d`. For
Linux/x86-64, that checkout's `scripts/bootstrap.sh` obtains the `vcpkg-glibc` checksum from
`scripts/vcpkg-tool-metadata.txt`, verifies the downloaded executable's SHA-512, and rejects
a mismatch before installing it. The verified checksum is
`be59d1fdf3725d2fb4bd1c0b435266726aaff2f87cb2503b775f44fb9b392ab474e6370d7e90e9d07b2c584b7deacc0670f98b477905c2e0d5cba5e01cee93dc`.
The repository's cache covers vcpkg packages and port downloads; neither replaces this CLI
acquisition. A bootstrap outage still fails the affected job.

Actual successful Hosted jobs on 2026-12-01 measured the bootstrap step at **9, 9 and 10
seconds** for Native CI (total job durations **80, 67 and 75 seconds**) and **10, 7 and 9
seconds** for the LLVM advisory (total job durations **1,859, 1,226 and 1,597 seconds**).
These runs used source revisions `47525e400bdaad7d13429084703e304568ca6d64`,
`3b7b9788ec518f9e40d0df46e482bfffa78b8b4e` and
`39565ade3c8a8ed38257a75f8abdca5f7f855cbc`, respectively. See
[Native job 142736301562](https://github.com/WenHsuanYu/SimpleMatch/actions/runs/46673893433),
[LLVM job 142736297062](https://github.com/WenHsuanYu/SimpleMatch/actions/runs/46673893197),
and the corresponding runs `46657334186/46657333884` and
`46642951969/46642951998`. These are previous Hosted executions, not evidence
that the current integration revision passed.

The existing **local**, Linux/amd64 `simplematch-vcpkg-builder:local-20261201` image was
inspected on 2026-12-02: it occupies approximately 1.11 GB uncompressed and contains
the required vcpkg checkout, CLI version `2026-07-27` and exact SHA-512 above.
Four sequential offline, disposable-container checks (version, revision, checksum and
builder GCC version) took **1.06 seconds in aggregate**; its compiler is GCC 15.2 on
Ubuntu 26.04. This only demonstrates locally warm container execution. No remote
manifest digest, Hosted cold image pull, Hosted extraction or Native/LLVM end-to-end
comparison has been verified. Importing the whole builder's compiler into Ubuntu
24.04 Hosted jobs could change compiler, triplet or ABI semantics; the existing
extraction helper deliberately copies only the CLI.

The measured Hosted bootstrap cost does not justify introducing OCI pull and promotion
dependencies for these two jobs yet. Keep `ci-fast` with the `x64-linux-ci` target and
host triplets, and keep `full-clang-tidy-report` with its existing `x64-linux`
semantics and report-only LLVM checks. The optional local builder and
`tools/ci/vcpkg_tool_image.py` remain available for separately verified reuse.

The repeated vcpkg pin is deliberately retained at four directly executable interfaces:
`.github/workflows/ci-native.yml` and `.github/workflows/ci-native-clang-tidy.yml`
each declare `VCPKG_VERSION` and `VCPKG_COMMIT_SHA` for their checkout and cache keys;
`deploy/docker/Dockerfile.vcpkg-builder` and `deploy/docker/Dockerfile.matching` each
declare those as Docker build-argument defaults and also carry `VCPKG_GLIBC_SHA512`.
The Docker builds check the tool-release tag and SHA-512 against the selected checkout's
upstream metadata. Hosted bootstrap reads that same metadata automatically, with no
separate copied checksum in its workflow. These literals are *copies of one reviewed
upstream release choice*, not independent authorities; the upstream tag alone is mutable,
so every consumer verifies the selected full Git commit before consuming the tool in the
build. The Matching Dockerfile's fallback bootstrap runs before its explicit commit and
metadata checks; those checks still gate CMake compilation. This existing ordering is
not changed by the CI-T06 decision.

A plausible single repository source would be a checked-in vcpkg release data file
loaded by both workflows and passed to both Docker builds with `--build-arg` overrides.
That removes some literal duplication but requires new parsing or orchestration for
GitHub Actions and every local or external Docker caller, and changes standalone
`docker build` behavior unless the Dockerfiles retain their own defaults (which
reintroduces duplication). Docker `ARG` values are overridable, not a reliable
repository-wide authority by themselves. The selected upstream
`scripts/vcpkg-tool-metadata.txt` already provides the *CLI* release hash; it cannot
select the Git registry commit that must be checked out first. No native common-source
interface spanning GitHub Actions and Dockerfiles has been established here, and the
small number of consumers plus measured bootstrap cost does not justify an additional
version-loader abstraction.

For a deliberate vcpkg release refresh, the maintainer must perform one reviewed change:

1. Select the upstream vcpkg registry tag and resolve its full immutable commit; inspect
   that commit's official `scripts/vcpkg-tool-metadata.txt` for the Linux glibc tool
   release tag and SHA-512. Keep the tag-to-commit and metadata provenance in the review.
2. Update `VCPKG_VERSION` and `VCPKG_COMMIT_SHA` together in **both** Native workflows
   and **both** Dockerfiles. Update the Dockerfiles' `VCPKG_GLIBC_SHA512` together if
   upstream metadata changes; inspect their fixed tool-release-tag checks too. Do not
   rotate the unrelated LLVM tool pins or Ubuntu base digest without their own evidence.
3. Check that every caller still verifies the actual checkout commit and CLI against
   upstream metadata. Review workflow trigger coverage, binary/download cache keys,
   selected `CMakePresets.json` features, compiler, host/target triplets and vcpkg ABI
   compatibility. Run focused acquisition mismatch checks and relevant actual Native
   build/CTest, analyzer and Docker builder/Matching checks for the changed path.
4. Record exact source, upstream metadata, checksum, cache behavior, job and image
   evidence, and independent review in the owning Issue before accepting the update.
   A future image promotion additionally requires an observed registry manifest digest,
   provenance/refresh owner, cold/warm and rejection evidence, and proof that the
   adopted path does not bootstrap the CLI live.

There is **no `vcpkg-configuration.json` in this baseline**. It is a prospective
vcpkg registry-configuration input, not an existing lockfile or present source of the
CLI/tool revision. Both workflows already list the path in their change triggers and
cache-key inputs; if introduced later, verify its registry baseline and compatibility
with the four selected checkouts and preserve vcpkg's package ABI validation inside
restored caches. No GHCR publication or digest assignment occurred in this assessment.

## Prerequisites

- CMake >= 3.28
- Ninja
- GCC or Clang with C++20 support
- vcpkg ([microsoft/vcpkg](https://github.com/microsoft/vcpkg))

On Linux you may also need system packages required by the selected vcpkg ports or toolchain, such
as `pkg-config`.

## Configure & build

For normal native development, use the `dev-debug` policy:

```bash
cmake --preset dev-debug
cmake --build --preset dev-debug --parallel
ctest --preset dev-debug
```

The main configuration policies are:

- `dev-debug`: current active native development dependencies plus tests, using the standard vcpkg
  Linux triplet.
- `ci-fast`: minimal current dependency closure used by pull-request CI; SimpleMatch is Debug while
  vcpkg dependencies use the release-only `x64-linux-ci` triplet.
- `ci-sanitize`: the `ci-fast` policy with ASan/UBSan enabled and the same release-only dependency
  triplet.
- `full-native-dev`: current native core and Kafka runtime adapters, fixture tools, and tests,
  using the standard vcpkg Linux triplet. Optional future capability features remain available
  in the manifest but are not prerequisites for this verification preset.

All presets inherit the common Ninja and vcpkg toolchain configuration from the hidden
`vcpkg-base` preset. `VCPKG_ROOT` must point to the vcpkg checkout before configuring locally.

## Notes

- `nlohmann-json` is retained under the optional `json-config` feature for planned native JSON
  configuration support; the active native ingress target does not currently require that feature.
- The native ingress target uses the shared Protobuf sources from `proto/` and GoogleTest fixtures;
  it must not introduce a second wire contract.
- Native tests are controlled by `BUILD_TESTING`; presets that enable tests also select the `tests`
  manifest feature so GoogleTest is present when the test targets are configured.
- Protobuf transitive dependencies such as Abseil and utf8-range are carried by the vcpkg-provided
  `protobuf::libprotobuf` target instead of a repository-owned pkg-config fallback.

## Complete Local verification entry

`./gradlew --no-daemon verifyAll` is the complete Local verification entry.
It selects Java suites, local FIX certification, Native CTest, static analysis,
manifest, dependency/Flyway and run-owned Kubernetes checks. The required
native preset is `full-native-dev`. The historical P5a scope failure described
the implementation before S5 P6, not the current task's permanent behavior.
The [2026-11-08 S5 P6 result](../plans/archive/shell-test-reduction-s5.md) records a
successful complete-local run against its pinned source, not a current PASS.
Current-source certification requires the preflight, committed clean build
inputs, disposable run ownership, actual `verifyAllScope` and full `verifyAll`,
with source-aligned evidence and successful cleanup. Do not replace this gate
with focused tasks, exclusions, `--continue` or the retired Shell phase runner.
See the [complete Local runbook](../verification/local-production-like-certification.md#complete-local-verification).
