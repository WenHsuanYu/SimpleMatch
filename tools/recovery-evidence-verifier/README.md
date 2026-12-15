# Recovery evidence verifier

This module owns reusable Java CDC publication test fixtures and their regression tests.
It uses the project's existing Jackson and JUnit libraries.

## Build and test

```shell
./gradlew :tools:recovery-evidence-verifier:test
```

The Java conventions select the JDK and quality checks.
Java Verification runs the repository-wide `check` lifecycle, which
includes this module's Java tests and test-fixture analysis.
The separate Local Resource Lifecycle CI workflow runs its two selected
Shell lifecycle contracts; it does **not** independently execute
`:tools:recovery-evidence-verifier:test`.

Live CDC callers directly use `CdcPublicationVerifier` and `CdcOutboxProbe` with actual durable outbox facts and structured physical Kafka records, including exact bytes and headers.

## Scope

Fixture tests establish local regression coverage.
They do not establish a new deployed recovery, aggregate certification, or production HA result.
