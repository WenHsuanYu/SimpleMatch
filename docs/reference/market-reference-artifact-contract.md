# Market Reference Artifact contract

`market_reference.json` is one canonical JSON envelope shared by Risk and every Matching owner. It
is a startup input, not a Kafka record, database row, or runtime lookup result.

## Identity and envelope

The artifact's identity is:

```text
artifactIdentity = YYYY-MM-DD + ":" + contentSha256
contentSha256    = SHA-256(exact canonical UTF-8 JSON bytes)
```

`contentSha256` is a lowercase 64-character value **computed automatically** by the builder,
then delivered in a separate `market_reference.sha256` file. It identifies the exact
session configuration across Risk, Matching and Kafka replay, not a human approval or an
external source authority. It is not embedded in the JSON, avoiding a self-referential
checksum. Java and Native verify it at startup.

| Envelope section | Responsibility |
| --- | --- |
| `metadata` | Schema/release version, trading day, routing algorithm version, and source provenance. |
| `marketRules` | Reusable Phase 1 TWD rules, including the 1,000-share board lot and normalized tick table. |
| `marketSnapshot` | Complete company-registry instrument universe, eligibility/reason, market rule, and final price bands. |
| `routingPolicy` | Fixed topology and the one eligible-instrument-to-partition assignment set. |

`FINAL` requires all daily reference/limit prices, one route per eligible instrument,
and no route for an unsupported one. `PRELIMINARY` remains rejected at runtime but is
not emitted by the simplified daily builder.
The sole runtime profile `LOCAL_5_400` requires 5 partitions and at most 400
instruments per owner. Incompatible artifact routing dimensions fail startup
validation. Historical Standard/Local artifacts remain unchanged as retained fixtures;
they are not input dependencies for a new daily build.

## Deterministic per-day routing

The algorithm version stays `stable-least-loaded-v1` to preserve the existing runtime
wire identity. For **every day independently**, eligible instruments sort by
`(venueMic, symbol)` and go to the least-loaded partition; ties choose the lowest
partition ID. No previous-day Artifact or routing state is consulted. At most
2,000 eligible instruments can be assigned across the 5 × 400 Local topology.
The artifact keeps facts and assignments in separate validated sections.
During the same trading session the routes are immutable; a new session may use
different assignments.

## Verification implementations

`shared-java:market-reference-contract` owns the canonical codec, checksum, structural validation,
and stable allocator. Its fixture is also consumed by
`matching-engine`'s native `MarketReferenceArtifactLoader` test. The native loader rejects an
invalid checksum before attempting JSON parsing, and rejects a non-final or mismatched trading-day
artifact before a Matching owner may start.

Risk startup wires the shared validator through
[RiskDailyArtifactConfiguration](../../services/risk-service/src/main/java/com/simplematch/riskservice/config/RiskDailyArtifactConfiguration.java).
The [Matching process](../../matching-engine/src/matching_main.cpp) also loads and validates the
mounted artifact before starting its runtime. This contract supplies their shared input and
fail-closed validation rules; the builder's successful output alone does not prove workload
readiness. Source-specific implementation and verification evidence is indexed in the
[capability inventory](../status/archive/phase-1-capability-inventory.md).

## Retention and delivery

A daily build writes one non-overwritable directory below:

```text
config/market-reference/approved/local/YYYY-MM-DD/
├── market_reference.json
├── market_reference.sha256
└── delivery/
    └── manifest.yaml
```

Risk and Matching load identical immutable daily bytes at startup; neither derives
routes at runtime. Prior-day artifacts and human approval reports are not required
by the current builder, although historical files remain preserved.

The builder chooses delivery only after re-verifying the exact bytes and external checksum:

- at or below 900 KiB, it emits an immutable Kubernetes ConfigMap with binary artifact and checksum
  entries;
- above 900 KiB, it requires a digest-pinned OCI data image and writes its payload/Containerfile
  contract beside the delivery manifest.

Both forms expose `/etc/simplematch/market-reference/market_reference.json` and its sibling
checksum file. The generated manifest is an artifact-delivery fragment for the Risk and Matching
workloads. Applying the complete workload, dependency, and readiness configuration belongs to the
[local certification workflow](../verification/local-production-like-certification.md) and the
[deployment specifications](../../services/docs/platform/deployment.md), rather than the builder.
