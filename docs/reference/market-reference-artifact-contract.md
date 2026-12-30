# Market Reference Artifact contract

`market_reference.json` is one canonical JSON envelope shared by Risk, Trading Query and every Matching owner. It
is a startup input, not a Kafka record, database row, or runtime lookup result.

## Identity and envelope

The artifact's identity is:

```text
artifactIdentity = YYYY-MM-DD + ":" + contentSha256
contentSha256    = SHA-256(exact canonical UTF-8 JSON bytes)
```

`contentSha256` is a lowercase 64-character value computed from the actual mounted bytes.
It identifies the exact snapshot across Risk, Matching, Trading Query and Kafka replay, not a user
identity, human approval or external source authority. It is not embedded in the JSON.

| Envelope section | Responsibility |
| --- | --- |
| `metadata` | Schema/release version, trading day, routing algorithm version, and source provenance. |
| `marketRules` | Reusable Phase 1 TWD rules, including the 1,000-share board lot and normalized tick table. |
| `marketSnapshot` | Complete company-registry instrument universe, eligibility/reason, market rule, and final price bands. |
| `routingPolicy` | Fixed topology and the one eligible-instrument-to-partition assignment set. |

`FINAL` requires all daily reference/limit prices, one route per eligible instrument,
and no route for an unsupported one. `PRELIMINARY` remains rejected at runtime but is
not emitted by the simplified daily builder.
The routing policy declares only the algorithm version, partition count (5 or 15),
and complete assignments. Incompatible artifact routing dimensions fail startup
validation. New artifacts omit the retired `maximumInstrumentsPerPartition` field;
readers ignore that field alone for historical artifacts and preserve their exact-byte
identity. Historical Standard/Local artifacts remain unchanged and are not input
dependencies for a new daily build. The builder requires an explicit partition count.
Runtime selection uses `FIVE_PARTITIONS` or `FIFTEEN_PARTITIONS` and validates
the declared count. Native Order Book allocation derives from the validated assignments.
Fifteen-owner live deployment and capacity remain unverified.

## Deterministic per-day routing

The algorithm version stays `stable-least-loaded-v1` to preserve the existing runtime
wire identity. For **every day independently**, eligible instruments sort by
`(venueMic, symbol)` and go to the least-loaded partition; ties choose the lowest
partition ID. No previous-day Artifact or routing state is consulted. Routing has
no independent instrument capacity policy.
The artifact keeps facts and assignments in separate validated sections.
During the same trading session the routes are immutable; a new session may use
different assignments.

## Verification implementations

`shared-java:market-reference-contract` owns the canonical Jackson 3 codec, content identity,
structural validation and stable allocator. The codec fixes JSON field order and escaping
independently of application mapper settings. Its fixture is also consumed by
`matching-engine`'s native `MarketReferenceArtifactLoader` test. The native loader rejects
invalid JSON, non-final or mismatched trading-day artifacts and invalid routing before a
Matching owner may start, and computes the content identity from the validated bytes.

Risk startup wires the shared validator through
[RiskDailyArtifactConfiguration](../../services/risk-service/src/main/java/com/simplematch/riskservice/config/RiskDailyArtifactConfiguration.java).
The [Matching process](../../matching-engine/src/matching_main.cpp) also loads and validates the
mounted artifact before starting its runtime. This contract supplies their shared input and
fail-closed validation rules; the builder's successful output alone does not prove workload
readiness.

## Retention and delivery

A daily build writes one non-overwritable directory below:

```text
config/market-reference/approved/local/YYYY-MM-DD/
└── market_reference.json
```

Risk, Matching and Trading Query load identical immutable daily bytes at startup; none derives
routes at runtime. Prior-day artifacts and human approval reports are not required
by the current builder, although historical files remain preserved.

The builder publishes only the canonical JSON bytes. Deployment creates one
`matching-daily-artifact-YYYY-MM-DD` immutable ConfigMap and mounts it directly
read-only at `/etc/simplematch/market-reference/market_reference.json`.
The Risk verifier uses the same object. Publication fails if the name already exists
or the data exceeds the native 1 MiB limit. Retain each object while its session
may recover; never delete and recreate it under the same name.
Applying the complete workload, dependency, and readiness configuration belongs to the
[local certification workflow](../verification/local-production-like-certification.md) and the
[deployment specifications](../../services/docs/platform/deployment.md), rather than the builder.
