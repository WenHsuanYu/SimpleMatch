# Market Reference Artifact contract

`market_reference.json` is one canonical JSON envelope shared by Risk and every Matching owner. It
is a startup input, not a Kafka record, database row, or runtime lookup result.

## Identity and envelope

The artifact's identity is:

```text
artifactIdentity = YYYY-MM-DD + ":" + contentSha256
contentSha256    = SHA-256(exact canonical UTF-8 JSON bytes)
```

`contentSha256` is a lowercase 64-character value delivered in a separate
`market_reference.sha256` file. It is deliberately not embedded in the JSON, which avoids a
self-referential checksum. Java verifies the external checksum before parsing, and the native
loader performs the same ordering before a Matching process can become ready.

| Envelope section | Responsibility |
| --- | --- |
| `metadata` | Schema/release version, trading day, routing algorithm version, and source provenance. |
| `marketRules` | Reusable Phase 1 TWD rules, including the 1,000-share board lot and normalized tick table. |
| `marketSnapshot` | Complete company-registry instrument universe, eligibility/reason, market rule, and final price bands. |
| `routingPolicy` | Fixed topology and the one eligible-instrument-to-partition assignment set. |

`PRELIMINARY` candidates contain the same universe, eligibility, rules, and routing but no final
reference/limit prices. They can never be mounted for startup. A `FINAL` artifact requires those
price facts, one route for every eligible instrument, and no route for an unsupported one.
The selected, environment-bound `STANDARD_15_150` profile requires 15 partitions and at most
150 instruments per owner; `LOCAL_5_400` requires 5 partitions and at most 400 per owner.
Incompatible artifact routing dimensions fail startup validation. The Standard approval and
its exact bytes remain unchanged.
This paragraph describes the present dual-profile validation and retained approvals.
ADR-0018 supersedes the Standard target with one five-owner / 400-book architecture.
Removal of the legacy profile is separate implementation work, not accomplished by this specification.

## Stable routing

The algorithm version is `stable-least-loaded-v1`. On a baseline build, eligible instruments sort
by `(venueMic, symbol)` and go to the least-loaded partition; equal loads choose the lower partition
ID. With a prior approved artifact, still-eligible instruments retain their original partition,
removed instruments disappear, and only new eligible instruments use the least-loaded rule. More
than 2,250 eligible instruments fails the retained Standard build rather than moving routes or growing
partitions. The currently implemented Local profile has its own capacity envelope and independent approval process.

The builder writes a bounded review summary containing partition loads and route changes. The
canonical artifact itself keeps instrument facts and routing assignments in separate sections so a
route cannot be duplicated or disagree in two places.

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

An approved final build writes one non-overwritable directory below:

```text
config/market-reference/approved/YYYY-MM-DD/
├── market_reference.json
├── market_reference.sha256
├── approval-report.json
└── delivery/
    └── manifest.yaml
```

Local FINAL artifacts use the separate non-overwritable
`config/market-reference/approved/local/YYYY-MM-DD/` tree, retaining their own exact-byte
checksum, derivation review, and independent operator approval. Risk and Matching load the
same immutable approved profile-specific bytes at startup; neither derives routes at runtime.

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
