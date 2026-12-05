# Issue #210: Native Magic Numbers Remediation — 2026-11-27

This record covers one source-aligned Magic Numbers batch on local `master`.
The fixed starting HEAD was
`530587e0b3d1ea1568b35108a3179b660cbf7c1e`. The scope is private
compile-time constants in four Native C++ source files. No repository-wide
Clang-Tidy policy change, deployment, or Hosted CI result is claimed.

## Measurement and acceptance

The LLVM 21.1.8 full messaging compilation database contains 33 tracked
handwritten translation units and three generated Protobuf TUs. Both the
before and after full `run-clang-tidy` scans covered exactly **33/33**
handwritten TUs, excluded generated entry points, exited zero and reported
no Clang parser errors. Source files, compilation database and analysis
logs are fingerprinted in the run-owned ignored evidence directory:

`out/verification/clang-tidy-210-magic-20261127/`

One unique diagnostic is identified by `(repository-relative source,
line, column, full combined check tag)`; warnings in shared project
headers are deduplicated across TUs. Do not count the two overlapping
magic-number check names as separate warning sites.

| Metric | Before | After | Delta |
| --- | ---: | ---: | ---: |
| Handwritten TUs analyzed | 33 | 33 | 0 |
| Unique diagnostic sites, all checks | 855 | **824** | **-31** |
| Owned warning emissions | 3,633 | **3,602** | -31 |
| Combined check tags | 34 | 34 | 0 |
| Combined Magic Numbers unique sites | 459 | **428** | **-31** |
| New normalized warning identities | — | **0** | 0 |

No other check's unique count increased. The full 824-site ledger is
retained as `after-sites.csv`, with per-check differences in
`after-per-check.csv` and log hashes in `final-summary.json`.

## Complete Magic Numbers fix-it suitability assessment

We exported Clang-Tidy fixes over all **33** handwritten TUs with only
`cppcoreguidelines-avoid-magic-numbers` and
`readability-magic-numbers` enabled. The magic-only export contained
**639 emitted diagnostics with zero replacement-bearing proposals**.
This is consistent with the checkers' role: they can find an unexplained
literal but cannot infer a trustworthy domain name or decide whether a
value belongs in a production contract or an independent test oracle.

The restricted `clang-tidy -fix` operation was also executed on
`matching-engine/src/market_reference_artifact.cpp`. It produced zero
replacements; source SHA-256 was identical before and after. Thus the
following code changes were **manually reviewed**, not tool-generated
fix-its. No arbitrary bulk literal replacement, `-fix-errors`, blanket
`NOLINT`, or analyzer-policy exclusion was used.

The complete **459-site, source/line-level triage inventory** is in
[`native-clang-tidy-210-magic-numbers-20261127-sites.csv`](native-clang-tidy-210-magic-numbers-20261127-sites.csv).
Its categories are deliberately provisional for sites not changed:

| Initial cohort | Sites | Disposition |
| --- | ---: | --- |
| Reviewed private production formats and checksum invariants | 31 | Named constants implemented |
| Test fixtures, independent expected values and benchmark inputs | 365 | Retain pending per-site independent-oracle review |
| Public headers and ABI/capacity-sensitive types | 13 | Defer until API and layout review |
| Other production protocol, configuration, Lease or Kafka values | 50 | Defer until the relevant public contract seam is verified |
| **Total** | **459** | Every initial site accounted for |

## Source changes and RED→GREEN

The changed functions operate on UUID text, SHA-256, deterministic
identity encoding and state checksum. New definitions are private
`constexpr` values or values derived from the existing public type.

| File | Magic sites resolved | Invariant |
| --- | ---: | --- |
| `deterministic_matching_core.cpp` | 12 | Hex digits, symbol capacity, UUID positions, Open Barrier, checksum seed |
| `partition_replay_coordinator.cpp` | 10 | SHA-256 length, UUID layout, nibble mask and fingerprint buffer |
| `matching_event_encoder.cpp` | 6 | UUID separator bytes and text size; nibble mask; eight-bit octet encoding |
| `market_reference_artifact.cpp` | 3 | SHA-256 hex/digest lengths and low nibble |
| **Total** | **31** | No public headers or unrelated source files edited |

The symbol capacity is derived from the existing `CoreInstrument` storage.
The checksum constants preserve the project's original seed, FNV prime
multiplier and octet width without asserting that the seed is the
canonical FNV-1a offset basis. The SHA-256 fingerprint buffer retains its
terminating byte, and UUID separator positions remain unchanged.

The static-analysis **RED** was 31 current warnings at reviewed
source locations. Before any modification, the existing public-seam
CTest set for the four owning components was **63/63 PASS**. This is a
behavior-preserving named-constant refactor, so a fabricated test of
private constant names would provide no independent regression value.
The four source files each reached **zero Magic Numbers warnings** in
focused source-aligned checks after the change. The 33-TU final scan
proved the complete 459 → 428 reduction without introducing new
diagnostic identities.

The existing tests protect public behavior: UUID and symbol validation,
byte-for-byte Kafka event fixture encoding, replay determinism,
MarketReferenceArtifact checksum validation and state-checksum evolution.
The tests' literal inputs, expected values and fixture bytes were not
rewritten to import the new production constants. Source inspection
confirmed the original numeric values and branch conditions were kept.

## Verification and limitations

- Google changed-line clang-format and `git diff --check`: PASS.
- Final source SHA manifest: PASS, exactly the four reviewed `.cpp` files
  changed among tracked Native inputs.
- Native Debug build: PASS; full CTest: **213 PASS, 2 SKIP, 0 FAIL**.
- Native ASan/UBSan build: PASS; full CTest: **213 PASS, 2 SKIP, 0 FAIL**.
- Before-change focused public CTests: **63/63 PASS**; after-change
  focused public CTests: PASS (part of the 213 passed in the final suite).
- Strong externally defined symbol names in the existing
  `matching_ingress` and `matching_messaging` static libraries match
  the pre-change build exactly. This supports API stability but is not
  a complete binary-compatibility proof.

The two CTest SKIPs are the standalone real Kafka Broker fixture tests.
This batch does not claim an independent real-Broker, TSan, Hosted CI,
Kubernetes, or `verifyAll` certification run.

## Retrospective

The large Magic Numbers count is dominated by test literals. Renaming
these without an independent oracle would reduce warnings at the cost
of test credibility. The successful process was to classify source
semantics first, extract a bounded set of private production constants,
and use complete source-aligned before/after analysis and existing
public tests as the independent acceptance owners.

One tool-economy lesson is that a Magic Numbers `--export-fixes` scan
can have hundreds of diagnostics but no replacements. A cheap single-TU
preview can establish that automation is unsupported before a full
export; the full 33-TU export was still performed here because the user
requested a comprehensive suitability assessment. A future version of
the existing Native triage tooling could report replacement counts
directly from the exported YAML and compare source-aligned unique
warning identities, without modifying the report-only CI gate.

The prior temporary `abi-probe` and `default-result-asan` executables
were explicitly checked and remain absent. No temporary test source,
helper or fixture was added in this batch. Further per-site decisions
require evidence: 824 advisory sites are not 824 confirmed defects.

The next risk-ranked waves are recorded in
[`native-clang-tidy-issue-210-remediation-20261127.md`](../../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md).
Issue #210 remains OPEN pending its full reviewable per-site
adjudication, not merely a reduction in warning count.
