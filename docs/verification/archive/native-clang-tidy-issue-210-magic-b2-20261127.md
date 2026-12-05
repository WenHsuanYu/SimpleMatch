# Issue #210 — B2 production Magic Numbers, 2026-11-27–28

This is a source-aligned, local `master` implementation record. The fixed
starting HEAD is `6f6f7b982dc8bfa4e478e05d3971d0d472d2e6f3` (`Name Native
identity and checksum constants`). Issue #210 remains OPEN. No CI policy,
public header, production Kubernetes resource or registry is changed; no push
or Hosted CI result is claimed.

## Scope and acceptance

The input was the complete LLVM 21.1.8 messaging analyzer scope: 33 Git-tracked
handwritten Native translation units, three generated Protobuf compilation
units excluded as entry points, and diagnostics from project-owned headers.
The compilation database, check configuration, starting Git status, source
SHA-256 manifests, full analyzer logs and resulting ledgers are under the
ignored run-owned evidence directory:

`out/verification/clang-tidy-210-magic-b2-20261127/`

The fresh pre-change analyzer completed 33/33 TUs, with zero parser errors:
824 unique `(repo-relative path, line, column, full combined check tag)`
identities, 3,602 owned diagnostic emissions, 34 combined labels, including
428 Magic Numbers identities. A separate 33-TU Magic-only export confirmed
the same 428 unique locations, distributed as 50 production source locations,
365 tests/benchmarks and 13 public headers.

The final **post-correction** analyzer independently completed all 33/33
entry points against the frozen final source SHA manifest, exited zero,
reported no parser errors and produced exactly the following metrics:

| Source-aligned metric | Before B2 | Final B2 | Delta |
| --- | ---: | ---: | ---: |
| All unique diagnostic sites | 824 | **774** | -50 |
| Owned warning emissions | 3,602 | **3,552** | -50 |
| Combined check labels | 34 | **34** | 0 |
| Magic Numbers unique sites | 428 | **378** | -50 |
| New actionable normalized warning identities | — | **0** | 0 |

No other combined check increased: the only nonzero per-check delta was
**-50 Magic Numbers**. The final `after-sites.csv`, `after-per-check.csv`,
`per-check-delta.csv` and `after-summary.json` contain the exact evidence.
Three misleading header message variants were seen in the *interim* scan;
the final scan retained only one wording variant at the original project
header path/line/column/check and no additional diagnostic site. The
`existing-header-message-variants.csv` and empty
`introduced-normalized-warnings.csv` distinguish these cases explicitly.

The B2 change deliberately addresses **50/50 production Magic Numbers** in
eight `.cpp` files. The durable, line-and-column-specific disposition ledger
is [`native-clang-tidy-issue-210-magic-b2-20261127-sites.csv`](native-clang-tidy-issue-210-magic-b2-20261127-sites.csv).
Each record identifies the original numeric literal, private replacement
constant, original source site and semantic equivalence rationale. Other
Magic Numbers remain for independent-oracle and public-ABI review.

| Production cohort | Reviewed and replaced sites | Contract preserved |
| --- | ---: | --- |
| Kubernetes Lease HTTP, UTC parsing, fixed lease duration | 27 | GET 200, PATCH 2xx, timestamp rounding, pinned 15-second lease |
| Runtime environment defaults | 10 | Distinct capacity limits and millisecond/second values |
| Kafka partition and retry boundaries | 4 | 15 partitions, minimum query timeout, attempt and idle limits |
| Command decoder SHA and Open Barrier | 3 | Lowercase 64-hex digest, `sha256:` prefix, 15 partitions |
| Runtime observation digest | 2 | Same digest grammar and prefix length |
| Linux `CLOCK_BOOTTIME` nanosecond checks | 2 | Original `long`/`long long` types and checked overflow |
| Driver and Supervisor destructor shutdown | 2 | Their original 5-second/5,000-ms local budgets |
| **Total** | **50** | **No intended runtime behavior change** |

An additional unflagged `1000000000LL` multiplication in the ownership clock
uses the same named constant as its overflow denominator; this prevents the
two linked arithmetic invariants from diverging. The `CLOCK_BOOTTIME` guard
and fall-through fail-closed behavior are unchanged. The 15-second lease
duration is **not** the independent 5-second self-fencing deadline.

## Fix-it suitability and TDD RED → GREEN

The full 33-TU Magic-only `--export-fixes` generated **608 warning emissions
and zero replacement-bearing diagnostics**. Every emitted entry was inspected
for a `DiagnosticMessage.Replacements` list; there was no candidate to apply.
A real `clang-tidy -fix` call, restricted to the affected command decoder
source, the two Magic Number checks and the original diagnosed lines, made
**zero edits**: the source SHA-256 before and after is identical. Accordingly,
**zero automated fixes** are counted; all 50 reviewed positions were edited
manually with source-private named `constexpr` values.

The diagnostic at each original production literal was the lint RED oracle.
The scoped post-edit Magic-only scan of all eight modified TUs completed
8/8 and found **zero production-source Magic Numbers** in those files. The
original public behavioral tests were retained as independent correctness
oracles, with fixed test literals rather than imported implementation
constants. No temporary test source, new public test seam or new runtime
configuration hook was introduced purely to test a private naming change.

Every value and numeric representation used by the business boundary was
preserved: `std::size_t` for capacities and offsets, `std::int64_t` for
environment timeouts, signed JSON 15-second duration, `long`/`long long` for
the POSIX nanosecond checks, and the existing `std::chrono` duration units.
No SPSC allocation/locking, event identity, protobuf wire field, Lease
admission ordering, Kafka acknowledgement/commit order or FNV checksum seed
was changed. The default source values are unchanged; deployed overlays
were not modified.

## Source-aligned verification

The current B2 Debug and ASan/UBSan builds both configured and compiled.
Their respective complete Native CTest suites each ran **215 tests:
213 PASS, 2 SKIP, 0 FAIL**. The two skips are the existing real-Broker-only
`RdkafkaCppApiBrokerTest.PreservesBinaryRecordAndCommittedOffsetAcrossAdapters`
and `RdkafkaCppApiBrokerTest.RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext`.
They do not certify actual Kafka Broker recovery or transactions. Source-only
constant naming did not warrant re-running TSan or deployed Kubernetes
certification; neither is claimed. Hosted CI was not run.

The final source was captured after changed-line-only Google formatting,
and the final Debug/Sanitizer builds were rerun against it. Both
`git diff --check` and changed-line `git clang-format --diff` were clean.
The strong-symbol sets for `libsimplematch_matching_ingress.a` (679) and
`libsimplematch_matching_messaging.a` (45) matched the previous baseline.
Compiler-generated weak/template instantiation differences are not treated
as a change in these public strong symbols.

## Review, limitations and retrospective

The two-axis review separates Standards (repository conventions and Fowler
design smells) from Spec (Issue #210, the B2 intent and protocol invariants).
Both independent B2 reviews **returned** `No problems found` for P0/P1/P2:
the Standards reviewer inspected all eight current production diffs and the
50-entry disposition ledger, covering C++ types, Google formatting, includes,
value/ABI semantics and Fowler smells; the Spec reviewer independently
checked HTTP/UTC, 15-second Lease versus five-second self-fence, checked
nanosecond arithmetic, Kafka retry/admission, SHA and runtime defaults.
Neither worker modified files or ran its own build. Earlier wake attempts
were rejected by `CHATS_AT_ONCE`, and one Spec chat was unreachable; those
failed attempts were **not** credited as reviews. Source-level agreement
does not by itself certify actual Broker behavior or cross-node Lease safety.

Retrospective observations:

1. The Magic Number checks correctly identified many sites but provided
   zero meaningful automated replacements. Future Magic Number waves should
   export proposals first, then use per-site semantic review; a no-op
   `-fix` invocation is evidence, not remediation.
2. The first changed-line `git clang-format` attempt refused unstaged Native
   changes. An explicitly scoped `--force` invocation was then used; the
   script was adjusted to treat its successful *modified-files* report as
   distinct from the subsequent clean formatting check. Never stage other
   developers' WIP merely to satisfy the formatter.
3. The first naive `nm` comparison included compiler-generated weak symbols
   and object addresses, producing false ABI differences. A type-filtered,
   address-independent comparison of **strong exported symbols** established
   the correct ABI evidence. Repeat that distinction for later C++ batches.
4. The independent Lease clock tests do not directly inject invalid POSIX
   `timespec` values. The type-preserving rewrite does not alter this
   observable path, but cross-platform/overflow review remains a distinct
   future correctness task. Do not equate unchanged source arithmetic with
   runtime certification of every kernel clock failure mode.
5. Re-running the full analyzer after formatter completion avoids mixing
   source revisions. Per-check counts, absolute source hashes and the
   detailed post-run ledger must accompany any final claim of reduction.
6. The first full post-edit analyzer caught **three introduced advisory
   locations** despite all 50 original Magic Number sites being cleared:
   explicitly typed `long` and `long long` constants caused two
   `google-runtime-int` warnings, and the decoder needed its own direct
   `<cstdint>` include. Both integer declarations were changed to
   `constexpr auto` while retaining their exact `L`/`LL` literal types;
   the missing include was added. A later focused analyzer observed the
   pre-existing Linux `clock_gettime` provider-attribution finding, not a
   new one. The full post analyzer and both complete native test suites
   were rerun after the correction; the interim 777-site result is not a
   valid final baseline.
7. Three `cppcoreguidelines-special-member-functions` warnings in unchanged
   project headers were worded as `default destructor`/`non-default
   destructor` instead of `destructor` depending on the analyzing TU.
   Their source path, line, column and combined check tag were unchanged.
   Count these as existing identities, not introduced warnings, and avoid
   false positives from a message-only diff.

The remaining work follows the risk-ranked plan in
[`native-clang-tidy-issue-210-remediation-20261127.md`](../../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md).
The owning Issue stays OPEN pending complete per-check/per-site disposition
and human approval; lowering a warning count is not equivalent to accepting
all remaining advisory findings.
