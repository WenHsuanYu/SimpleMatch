# Native FFI resource safety and C++20 interface modernization

Status: Bounded implementation completed and locally verified on 2026-11-20;
remaining ABI, instrumentation, and architecture decisions are explicitly deferred.
Date: 2026-11-20 (Asia/Taipei).
Baseline: `master` at `5a067e21322da2954ba7c5e8e8263875e37d8701`.

## 1. Problem, scope, and success definition

The Issue #210 memory/FFI/object-safety remediation cleared 101 of 140
original diagnostic sites. The remaining 39 sites are recorded individually
in [the residual ledger](../../verification/archive/native-clang-tidy-issue-210-memory-ffi-safety-residual-20261120.csv)
and explained in [the verification report](../../verification/archive/native-clang-tidy-issue-210-memory-ffi-safety-20261120.md).
These are diagnostic locations, not 39 proven defects. This specification
defines follow-up design work without reopening the completed 101 fixes.

The goal is to make native resource ownership, lifetime, validity, failure
semantics, and concurrency constraints explicit in small, type-safe C++20
interfaces. Choose data structures, algorithms, and design patterns from
their invariants and measured costs, not from a prescribed syntax or a
target warning count. In particular, `std::unique_ptr<T, Deleter>` is the
preferred default for a unique, pointer-shaped third-party resource with a
non-throwing release function; it is **not** a universal substitute for
scoped protocols, borrowed memory, atomic arrays, or OS-defined layouts.

Third-party library **implementation** warnings, generated code, and system
headers are out of scope. Keep the existing native analysis source filters;
do not change `.clang-tidy`, add blanket `NOLINT`, suppress broad check
families, or copy and modify vendor code. Project-owned FFI call sites
remain in scope for source-level correctness, even if an unavoidable warning
is inherent to the vendor ABI. Eliminate a warning only when a sound
implementation removes its cause; moving it into a helper is not clearance.

Implementation authorization was subsequently given on 2026-11-20. The
bounded source changes and local validation are recorded in
[the follow-up verification report](../../verification/archive/native-ffi-raii-followup-20261120.md).
No Hosted CI/GitHub update, Docker/kind/registry operation, or `verifyAll`
was run as part of that implementation.

## 2. Non-negotiable compatibility contracts

- Preserve C/POSIX ABI type, alignment, calling convention, callback
  signature, vararg tags, and library-defined ownership-transfer rules.
- Preserve Kafka/FIX/protobuf bytes, hashes, partition ordering, delivery
  callbacks, ACK/queue-full/fatal classification, publication-before-commit,
  and Lease fencing/fail-closed behavior.
- Preserve zero-allocation Matching hot paths, preallocated ring capacity,
  concurrency and cache-line invariants, and the allocation-probe's ability
  to detect C++ global `new` calls. Do not add hidden copies or heap work.
- Exception-safe release must work on successful return, every error return,
  exceptions, partial initialization, and transfer-of-ownership transitions.
  Never unwind a C++ exception through a C callback. A destructor/deleter
  must be non-throwing and must not silently discard a required operational
  failure (for example, a Kafka flush or consumer close failure).
- Borrowed `string_view`, `span`, raw handles, callback context, and pointer
  fields do not own their referents. Prove their lifetime relative to each
  synchronous call, asynchronous delivery, or handle option retention.
- Keep the *effective* protocol error handling unchanged unless an explicit
  regression test and review authorize a stronger fail-closed result.

## 3. Required design method before editing

For each resource and diagnostic, write down: creator; unique owner;
borrowers; valid/invalid sentinel; release operation and its failure
behavior; transfer point; scope after transfer; thread/callback lifetime;
exception guarantees; memory/allocation budget; and current tests.
Compare at least two designs (including retaining the status quo) on
interface complexity, ownership clarity, runtime cost, and testability.
Prefer a deep module with a narrow interface over a one-line forwarding
wrapper that merely relocates low-level hazards.

Classify sites as (A) source-remediable, (B) needs a separate measured
behavior/architecture change, or (C) legitimate platform/vendor ABI or
test instrumentation. Track original check identity and source hash for
each change. C sites may remain advisory with a local evidence-backed
rationale; do not describe the count as a memory-safety defect count.

## 4. FFI resource ownership design

### 4.1 Common contract

Use a named, stateless `noexcept` custom deleter and
`std::unique_ptr<OpaqueCType, Deleter>` for individually owned handles
where the destroy function accepts the handle. Create and validate the
resource immediately under its owner before subsequent fallible work.
Prefer an explicit factory when a null handle is a construction failure.
Use `.get()` only for documented borrowing; `.release()` only at an
explicit, documented C API ownership transfer. On failure, do not assume
the callee did or did not consume the pointer: establish the actual API
contract first. Avoid manually calling the deleter while an owning pointer
still retains the same resource.

For operations that require a preliminary close, drain, flush, or shutdown,
use an owning session/module with an explicit, observable `close()` or
`flush()` result followed by unconditional handle destruction. A custom
deleter alone cannot report an operational failure. For non-pointer
resources or multi-step scopes, use a suitable non-throwing scope guard or
a dedicated RAII type rather than an artificial pointer.

Illustrative ownership shape (not a production patch):

```cpp
struct CurlEasyDeleter {
  void operator()(CURL* handle) const noexcept {
    if (handle != nullptr) {
      curl_easy_cleanup(handle);
    }
  }
};

using CurlEasy = std::unique_ptr<CURL, CurlEasyDeleter>;
```

This manages only the easy handle. It does **not** own a retained header
list, the response buffer, or the process-wide libcurl initialization.

### 4.2 libcurl / Kubernetes Lease adapter

Relevant source: `matching-engine/src/kubernetes_lease_ownership_adapter.cpp`.

- Replace `Implementation::curl` and manual destructor cleanup with a
  `CurlEasy` owner; validate acquisition and make construction failure
  atomic. Preserve the existing process-global libcurl lifecycle and its
  initialization ordering, or design an explicitly shared lifecycle
  with no premature `curl_global_cleanup()` while handles remain alive.
- Own `curl_slist` with `std::unique_ptr<curl_slist, CurlSlistDeleter>`.
  `curl_slist_append` can return a new head on success and null on failure;
  append to a **temporary** pointer and adopt it only after success, so
  failure does not lose the original owner. Do not pass `&owner` to the C
  function or invoke `reset()` with its already-owned pointer.
- Treat `CURLOPT_HTTPHEADER` as borrowing the list until the easy handle is
  no longer using it. Keep the list alive through `curl_easy_perform`,
  detach/reset any retained pointer as appropriate **before** destruction,
  and test consecutive GET/PATCH requests with failed setup and transfers.
- Build a per-request scope for URLs, headers, request body, response
  buffer, and callback state. Validate every relevant `curl_easy_setopt`
  and `curl_easy_getinfo` result; separate transport failure, HTTP status,
  parsing failure, and callback failure into a typed internal result.
  Preserve the Lease adapter's existing failure-to-uncertainty behavior.
- Keep `CURLOPT_TIMEOUT_MS`, `CURLOPT_POSTFIELDSIZE`, and
  `CURLINFO_RESPONSE_CODE` correctly typed as `long`/`long*` at the ABI
  boundary, with checked conversions. A wrapper returning a fixed-width
  domain status may improve callers; it does not make the required `long`
  local or `google-runtime-int` diagnostic invalid.
- The response callback must remain `noexcept`, check multiplication,
  catch allocation exceptions, and return the libcurl-defined abort
  signal. Never allow exceptions to escape into C.

**Important:** This refactor does not resolve the separate strict
five-second Lease deadline, blocking I/O admission, or cross-node clock
skew design. Keep that work under its own specification.

### 4.3 librdkafka ownership and publication

Relevant sources: `matching-engine/src/rdkafka_runtime_adapter.cpp` and
`matching-engine/tests/matching_kafka_fixture_publisher.cpp`.

- Inventory `rd_kafka_conf_t`, `rd_kafka_t`,
  `rd_kafka_topic_partition_list_t`, `rd_kafka_message_t`,
  `rd_kafka_headers_t`, and `rd_kafka_error_t` with their exact matching
  destruction functions. Existing configuration/message deleters are a
  starting point; reuse and extend them rather than creating competing
  wrappers for the same ownership rule. Handle nullable and fallible
  factory returns before dereferencing.
- For `rd_kafka_new`, confirm configuration ownership on **both success
  and failure** against the pinned librdkafka header/docs and version.
  Place `.release()` at the established transfer point, not merely before
  a call because it looks idiomatic. On consumer close, flush, assignment,
  and seek, keep failure status observable even if destruction follows.
- Replace manually destroyed partition lists, seek errors, and fixture
  headers with scoped owners. An opaque Kafka header list may become
  library-owned after successful publication; use an explicit transfer
  method (`release()` after the documented transfer) and retain local
  ownership on failure. Verify behavior for both `producev` and any
  candidate `produceva` path, including callback and queue-full cases.
- Prefer a typed, bounded internal publication request over exposing
  `RD_KAFKA_V_*` macros to domain code. Evaluate `rd_kafka_produceva`
  separately: a typed argument array can remove the **three** project
  vararg sites, but the array must follow the exact SDK tag/pointer
  lifetime rules. Prove whether it supports an immutable source without
  a cast and without extra copies; do not claim the **one** production
  `const_cast` site is removed solely by moving it into the wrapper.
- Preserve `RD_KAFKA_MSG_F_COPY`, asynchronous delivery context lifetime,
  in-flight capacity, headers ownership and retry semantics. A producer
  destructor cannot replace delivery/flush acceptance checks.
- Do not switch all call sites to a broad generic Kafka framework. Start
  with an internal helper used by the existing publisher and fixture only
  when it truly centralizes a shared contract.

### 4.4 OpenSSL and POSIX adapters

- Centralize the SHA-256 byte-sequence contract in a small hashing
  function with a fixed-size digest result. Keep identical input bytes,
  no heap allocation on relevant paths, and an explicit success/failure
  policy. The OpenSSL `unsigned char*` representation at the C boundary
  may remain a documented legal byte cast; wrapping it is not proof that
  the underlying `reinterpret_cast` diagnostic is eliminated.
- Centralize `getrusage` sampling in a platform adapter returning a typed
  optional measurement with explicit units. Keep successful Linux
  `ru_maxrss` access and its KiB meaning; do not replace the POSIX union
  layout with `std::variant`. The three union diagnostics may remain at
  the legitimate OS ABI boundary.

## 5. Non-third-party diagnostics: targeted disposition

| Group | Sites | Intended design/decision | Acceptance emphasis |
| --- | ---: | --- | --- |
| Guarded indices | 3 | Express bounded content through a validated view or accessor; avoid duplicating capacity rules | SHA/UUID/checksum identity and benchmark equivalence |
| Mutable parse output | 1 | Prefer a value-returning parse result or a precise named output abstraction | Missing/malformed/valid field behavior |
| Runtime-sized atomic storage | 2 | Retain fixed-capacity atomic ownership unless a viable non-relocating alternative improves the design | Initialization, bounds, memory ordering, allocation, throughput |
| Mutable namespace atomics | 3 | Identify process-wide signal/probe ownership and safe lifecycle; avoid cosmetic const or singleton changes | Signal safety, probe scope, race behavior |
| Padding/layout | 4 | Preserve constructor dependency and cache alignment; restructure only with layout/throughput evidence | `gates_` before `ring_`; permit before runtime; measured layout |
| Allocation-probe C functions | 17 | Keep test-only global `new/delete` interception using nonrecursive primitive allocators; isolate and document it | No recursion, matching deallocation, zero-allocation regression |

The 17 probe diagnostics include repeated checks on the same statements;
none authorizes replacing the underlying allocator with another function
that invokes global `new`. The two runtime atomic-array sites are a
separate storage-design decision, not a demand to use `std::vector` or
`std::array` at any cost.

Together with nine project-owned FFI warnings (3 Kafka varargs, 1 Kafka
const cast, 1 SHA cast, 1 curl `long`, 3 POSIX union sites), this covers
all **39** residual locations: 30 non-FFI and 9 FFI.

## 6. Proposed delivery slices and acceptance criteria

**Slice A — Resource acquisition and release (highest immediate safety
value):** libcurl easy handle/headers and Kafka temporary lists, errors,
configuration, messages, and test-fixture resources. Use one resource
ownership inventory as a review artifact. Add targeted failure-path tests
for partial append, failed configure/acquire, failed transfers, early
returns, thrown exceptions and library-defined transfer cases. No changes
to production wire/output or ownership fencing.

**Slice B — Typed FFI call interfaces:** make HTTP result/error handling
explicit, consider a narrow typed `produceva` bridge, and isolate byte
hashing/platform resource sampling. Require full header/API audit before
switching librdkafka entry points. Add success/failure/delivery callback
tests and a baseline throughput/allocation comparison; defer any change
that cannot preserve semantics.

**Slice C — Native invariants and measured layout:** bounded indices,
parser output, signal/probe ownership, atomic storage and field padding.
Perform source-level invariant proof and focused tests before any risky
concurrency or layout changes. Keep deliberate low-level exceptions when
they are safer than a cosmetic rewrite.

For every implemented slice:

1. Record a scoped acceptance matrix with each original diagnostic's
   check tag, file identity, source-backed decision, and whether the
   warning was actually eliminated or remains at a required ABI seam.
2. Demonstrate deterministic resource release and exactly-one ownership
   across success, failures and callbacks. For cleanup with externally
   observable outcomes, assert both error reporting and final destruction.
3. Verify no change to public headers unless explicitly approved; preserve
   API/ABI, Kafka headers/payload/ordering, SHA results, failure states,
   allocation limits, and existing callback/lease contracts.
4. Run changed-module CMake/CTest first, then the appropriate
   `dev-debug`/`ci-fast`/`ci-sanitize`/`full-native-dev` closure. Use
   focused TSan for affected concurrency, plus scoped LLVM Clang-Tidy
   and Google changed-line formatting. Run performance/allocator checks
   for any hot-path or layout change.
5. Compare current-source diagnostics using identical toolchain, check
   selection, translation-unit coverage and source identities; distinguish
   improvements in interface design from mere warning relocation.
6. Keep `verifyAll`, live Kafka/Kubernetes, Hosted CI, and any remote
   updates separate unless actually authorized and executed. Do not
   claim a full acceptance result from focused tests alone.

## 7. Out of scope and explicit non-goals

Do not rewrite third-party library implementations; do not change analyzer
families or broaden exclusions to make a report green. Do not blindly
reorder fields, replace POSIX ABI types, use general-purpose allocating
containers in Matching hot paths, or use `unique_ptr` to disguise borrowed
pointers. Do not claim this design alone closes Issue #210, validates
libcurl OOM injection, or solves the separate Lease timing/clock problem.

The final decision for every remaining warning is based on proved
correctness and engineering value, not an absolute zero-warning mandate.

## 8. Implementation disposition (2026-11-20)

- Slice A implemented: libcurl easy handle/header-list RAII, request-scoped
  borrowed buffers and typed failure results; librdkafka configuration,
  producer/consumer, partition lists, messages, seek errors, and fixture
  headers now have named `noexcept` unique-owner deleters and checked
  ownership transfers. Existing consumer close and publisher flush paths
  remain explicit.
- Slice B partially implemented: the curl request interface accepts
  `std::chrono::milliseconds` and converts it at the actual C ABI boundary;
  Kafka producer requests retain the existing `rd_kafka_producev` path
  because the `produceva` alternative changes error ownership, requires
  a mutable payload pointer, and has no demonstrated no-allocation/ACK/
  throughput equivalence. OpenSSL/POSIX accesses remain valid C/OS ABI
  seams; moving them into wrappers alone would not remove their warnings.
- Slice C implemented where safe: three bounded array-index diagnostics
  and one mutable parsing output diagnostic were eliminated. The existing
  non-recursive allocator probe, runtime atomic arrays, signal state,
  and constructor/cache-layout invariants were preserved where their
  design obligations outweigh cosmetic warning removal. Producer member
  ordering was changed to ensure callbacks cannot outlive their state.
- Final report-only source-owned counts: **927 to 916** unique warning
  locations overall, and **39 to 35** for this category, where the latter
  includes an additional `google-runtime-int` at a required C ABI cast.
  The last two C++ translation units were rescanned after the full report;
  this is not a second full scan. See the source-hashed verification
  manifest and residual CSV for exact warning identities.

Remaining live Kafka delivery/fault-injection, libcurl allocator failure,
and performance-sensitive typed producer migration require their own
evidence before any further behavior or ABI changes. These constraints
are not a reason to introduce warning suppression or assert that all
remaining diagnostics are defects.

## 9. Residual continuation and disposition

The next authorized implementation slice addressed the remaining 35
positions without relaxing the above contracts. Two test-fixture Kafka
vararg calls now use typed `rd_kafka_produceva` plus owned error objects;
the redundant SPSC gate-pointer member was eliminated after proving its
constructor copied the temporary pointer array. The source-aligned
result is **35 → 32** remaining positions, and the overall unique native
inventory is **916 → 913**. Full messaging ASan/UBSan was additionally
run, unlike the original narrow `ci-sanitize` closure.

The [continuation report](../../verification/archive/native-ffi-remaining-diagnostics-20261120.md)
records the pinned vendor source proof, tests, exact retained 32
diagnostics and limits. The production Kafka call intentionally remains
`producev` because `produceva` introduces failure-path error allocations;
the other retained platform, instrumentation, atomic and layout cases
also require their existing semantics. This is a completed bounded
implementation and review, **not** a claim of zero analyzer warnings or
complete live deployment certification.
