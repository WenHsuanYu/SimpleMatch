# Repository instruction quality review

Scope: AGENTS.md, 2026-11-27. This review proposes automation, not policy removal.
Line references refer to the 202-line reviewed draft before the final skill-condition adjustment.

## Replacement assessment

F = full coverage of the stated mechanical predicate; P = partial; H = human judgment;
E = enforcement before an operation. Costs and false-positive risks are estimated as low (L), medium (M), or high (H).
Candidate tools are not claims of installation or configuration.

| Clause | Overlap / candidate rule | Coverage | Cost / risk | Contract and regression strategy |
| --- | --- | --- | --- | --- |
| 7, 89–90 | Workflow reference | H | L/L | Preserve mandatory pre-edit reading and authoritative workflow separately. |
| 9, 91, 114–115 | Acceptance criteria / TDD | P | M/M | Check source-bound failing and passing assertions, reject stale or skipped runs. |
| 10–11, 94–95, 136–138 | Issue and inventory ownership | P | M/M | See contract detail below. |
| 12–14, 96, 121–122 | Scope and design review | H | M/H | Review actual diff and design risks; presence of a review record cannot prove quality. |
| 15–21 | Temporary tools and tests | P | M/M | Check temporary-path retirement and references; review independent test value. |
| 22–31, 57–62 | Resource lifecycle | E | H/M | Reject unknown ownership, canonical targets and broad cleanup before mutation. |
| 32–38 | Deployment lessons | P | M/M | Scenario-specific preflight and redacted failure evidence; test applicable/nonapplicable lessons. |
| 39–50 | Certification provenance | P | H/M | Bind complete task graph, source, images, run and cleanup; reject focused/interrupted runs. |
| 51–56, 74–75, 103–106 | Skill routing and authority | E/H | M/M | Test availability, invocation permission and explicit selection. |
| 63–64, 127–129 | Flyway | P | M/M | Check versioned migration paths and shared convention; reject runtime DDL initialization. |
| 65 | Javadocs | P | M/M | MissingJavadocMethod: public only in effective config; see coverage gap below. |
| 66–68 | Records and Lombok | P | M/H | AST check broad Data annotation in services; review invariants and defensive copies. |
| 69–70 | Native format and analysis | P | L/L | git clang-format on selected diff; configured clang-tidy; test changed-line format violation. |
| 71–73 | Spring transactions | P | M/H | ArchUnit candidate: repository adapters must not own application transactions; review exceptions. |
| 76–77 | Dependency locks | P | M/M | Compare lockfile and catalog diffs; test lock-only update and inappropriate catalog change. |
| 78–82 | PMD policy | E/P | M/L | Check canonical XML and effective gates; reject unapproved rule changes and duplicate parameter gates. |
| 83–85 | Static warnings and suppression | P/H | M/M | Check added suppressions, scope, rationale and approval; review source remedies. |
| 98–99, 116–118 | Boundary design | H | M/H | Review cross-service reliability and domain semantics; no lexical substitute. |
| 108–111 | STE scope | P | M/M | Separate English prose from identifiers and Chinese text; preserve technical meaning. |
| 112–125 | Skill selection | H/E | M/M | Verify invocation permission, not the suitability of every design decision. |
| 119–120 | Prototype retirement | H | M/H | Review whether experimental code has become production infrastructure. |
| 142–148 | Commit format | P | L/L | Check subject 50, body 72, blank separator, capitalization and no final period. |
| 158–178 | Graphify | P | M/M | Verify command availability and source freshness; reject claimed execution without evidence. |
| 180–202 | Runtime integrity | P/E | H/M | Probe pinned image on each eligible node; reject metadata-only proof and unauthorized rebuild. |

## Additional contract details

- Clause 10–11, 94–95, 136–138: Compare issue state and changed capability evidence; reject live tasks.md checkboxes.

## Effective Javadoc coverage

AGENTS.md:65 requires Javadocs for public, protected or non-obvious members.
The MissingJavadocMethod rule has a configurable scope, but the current Checkstyle configuration
(`config/checkstyle/checkstyle.xml:447-460`) uses SuppressionXpathSingleFilter to exclude methods and constructors
without an explicit public modifier. Protected members are therefore suppressed. Non-obvious members require judgment.

Proposed complementary coverage (not an approved policy change): narrow the suppression to retain protected members,
set the rule scope to protected, and preserve only explicitly approved existing exemptions. Review other filters first.
Alternatively use a focused AST contract check for protected methods and constructors, with equivalent exemptions.
Test the actual effective configuration, not an isolated rule instance:

| Fixture | Current expectation | Proposed expectation |
| --- | --- | --- |
| Ordinary public method without Javadoc | Diagnostic | Diagnostic |
| Protected method without Javadoc | Suppressed | Diagnostic |
| Protected constructor without Javadoc | Suppressed | Diagnostic |
| Private non-obvious member without Javadoc | Not guaranteed | Human review or approved complementary check |
| Documented public/protected member | No missing-Javadoc diagnostic | No missing-Javadoc diagnostic |

Use fixtures outside unrelated exemptions and verify diagnostic rule IDs. No Java quality settings change in this review.

## Mechanical formatting candidates

- Markdownlint MD001, MD007, MD009, MD022 and MD032 cover heading hierarchy, list indent, trailing whitespace and spacing.
  Configure list indent to the adopted style and preserve intentional Markdown hard breaks. Test nested lists and fenced examples.
- MD013: line_length, heading_line_length and code_block_line_length = 150; code_blocks, tables and headings = true.
  Set strict = true and stern = false. Confirm behavior against the selected version before adoption.
  Long URLs and unbroken tokens can be exceptions under non-strict modes. The Python physical-line guard is the exact predicate.
  Count Unicode code points on every physical line, including links and code; 150 passes, 151 fails. Cost/risk L/L.
- STE long-sentence checks count words in prose, not physical characters. Test 25/26 words and wrapped sentences. Cost/risk M/M.
- Vale substitution is a candidate for an approved terminology map, not for inferred equivalence. Cost/risk M/H.
  No project-approved equivalent pairs exist for this review. Candidate synonyms remain advisory.
  Check, verify, confirm, validate, remove, delete, erase, get and obtain can denote distinct technical or authorization actions.
- git clang-format covers supported source files and selected changed lines, not the whole repository or design correctness.
  It cannot prove RAII, protocol safety, lifetime or hot-path behavior. Keep the configured native analysis and human review.
- Git hooks can be bypassed. A CI gate rejects results but cannot undo an external operation.
  Commit grammar and what/why content remain human review; pre-operation authorization must be enforced at the tool boundary.

## Adoption and retirement conditions

1. Adopt deterministic formatting predicates first, with positive and negative boundary tests.
2. Add effective configuration and provenance checks to existing owners, not a parallel verification framework.
3. Enforce resource identity, ownership, explicit approval and restricted paths before mutation. Fail closed on unknown identity.
4. Keep design judgment, test value, scope and authorization in the instructions. Do not infer permission from a passing lint.

Only remove redundant prose with separate approval after the canonical policy remains accessible, the replacement is actually enabled,
coverage and exceptions are documented, and regressions demonstrate that the replacement rejects violations. No removal is authorized here.

## Verification and retro

The temporary STE tool uses a limited dictionary. The full official ASD-STE100 dictionary is unavailable; structural lint PASS is not full compliance.
The 150-character physical-line limit is independent of the 25-word sentence limit. The six verb-pair and five representative prose regressions
assert advisory severity. The CLI 150/151 boundary and portable self-tests have prior execution evidence under
`out/verification/market-data-cdc-252-prime-20261127/` (ste-cli-contract.log, ste-portability.log, ste-document-integration.log).
Keep the logs, not the temporary linter as permanent test infrastructure. Future reviews should separate lexical candidates from approved equivalence,
and keep generic self-tests independent of mutable documents and working directories. No permanent lint installation is part of this change.
