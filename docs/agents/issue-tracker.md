# Issue tracker: GitHub

Issues and PRDs live in GitHub Issues. Use `gh` or an equivalent authorized GitHub
interface. Resolve the repository and issue/PR identity before acting; changing
interfaces does not extend authorization.

## Authority model

- GitHub Issue state, assignee, native parent/sub-issue relationship, and dependency edges are the
  executable source of truth.
- [Transaction and consistency policy](../reference/transaction-and-consistency-policy.md)
  owns transaction and consistency rules.
- [Matching Local specification](../plans/matching-local-safety-and-verification.md)
  owns current Local Matching requirements; Issues track work and verification results.
- [L0–L3 acceptance policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
  governs implementation-ticket and Spec closure, including required L3 backend deployment.
- Git commits retain change history; record milestone verification and material blockers
  on the owning Issue, not every individual verification run.
  Do not maintain parallel history, evidence ledgers or task checklists in repository documents.
- Use native GitHub parent/sub-issue and `blocked by` relationships for genuine
  implementation dependencies, not unrelated global-gate bookkeeping.
  If the authorized interface cannot establish these relationships, report the blocker;
  do not substitute parallel text-based dependency tracking.

## Conventions

Read the issue body, relevant comments, labels and native relationships as needed.
Use the authorized interface's native operations.

## Pull requests as a triage surface

**PRs as a request surface: no.**
GitHub issues and PRs share a number space; confirm the type of an explicitly named item.

## Wayfinding operations

For `/wayfinder`, use a GitHub issue as the map and native sub-issues as decision tickets.
Use the skill's labels, assignee-based claims, frontier and resolution semantics.
Native GitHub operations are required under the authority model above.

- **Child ticket**: use the GitHub sub-issues API or equivalent authorized operation.
- **Blocking**: use the native dependency API, for example
  `gh api --method POST repos/<owner>/<repo>/issues/<child>/dependencies/blocked_by -F issue_id=<blocker-db-id>`,
  where `<blocker-db-id>` is the blocker's numeric database ID, not its issue number.
