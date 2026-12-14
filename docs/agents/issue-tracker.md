# Issue tracker: GitHub

Issues and PRDs for this repo live as GitHub issues. Use an available, authorized GitHub interface.
Prefer the `gh` CLI when suitable. A connected GitHub tool with equivalent capabilities is also valid.
Changing interfaces does not grant permission to create, update, close, publish, or merge anything.

## Authority model

- GitHub Issue state, assignee, native parent/sub-issue relationship, and dependency edges are the
  executable source of truth.
- `docs/status/archive/phase-1-capability-inventory.md` retains the original Phase 1 capability
  baseline and source-scoped evidence. It does not report the current status of
  ADR-0018 or ADR-0019 implementation. Check the owning Issues and current-source evidence.
- `docs/reference/transaction-and-consistency-policy.md` owns transaction and consistency rules.
- `docs/plans/matching-local-safety-and-verification.md` is the single current
  Local Matching ownership, Kafka/replay, recovery and promotion **requirement,
  acceptance and progress** record; Issues track work, not competing criteria.
- `docs/verification/local-production-like-certification.md` owns the current Local final-gate runbook.
- `docs/archive/taiwan-event-driven-refactor-plan.md` preserves the historical phase, transaction,
  rollback, and decision plan. S5 retired the acceptance-section structure checker and its CI workflow.
  The archive is not a current task, status, or release-evidence authority.
- `tasks.md` is historical navigation. File or update an issue instead of adding a live checkbox.
- The Taiwan architecture program is #10 and is completed. Future work should use a new issue (or a
  clearly scoped follow-up), with real prerequisites encoded through GitHub `blocked by` dependencies.

## Conventions

The commands below are `gh` CLI examples, not the only permitted interface. Resolve the intended
repository and issue or PR identity before an action. Use an equivalent authorized operation when
working through a connected GitHub tool.

- **Create an issue**: `gh issue create --title "..." --body "..."`. Use a heredoc for multi-line
  bodies.
- **Read an issue**: `gh issue view <number> --comments`, filtering comments by `jq` and also
  fetching labels.
- **List issues**:
  `gh issue list --state open --json number,title,body,labels,comments --jq '[.[] | {number, title, body, labels: [.labels[].name], comments: [.comments[].body]}]'`
  with appropriate `--label` and `--state` filters.
- **Comment on an issue**: `gh issue comment <number> --body "..."`
- **Apply / remove labels**: `gh issue edit <number> --add-label "..."` / `--remove-label "..."`
- **Close**: `gh issue close <number> --comment "..."`

Infer the repo from `git remote -v` — `gh` does this automatically when run inside a clone.

## Pull requests as a triage surface

**PRs as a request surface: no.** _(Set to `yes` if this repo treats external PRs as feature
requests; `/triage` reads this flag.)_

When set to `yes`, PRs run through the same labels and states as issues, using the `gh pr`
equivalents:

- **Read a PR**: `gh pr view <number> --comments` and `gh pr diff <number>` for the diff.
- **List external PRs for triage**:
  `gh pr list --state open --json number,title,body,labels,author,authorAssociation,comments` then
  keep only
  `authorAssociation` of `CONTRIBUTOR`, `FIRST_TIME_CONTRIBUTOR`, or `NONE` (drop `OWNER`/`MEMBER`/
  `COLLABORATOR`).
- **Comment / label / close**: `gh pr comment`, `gh pr edit --add-label`/`--remove-label`,
  `gh pr close`.

GitHub shares one number space across issues and PRs, so a bare `#42` may be either. Confirm its type
with the selected interface (for example, `gh pr view 42` and then `gh issue view 42`).

## When a skill says "publish to the issue tracker"

Create a GitHub issue.

## When a skill says "fetch the relevant ticket"

Read the specified GitHub issue and comments through the selected authorized interface.
For the CLI, use `gh issue view <number> --comments`.

## Wayfinding operations

Used by `/wayfinder`. The **map** is a single issue with **child** issues as tickets.

- **Map**: a single issue labelled `wayfinder:map`, holding the Notes / Decisions-so-far / Fog body.
  `gh issue create --label wayfinder:map`.
- **Child ticket**: an issue linked to the map as a GitHub sub-issue (`gh api` on the sub-issues
  endpoint). Where sub-issues aren't enabled, add the child to a task list in the map body and put
  `Part of #<map>` at the top of the child body. Labels: `wayfinder:<type>` (`research`/`prototype`/
  `grilling`/`task`). Once claimed, the ticket is assigned to the driving dev.
- **Blocking**: GitHub's native issue dependencies. Add an edge with
  `gh api --method POST repos/<owner>/<repo>/issues/<child>/dependencies/blocked_by -F issue_id=<blocker-db-id>`,
  where
  `<blocker-db-id>` is the blocker's numeric database id. Where dependencies aren't available, fall
  back to a
  `Blocked by: #<n>, #<n>` line at the top of the child body.
- **Frontier query**: list the map's open children, exclude any with an open blocker or assignee,
  and use map order.
- **Claim**: `gh issue edit <n> --add-assignee @me`.
- **Resolve**: comment with the answer, close the ticket, then append a context pointer to the map's
  Decisions-so-far.
