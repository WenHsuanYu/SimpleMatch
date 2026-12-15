# Domain Docs

How engineering skills should consume this repo's domain documentation.

## Before exploring, read these

1. Read `CONTEXT.md` at the repository root when it exists.
2. Otherwise read `CONTEXT-MAP.md` and the relevant context files it references.
3. Read applicable active ADRs in `docs/adr/`; archived ADRs and plans are not current requirements.

If these files do not exist, proceed silently. `/domain-modeling` creates them only when real
terminology or architectural decisions need recording.

## File structure

One root `CONTEXT.md` describes the repository's multiple bounded contexts and their relationships.
The root document centralizes the domain context map.
Each bounded context retains its own business ownership.

```text
/
├── CONTEXT.md
└── docs/
    └── adr/
```

## Use the glossary's vocabulary

Use terms from `CONTEXT.md` in issue titles, refactor proposals, hypotheses, and test names. If a
needed concept is absent, reconsider whether the term is already known under another name or note
the gap for `/domain-modeling`.

## Flag ADR conflicts

Surface any conflict with an existing ADR rather than silently overriding it.
