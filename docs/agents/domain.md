# Domain Docs

SimpleMatch has multiple bounded contexts with a centralized domain context map.
Consult only the material relevant to the task:

- [CONTEXT.md](../../CONTEXT.md): bounded contexts, business ownership and relationships.
- [GLOSSARY.md](../../GLOSSARY.md): canonical Matching and event-delivery terminology.
- [Active ADRs](../adr/): architectural decisions. Archived ADRs and plans are not current contracts.

## Use the glossary's vocabulary

Use the established domain vocabulary in issues, proposals and tests. Record newly
resolved terminology through `/domain-modeling`; keep implementation requirements in
their owning specifications rather than the glossary.

## Flag ADR conflicts

Surface conflicts between terminology, current specifications, ADRs and implementation
rather than silently overriding established decisions.
