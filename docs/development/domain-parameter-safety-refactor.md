# Domain parameter-safety refactor

Parameter safety is a design-review responsibility under
[ADR-0002](../adr/0002-domain-values-for-wide-call-boundaries.md).
PMD's `ExcessiveParameterList` retains its default threshold of ten at priority 3,
outside the [blocking policy](../adr/0001-pmd-quality-policy.md).
Preserve semantic construction vocabulary and the external SQL, protobuf, FIX,
WAL, Kafka and configuration contracts through their owning adapters. Generated
sources are excluded. A wide external shape may remain at its flatten/rehydrate
boundary; do not hide unrelated dependencies in a parameter bag.
## Review checklist

A new handwritten production Java method or constructor must follow this policy:

| Parameter count | Policy |
|---|---|
| Six or fewer | Design-review target; review domain meaning and coupling even below the limit. |
| Seven to nine | Record why a parameter object or a simpler module interface would create an artificial abstraction. |
| Ten or more | Not accepted for handwritten production interfaces by design-review policy; not an active PMD failure. |

Keep `config/pmd/simplematch-design.xml` unchanged. Do not elevate the parameter rule or add
a parameter-count gate without separate maintainer approval. Review must answer these questions:

1. Which external shape, if any, must its adapter preserve?
2. Do multiple values form a stable use-case command or value object in the owning bounded context?
3. Can equal Java types be exchanged without a compiler error?
4. Do the values share one lifecycle and invariant, or are multiple states being flattened together?
5. Does a proposed wrapper add ubiquitous language and validation, or merely hide the parameter
   count?
6. Is the transaction owner still explicit after the change?
7. Have all in-repository callers migrated so the positional Java member can be removed?

The accepted solution is the smallest module or parameter object that expresses the required
behavior and invariants. A deep module hides useful complexity behind a simple interface; class
extraction or a lower parameter count alone does not establish depth. Builders and generic
parameter bags are not accepted as the sole repair because they do not establish domain meaning or
prevent equal-typed argument swaps.

### Reviewed constructor exception

`NewOrderFixMessageHandler` has seven constructor parameters: four path collaborators, the admission
gate, a clock, and the session registry for duplicate detection. Retain this explicit coordination.
The dependencies have distinct types and responsibilities; a `Dependencies` wrapper would not add
a shared invariant. This review permits the existing seven-parameter constructor, subject to the
same review if responsibilities change.

Applicable compilation, tests, static analysis and source-aligned acceptance follow the [Local policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy).
