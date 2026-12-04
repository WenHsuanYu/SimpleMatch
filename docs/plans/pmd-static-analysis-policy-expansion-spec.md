# PMD quality policy: current authority

The [accepted PMD ADR](../adr/0001-pmd-quality-policy.md) and
[operational rule reference](../reference/pmd-quality-policy.md) define the
current policy. Its single authoritative executable ruleset is
[`config/pmd/simplematch-design.xml`](../../config/pmd/simplematch-design.xml).
Any proposed additional rule or exclusion requires separate explicit maintainer
approval and real project `staticAnalysis` validation.

The [archived expansion specification](archive/pmd-static-analysis-policy-expansion-spec.md)
records a superseded individually enumerated policy and does not govern
the current category-import implementation.
