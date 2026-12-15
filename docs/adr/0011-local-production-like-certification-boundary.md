# Separate Local Certification From Environment Promotion

**Status: accepted**

Two ADRs share number 0011; refer to this decision by full filename or title.

Local certification uses the applicable [L0–L3 acceptance policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy). Select the required native verification entry points without weakening their scope. External environment promotion is separate.

Staging and production remain separate deployment templates. Those templates retain placeholders
for registry references, digests, endpoints, CIDRs, and credentials. Local image digests provide
evidence only. They do not serve as approved promotion identities. External registry publication
and production certification therefore do not block the local release inventory.

This separation keeps local verification executable and repeatable. It does not weaken the later
promotion contract. Render a template only after its environment-owned values are supplied.
