# Separate Local Certification From Environment Promotion

**Status: accepted**

Identifier notice: the repository also retains
[`0011-native-disruptor-sequencing.md`](0011-native-disruptor-sequencing.md).
Both historical files use ADR number 0011. Refer to this Local certification
decision by its full filename or title, not the ambiguous bare identifier.
Do not renumber historical links without a separately reviewed migration.

Scope note: This ADR established the Local-versus-environment-promotion
boundary. Its historical Redis and production-shaped topology references
do not establish the current required workload set. ADR-0015 retired the
dedicated Local Market Data Redis/Streamer path, and ADR-0018 accepts the
five-owner Unified Market Data target. The current full Local verification
runbook remains the operational authority for what must actually execute.

At adoption, the repository-owned local production-like gate was the completion
boundary. Its required runtime images, production-shaped Kafka, PostgreSQL,
Redis, Debezium, Kubernetes, restart, replay and end-to-end cases describe the
original test scope. The current complete Local gate uses the maintained
`verifyAllScope` and `verifyAll` contract. It must exercise the current
source-owned topology and required checks without restoring retired legacy
Market Data resources solely because this historical list included Redis.

Staging and production remain separate deployment templates. Those templates retain placeholders
for registry references, digests, endpoints, CIDRs, and credentials. Local image digests provide
evidence only. They do not serve as approved promotion identities. External registry publication
and production certification therefore do not block the local release inventory.

This separation keeps local verification executable and repeatable. It does not weaken the later
promotion contract. Render a template only after its environment-owned values are supplied.
