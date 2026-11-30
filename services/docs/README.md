# SimpleMatch Service Contracts

The service-owned documents below are the primary maintained contracts.
Each separates **CURRENT** source behavior, **TARGET** accepted but
unfinished ADR obligations, **HISTORICAL** evidence and **UNVERIFIED**
deployment or certification claims. Source, configuration, executable tests
and owning GitHub Issues control actual implementation status. A plan,
old ADR or dated PASS cannot supersede current source or establish a new
Local deployment result.

Keep **unfinished ADRs** in `docs/adr/` until their implementation and
required acceptance are verified; copying their open requirements into the
service contract is not an ADR closure or reason to archive them. Retired
plans, studies and source-pinned evidence belong in their category
`archive/` after references and unique acceptance obligations have been
reconciled. Cross-service invariants live in `CONTEXT.md` and
`GLOSSARY.md`; services link rather than redefine their wire formats.

- [Phase 1 Trading Release inventory](../../docs/status/archive/phase-1-capability-inventory.md) —
  retained release baseline, source-scoped evidence, dependencies, and historical acceptance.
  Use owning GitHub Issues for later implementation status and current gate dependencies.
- [Architecture](architecture/README.md)
- [Contracts](contracts/README.md)
- [Platform](platform/README.md)

## Maintained service contracts

- [Account service](../account-service/docs/README.md)
- [Risk service](../risk-service/docs/README.md)
- [QuickFIX gateway](../quickfix-gateway/docs/README.md)
- [Persistence service](../persistence/docs/README.md)
- [Query service](query-service/README.md)
- [Native Matching](../../matching-engine/README.md)
- [Unified Market Data](../market-data-projection/docs/README.md)

The [Market Reference offline builder](../../config/market-reference/README.md)
is a CLI capability, not a continuously running market-data service.
The old Projection/Streamer/Market Data CDC pipeline is not a second
approved service contract. Generic PostgreSQL provisioning tools retain
their own command-interface README files, not an application business contract.

## Supporting cross-service references (not additional service authorities)

- [Domain context map](../../CONTEXT.md) and [vocabulary](../../GLOSSARY.md)
  own shared boundaries and naming.
- [Complete Local verification runbook](../../docs/verification/local-production-like-certification.md)
  owns the runnable `verifyAll` selection and evidence contract.
- [Accepted but unfinished decisions](../../docs/adr/) retain their
  original scope, rationale and outstanding gates.
