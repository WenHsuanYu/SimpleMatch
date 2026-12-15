# Build one offline Market Reference Artifact per trading day

Status: accepted. ADR-0018 defines the five-owner topology.

## Context

Market Reference changes only at a controlled daily boundary; an online publication and projection pipeline adds unnecessary runtime consistency dependencies.

SimpleMatch is pre-release and isolated. It requires one complete Phase 1 universe and stable
routing assignments for each Asia/Taipei trading day. It does not require intraday route changes
or a migration path that preserves compatibility for external consumers.

## Decision

Market Reference is an offline repository tool. It acquires and normalizes official TWSE and TPEx
facts. It produces one final immutable `market_reference.json` for each trading day. Risk and all
five Matching pods mount and validate the exact same bytes at startup. The design has no runtime
Market Reference service, synchronous lookup, Market Reference outbox, or Market Reference Kafka
topic.

The artifact contains four sections:

- `metadata`.
- Reusable `marketRules`.
- Instrument facts in `marketSnapshot`.
- Complete, stable assignments in `routingPolicy`.

Every Phase 1 eligible XTAI and ROCO regular-board common stock has exactly one route. A known
unsupported instrument has an eligibility reason and no route. Five fixed partitions each hold up to 400 instrument order books.

The trading-day build uses complete official source data to produce one FINAL artifact,
including the day's official reference and limit prices. Missing, stale, partial, or
inconsistent source data fails closed.

Artifact identity is `tradingDay + contentSha256`. SHA-256 covers the exact UTF-8 file bytes.
The checksum remains outside the JSON to avoid a circular self-checksum. The builder
computes it automatically and refuses to overwrite a published day. Local uses one OCI
data image and an init container, regardless of artifact size.

Risk and Matching load the artifact only at startup.
The design permits no hot reload or intraday route change. An artifact or identity mismatch blocks
readiness. Gateway operational admission combines consumer readiness and opens only after every
required component agrees.

## Consequences

The daily workflow and deployment become operational gates. The trading hot path no longer needs
a runtime service or an asynchronous projection lifecycle for Market Reference. The single
artifact also makes configuration equality between Risk and Matching directly observable.

## Considered options

- This decision rejects runtime outbox/Kafka publication. Controlled daily deployment does not
  justify the additional runtime consistency boundary.
- This decision rejects Yahoo Finance as the authority because official TWSE and TPEx sources are
  available.
- This decision rejects separate artifact files for each partition. Risk and every Matching pod
  must validate one authoritative envelope and identity.
