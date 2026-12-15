# Retire pre-release compatibility after repository cutover

Status: accepted.

SimpleMatch is an isolated project under active development. It has no external consumers,
production release, or historical production data. Design for the final current contracts.
Remove obsolete contracts, schema branches, adapters and migration-only tests without
replacement when no current requirement depends on them. Otherwise update every active
producer, consumer, persisted representation and relevant test together. Historical source,
wire, schema, configuration and telemetry compatibility with retired paths is not required.
Do not introduce compatibility bridges, dual writes or historical data upgrades solely
to preserve an obsolete development version.

Fresh-state verification may use explicitly owned disposable data. Ordinary restart,
crash recovery, deterministic replay and durable business invariants remain current
contracts within a running deployment. This decision does not grant permission to
reset authoritative recovery state or delete shared or unowned resources.

New Risk Admissions must persist the authoritative Routing Policy identity and explicit partition
together. The clean pre-release schema therefore does not represent policy-less or unassigned
Admissions.

This decision retains legitimate boundaries that remain necessary:

- FIX anti-corruption adapters.
- Gateway WAL mapping and versioning.
- Translators between bounded contexts.
- Compatibility checks for contracts that remain active.
