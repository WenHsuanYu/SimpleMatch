# Critical Matching Event consumer historical CI record

## Continuous integration evidence

Before final history curation, the complete implementation and Kubernetes
configuration tree passed the following GitHub Actions runs on 2026-08-24:

- Java CI #250: repository-wide static analysis, the complete Java test suite,
  and QuickFIX certification passed.
- Flyway CI #215: Flyway contracts and PostgreSQL smoke checks passed.
- CDC CI #360: diff hygiene, connector contracts, Matching topic checks, Kafka
  durability checks, and the live CDC contract check passed.
- Local Resource Lifecycle CI #142: shell configuration/lifecycle contracts and
  the live kind registry/resource smoke passed.

The Java suite includes the Persistence transaction/replay tracer, Account
Authority final-event tracer, QuickFIX lifecycle tracer, live FIX admission
identity tracer, WAL identity restart tracer, durable consumer-progress restart
tests, unresolved-quarantine restart tests, oldest-unprocessed-age checks, and
pre-transaction blocking tests described above.

History curation must preserve the verified implementation tree. The curated PR
head must execute its applicable CI workflows again before review; final-head run
identifiers belong in the pull request description so recording them does not
create another documentation-only commit after CI completes.

## Remaining completion gate (historical 2026-08-24 status)

At the time of this historical record, Issues #130, #131, and #132 remained open until the repository-owned local
production-like environment executes the required PostgreSQL/Kafka failure and
restart scenarios. That gate must use the retained production-shaped dependency
and deployment path rather than treating H2, mocked remote dependencies, or
GitHub Actions as deployment certification.

QuickFIX socket delivery remains at least once by design. Repository tests prove
stable delivery and execution identities plus durable pending-intent recovery,
but the remaining local certification must still exercise disconnect, resend,
and restart behavior through the production-shaped FIX session path before #132
is considered complete.

Gateway operational admission composition remains separate GO-1 work. The three
consumer-status Modules now expose readiness, next Kafka positions,
oldest-unprocessed age, and quarantine state; the live admission Adapter combines
those facts with Kafka end offsets and observation time for the
Gateway operational Interface. Full trading identity comparison belongs to Risk
and Matching; Kafka/consumer observations do not carry or copy that identity.
Event validation and conflict handling remain required. That aggregation does
not belong inside the Account or Persistence Modules.

The three issues were subsequently closed on 2026-08-27. Their historical `PARTIAL`
assessment and outstanding acceptance criteria describe the earlier evidence boundary;
issue closure alone is not proof of current-source Local `verifyAll` certification.
