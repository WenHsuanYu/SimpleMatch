# Risk service PMD module seams

Current Risk v2 admission validates commands through `OrderAdmissionValidator`.
`SubmissionValidator` belonged to the retired v1 submission path. The extracted
assemblers, rejection policy, and decision factory are implementation details.
Do not treat the retired v1 validator or its previous PMD review as a current
production interface.

The Spring composition root is split by responsibility: shared runtime/JDBC/transaction
infrastructure is configured separately from Admission and Submission collaborators. Bean names and
the application-owned transaction template remain unchanged. `OutboxRecord` exposes event, routing,
payload, and aggregate groups directly to the JDBC adapter; only that adapter flattens them into the
unchanged outbox row.

The former `SubmissionCommand`, `RequestMetadata`, `OrderDetails`, and
`SubmissionValidator` classes are absent from current Risk service source.
Their historical constructor and PMD decisions do not define a current
compatibility boundary. The production Gateway submits validated v2
`NewOrderCommand` and `CancelOrderCommand` messages to Risk v2.

| Type | Rule | Reason | Retirement condition |
| --- | --- | --- | --- |
| Retired v1 submission model | Historical only | `SubmissionCommand`, `RequestMetadata`, and `OrderDetails` no longer exist in current Risk service source. | No pending v1 factory-retirement work is established by this record. |

`OrderAdmissionApplicationService` owns synchronous validation, backpressure, and remote account
reservation orchestration. `AdmissionLifecycleTransactions` is the deep application module for
the two local transaction seams: it commits pending journal state, and it commits terminal journal
state with its outbox record atomically. The module receives the bounded `TransactionTemplate`,
while JDBC repositories, validation policy, and outbox factories remain adapters and policies that
do not open their own business transactions.
