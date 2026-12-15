# Risk service PMD module seams

Risk v2 admission validates commands through `OrderAdmissionValidator`.

The Spring composition root is split by responsibility: shared runtime/JDBC/transaction
infrastructure is configured separately from Admission and Submission collaborators. Bean names and
the application-owned transaction template remain unchanged. `OutboxRecord` exposes event, routing,
payload, and aggregate groups directly to the JDBC adapter; only that adapter flattens them into the
unchanged outbox row.

The production Gateway submits validated v2 `NewOrderCommand` and `CancelOrderCommand` messages to Risk.

`OrderAdmissionApplicationService` owns synchronous validation, backpressure, and remote account
reservation orchestration. `AdmissionLifecycleTransactions` is the deep application module for
the two local transaction seams: it commits pending journal state, and it commits terminal journal
state with its outbox record atomically. The module receives the bounded `TransactionTemplate`,
while JDBC repositories, validation policy, and outbox factories remain adapters and policies that
do not open their own business transactions.
