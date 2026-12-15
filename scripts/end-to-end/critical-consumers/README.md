# Critical consumer end-to-end certification

The selected deployed scenario is `BackendAcceptanceKubernetesTest`, selected by default by
`:tools:kubernetes-tests:kubernetesTest`.
The Java test uses `sql/resting-buy-*.sql` and `sql/matching-recovery-progress.sql`.
`KubernetesCriticalDelivery` owns the live PostgreSQL fault and fail-closed
delivery requirement; `KubernetesTradingClose` owns terminal close-day evidence.
See the [Local verification runbook](../../../docs/verification/local-production-like-certification.md).
