# Open Trading Query security decisions

The following decisions concern future external access and account-data capabilities. Current application behavior is specified in [Trading Query](README.md) and the [security specification](security-external-access-spec.md).

| ID | Decision | Status / resolution needed | Approval gate |
| --- | --- | --- | --- |
| OD-01 | Client population | Stable independently provisioned M2M principal; external issuer identity mapping and non-reassignment procedure. | External identity design |
| OD-02 | Grant approval | Production approval authority, credential provisioning, deployment, Secret management and emergency responsibility. | Production governance |
| OD-03 | Revocation target | Five-minute operational SLO candidate only; approve measurement origin and goal. No hard SLA without enforcement evidence. | Production lifecycle |
| OD-04 | Emergency revocation | Executable disable/isolation, completion proof and failure escalation. | Production lifecycle |
| OD-05 | Authorization Server/profile | Provider/profile/binding capability remain unselected. | OAuth approval |
| OD-06 | Certificate identity/PKI | Required / unresolved: profiles, roots, issuance, renewal/revocation, active-connection/resumption handling. | Before Phase 5 |
| OD-07 | Certificate/token binding | RFC 8705 preferred candidate; alternative requires equivalent explicit verifiable contract and approval. | Phase 5 entry spike |
| OD-08 | TLS termination/proxy evidence | XFCC SanitizeSet candidate; decide verifier location, trusted transfer/parsing, stripping and direct-path rejection. | Phase 5 entry spike |
| OD-09 | Backend TLS client identity | Authenticated HTTPS direction approved; Gateway-specific backend mTLS preferred when trusting metadata. Verify actual identity enforcement, not shared-CA membership alone. | Before Phase 5 |
| OD-10 | Market Reference disclosure | External disclosure policy; no anonymous publication implied. | External release |
| OD-11 | Freshness visibility | External embedded metadata disclosure; operations-read stays independent of Account Grants and OAuth scope. | External release |
| OD-12 | Rate limits | Required / unresolved: lab per-proxy vs global/per-client production budgets, trustworthy key and failure behavior. | Phase 3 / external release |
| OD-14 | Gateway deployment | Required / unresolved: pinned compatible releases, host, namespace, trust provisioning, route support and CNI enforcement. | Phase 3 lab; Phase 5 production |
| OD-15 | Opaque retirement | Explicit modes/no downgrade approved; coexistence, cutoff and retirement proof unresolved. | Phase 4 migration; mandatory final Phase 5 gate |
| OD-16 | Transport | Development validation with replaceable trust/identity configuration; test certificates do not waive production TLS verification. | Before staging/production use |
| OD-17 | Effective revocation and rollback | Production in-flight completion, effective cutoff and authority independent of image rollback; unsafe rollback leaves reads unavailable. | Production lifecycle |
| OD-18 | External response schema | Approve minimal external disclosure and compatibility policy; full checkpoints remain authorized operations diagnostics. | External release |
| OD-19 | Account semantics and revision | Daily capacity uses Account-owned revisions; external publication and strict client-observed monotonicity remain separate decisions. Cash balance/settlement excluded. | External release |
