# Query Security and External Access Specification

This document defines the current application security contract and separately gated external access design.

Companion documents:

- [Open security decisions](security-decision-register.md).
- [Account semantics and revision review](account-summary-semantics-review.md).
- [Phased implementation and evidence plan](../../../docs/plans/query-security-cache-implementation.md).
- [Current Query overview](README.md), [domain ownership](../../../CONTEXT.md), and
  [current rebuild procedure](../platform/query-service-rebuild.md).

## 1. Scope, authority and evidence boundary

External transport, production governance and new domain capabilities require separate approval.

MUST indicates a requirement, SHOULD a recommended default, MAY an optional capability.
An approved direction is not approval of a candidate mechanism, production SLO or release.
Use the repository development workflow, Spring Environment configuration authority, existing
Gradle conventions, Flyway migrations and Kustomize overlays.

## 2. Architectural invariants

| ID | Required property |
| --- | --- |
| INV-01 | Every protected read establishes a trusted Query principal. |
| INV-02 | Account, Order and Execution reads are authorized using trusted resource account ownership. |
| INV-03 | Missing, invalid, disabled, conflicting or ambiguous required security inputs default to denial. |
| INV-05 | FIX, operator credentials, network reachability and resource IDs imply no Query read privilege. |
| INV-06 | Direct Query access enforces the active mode, including binding evidence in final mode; only explicitly minimal health endpoints are exempt. |
| INV-07 | Once revocation is effective under the approved contract, old instances or rollback cannot restore access. |
| INV-08 | Query security adds no synchronous dependency to matching, admission or other trading-critical execution. |
| INV-09 | Final external certificate and OAuth identity have a verifiable binding; independently valid unrelated credentials are rejected. |
| INV-10 | Only approved external host/method/path combinations are exposed; future routes and management paths default to denied. |

Query remains a downstream read model. It MUST NOT read another service's schema or act as Account/Risk/Admission authority. Rebuild permission remains separate from read permission. Local/test/staging/production share sensitive-route
authorization semantics; lab-only transport is an explicit evidence boundary, not an auth bypass.

## 3. D1 — Stable Query client principal

An immutable Query-specific principal represents an independently provisioned M2M/API client, without individual-user delegation. One
institution may have multiple principals; one principal may have multiple grants; multiple
principals may read the same account. Machine identity does not establish individual-user
attribution. Account ID, FIX session, JWT bytes and certificate serial are not principal identity.

Verified credentials map to a registered principal, then server-owned account grants. Credential
rotation preserves that mapping. Principal identity must not be silently reassigned to another
client. OAuth `(issuer, subject)` is a candidate key, conditional on the issuer's stable identity
contract; a different approved client claim may be needed. Arbitrary claims/headers never
self-register principals or grant accounts.

## 4. D2 — Authentication modes and transport

Authentication establishes the verified caller. Authorization decides which account resources
that caller may read. A valid credential or OAuth scope alone does not confer account grants.
Spring Security owns the HTTP filter chain and security context. Query owns principal mapping
and account policy; do not build a custom OAuth server or JWT crypto framework.

### Initial mode and transport gate

The Local mode uses independently generated high-entropy opaque credentials, protected provisioning, SHA-256 verifiers (not plaintext), bounded parsing, constant-time fixed-size digest comparison, disabled-state checks and bounded approved rotation overlap. OAuth requires an approved provider and separate implementation. Never reuse FIX passwords or rebuild tokens. Do not log tokens, secret policy material or authorization headers.

A controlled local security lab MAY use synthetic credentials over loopback/port-forward to
prove application security. The tunnel/HTTP arrangement is not evidence of production transport
security. Staging/production MUST use an approved encrypted, server-authenticated channel before
real bearer credentials are used. Native Query HTTPS is a candidate; Envoy/client mTLS need not
be introduced in Phase 1. An unprotected production listener carrying real credentials fails
the transport gate. No production disable-auth flag is allowed.

Later security phases MUST remain testable in development with synthetic identities and independently supplied
trust material. A self-signed local test CA with distinct client/Gateway/server certificates is
a candidate; explicitly trusted leaf certificates are an alternative subject to capability and
lifecycle verification. A test CA still provides PKI responsibilities. Neither choice permits
trust-all validation, skipped server identity checks or a final certificate-binding bypass.
Keep trust stores, expected identities, issuer/audience and provisioning references configurable
through Spring Environment and existing overlays; do not add a generic certificate framework.
Production substitution requires fresh environment-specific trust/rotation/revocation evidence,
not merely a configuration swap. No production CA/provider or certificate mechanism is selected.

These distinctions follow [TLS service identity verification](https://www.rfc-editor.org/rfc/rfc9525.html)
and [RFC 8705](https://www.rfc-editor.org/rfc/rfc8705.html): its self-signed OAuth client
authentication method does not by itself prove the selected Gateway listener supports that
trust model or that a proxy preserves trustworthy certificate evidence.

### OAuth mode

Use Client Credentials for approved M2M requirements; OIDC browser login is not implied. Prefer
a compatible Spring Security Resource Server and assess RFC 9068 as the access-token profile.
Require approved issuer, signature, algorithm allowlist, audience, expiration, applicable nbf,
stable registered identity, token type/purpose and profile-specific client claims. Reject ID
tokens, missing required claims, wrong-service tokens and ambiguous identity mappings.

Define bounded JWKS resolution/cache/rotation/outage behavior; do not follow attacker-controlled
key URLs or accept unverifiable tokens. Offline JWT validation does not provide immediate
revocation. JWT failure MUST NOT fall back to weaker opaque authentication. A coexistence plan,
if approved, must unambiguously select the verifier and document retirement. Token identity and grants alone do not establish external certificate binding.

### Final external mode

External mTLS and OAuth access tokens are both required. RFC 8705 certificate-bound tokens are
the preferred candidate, subject to IdP/controller capability verification. A JWT confirmation
thumbprint must be checked against trusted evidence of the external TLS peer certificate.
Unknown/untrusted/expired certificates, missing binding, mismatch, and unrelated client tokens
are rejected. Certificate issuance, trust roots, renewal, revocation, emergency disablement,
active connections and session resumption require explicit operational and convergence contracts.
Final external routes cannot retain opaque-only or JWT-only bypasses.

## 5. D3 — Query-local account grants and revocation

Approved in principle: validated, versioned, server-owned local policy snapshots mapping
`principalId -> Set<CanonicalAccountUUID>`. No wildcard, implicit administrator, FIX or operator
grants. Reject invalid/ambiguous mappings. Missing mandatory policy prevents protected reads.
Choose one configuration authority and explicit Spring Environment precedence; do not introduce
a second file-loader framework. Each request uses a consistent validated policy snapshot.

Separate Grant Approval Authority, Provisioning Operator and Query Enforcement responsibilities.
Kubernetes administration alone is not business approval to grant financial-account access.

For external production use, define effective revocation, maximum request lifetime, in-flight completion, emergency disable/isolation, failed rollout and rollback protection. Verify actual policy adoption and old-instance, direct-path and existing-connection behavior.

Local synthetic credentials are generated before deployment by the fixture provisioner, not by Query Pods. Every serving replica receives the same approved policy version and credential mappings. Protect credentials from source, logs, APIs and evidence; nonsecret fixture identities and grants may be versioned. Production grant governance, Secret management and emergency revocation responsibilities require independent approval.

The five-principal Lab matrix is approved in principle: A→X, B→Y, C→X/Y, Operations→operations-read
only, D→no accounts/operations; all enabled principals may read Market Reference. Provide X/Y
Orders with and without Executions and a verified missing parent. V2 removes only C→Y; prove
C→Y denial plus C→X and B→Y success across the relevant routes. The rebuild operator remains
outside this matrix, with negative tests for credential misuse in both directions.

The Local V1/V2/V3 policy replacement contract is defined in [Query verification](README.md#verification). Normal healthy-cluster Pod replacement is not emergency cutoff or network-partition fencing. Policy changes preserve projection data and consumer offsets. For future production revocation, define effective isolation separately from reopening: no old-policy response may be generated after effectiveness; already sent bytes cannot be recalled. Unsafe rollback leaves protected reads unavailable.


Five minutes is only an **operational SLO candidate**, not an approved SLA or hard guarantee.
Hard bounds require an evidenced mechanism such as a policy lease, mandatory version check or
reliable isolation of stale instances; none is selected here. Application rollback must not
reintroduce revoked policy. Grant, OAuth client/token and certificate revocation have distinct
responsible boundaries and must be tested separately.

## 6. D4 and D5 — External routing and proxy trust

Envoy Gateway is approved in principle as the target external boundary. PKI and Authorization
Server remain external responsibilities. Pin compatible Envoy Gateway and Gateway API versions
after capability verification; prefer standard GatewayClass/Gateway/HTTPRoute/BackendTLSPolicy,
using implementation-specific policies only where necessary.

Only approved hosts and methods for these routes may be externally published:

```text
GET /api/v1/accounts/{accountId}/summary
GET /api/v1/orders/{orderId}
GET /api/v1/orders/{orderId}/executions
```

These are application templates, not literal HTTPRoute variable syntax. Verify exact/prefix/
regex and method support, normalization, trailing/duplicate slashes, encoded separators,
HEAD/OPTIONS and unknown child paths. Limit allowedRoutes, namespace attachment and modification
RBAC. No broad `/api/v1/**` publication. Rebuild, Actuator and internal Freshness are not external
routes. Market Reference requires its own approved disclosure policy. Query also defaults
unknown/protected routes to denial independently of Gateway routing.

Production backend transport must authenticate Query's TLS server identity. If Query trusts
forwarded certificate metadata, it must also authenticate the metadata sender as an explicitly
authorized Gateway. Backend mTLS with Gateway-specific identity is the preferred candidate;
trusting every certificate under a shared CA is insufficient. XFCC SanitizeSet is a candidate,
not a capability already verified for the chosen controller. Strip spoofable external identity
headers, specify unambiguous metadata parsing and fail closed on missing/ambiguous evidence.
The backend peer certificate is Gateway identity, not the original external client certificate.

Before Phase 5, document who validates certificates/JWT/binding, the exact evidence transfer,
how direct ingress is rejected and how forged headers are defeated. Capability spike must prove
IdP binding plus Envoy forwarding plus Query backend identity verification. Without that proof,
do not claim RFC 8705 completion. No legacy direct path may bypass final binding requirements.

NetworkPolicies are additive: remove/narrow applicable broad allows, not just add a restrictive
policy. Verify namespaces/selectors, DNS/dependency egress, probes and actual CNI enforcement.
Control-plane/port-forward access needs separate RBAC. Rate limiting is separate from grants;
local buckets are per proxy, not cluster-global. Per-client limits require a trusted identity
key. Limits, distributed enforcement and failure behavior remain decisions, not defaults.

## 7. Authorized PostgreSQL read contract

All four business routes read Query-owned PostgreSQL.

Authenticate first. Account Summary compares the requested canonical account to active grants,
then reads Query PostgreSQL and validates returned identity. Order obtains trustworthy ownership
from Query's durable projection and checks that account grant; subsequent data reads are scoped
to authorized order/account identity. Executions first establishes parent existence/ownership,
then validates every returned execution's parent and account. Inconsistent durable data fails
closed; it is not silently filtered into apparent success. Do not assume order ownership is
immutable: the current upsert can overwrite account_id. Resolve/check the read race or enforce
an approved invariant before claiming correctness.

| Condition | HTTP contract |
| --- | --- |
| Missing/invalid required HTTP credential | 401, suitable authentication challenge, no resource disclosure |
| Authenticated unauthorized or absent resource | Same deliberate 404 existence semantics |
| Non-resource-specific permission denial | 403 where appropriate; never override resource-existence concealment |
| Authorized existing order without executions | 200 with empty collection |
| Invalid resource UUID after authentication | 400 |
| Unsupported method on an otherwise matched route | 405 where applicable after the applicable security checks |
| Rate limit exceeded | 429 under the approved Gateway contract |
| Required ownership/policy dependency unavailable | 503 or approved fail-closed unavailable response |
| Invalid mandatory policy | Reject activation/readiness or protected reads; no permissive fallback |

TLS rejection may occur before HTTP. Internal failure reasons remain observable without
leaking resource existence. Protected responses/errors use appropriate `Cache-Control: no-store`.
Minimal health routes must remain probe-compatible. Rebuild remains explicitly operator-token
authorized; adding Spring Security must neither bypass nor accidentally disable its protection.

Market Reference requires an authenticated QueryPrincipal; public exposure requires separate approval. Operations-read is a Query-local permission independent of Account Grants and OAuth scopes. Principal credentials cannot replace the rebuild operator token or vice versa.

| Route | Local Lab access |
| --- | --- |
| GET /api/v1/orders/{orderId} | QueryPrincipal, trusted ownership, Account Grant |
| GET /api/v1/orders/{orderId}/executions | QueryPrincipal, existing parent ownership, Account Grant |
| GET /api/v1/accounts/{accountId}/summary | QueryPrincipal, Account Grant |
| GET /api/v1/market-reference/{tradingDay}/{venueMic}/{symbol} | Authenticated QueryPrincipal; no external publication approval |
| GET /api/v1/freshness | QueryPrincipal with explicit operations-read permission |
| POST /internal/query/rebuild | Independent operator credential; opt-in route remains controlled |
| Minimal liveness/readiness | Infrastructure probes, minimal disclosure |
| Other management routes | Default deny |

Match actual routes/methods; a family wildcard is not authorization for future children.
An operations-only principal can also read Market Reference by the authenticated-client rule,
but has no implicit account grants. Integrate rebuild with an exact security-chain boundary
and route-specific CSRF review; no broad /internal/** exemption or Query bearer prerequisite.
Test valid operator-only requests as well as read-token-only rejection through real HTTP filters.

Ordinary response envelopes omit full checkpoints, retained on operations-read /freshness. Do not fabricate asOf, authority revision or zero-lag claims.
The selected v1 envelope retains data and freshness.projectionState, including NO_GAP_RECORDED
with the conservative mapping in the plan. That state never means caught up to Kafka. A claim
that data and freshness share a snapshot requires a consistent PostgreSQL read snapshot; otherwise
identify freshness explicitly as an independent diagnostic observation. Full internal checkpoint
and replay validation remain required. Do not introduce duplicate DTO support without an approved compatibility requirement.
Future supported external contracts require explicit migration before breaking releases, not a legacy anonymous endpoint or disclosure bypass.

## 8. Phase 2 consistency contracts

Account Summary is a last-applied reservation lifecycle projection, not account balance aggregation; see [Account semantics](account-summary-semantics-review.md). Authoritative available trading capacity is a separate future domain objective requiring an Account/Risk-owned contract. Cash-balance engineering is excluded.

| ID | Required consistency property |
| --- | --- |
| CON-03 | Client-observed monotonic reads require a proven source/version/order contract. |
| CON-04 | Source-to-projection lag and reported freshness are distinct quantities. |
| CON-05 | Payload, checkpoint and necessary generation have consistent PostgreSQL snapshot semantics, backed by atomic projection writes. |

For future availability requirements, compare coordinated maintenance with durable generation fencing. Maintenance stops protected reads, drains requests and coordinates all writers before reset/replay; define failure/resume boundaries. Replica count alone is not a fence. Generation requires trusted authority, transactional reset and multi-replica visibility. Neither design is preselected.

Establish a trustworthy comparable per-account revision. Timestamp, UUID event ID, reservation-local version and offsets from different partitions are not proven per-account revisions. Consider database reads, in-flight responses, projection restore and cross-replica reads; a local revision counter alone cannot guarantee business ordering. Assess a client minimum revision/consistency token with epoch and unavailable semantics if strict monotonic reads are required. Never advertise current Account/Matching authority state from this projection.

Payload/freshness/generation must use an approved consistent snapshot, e.g. short PostgreSQL
REPEATABLE READ for multiple SELECTs. Read-only transaction annotation alone is insufficient.
Verify projection data, inbox and checkpoint commit atomically: a correct read snapshot cannot repair incorrect writes.

## 9. Threat model and observability requirements

The external threat model covers unauthenticated and cross-account callers, unauthorized workloads, spoofed proxy metadata, stale policy replicas and corrupted durable data. Explicitly define trust in the Authorization Server, PKI, provisioning authority and Query-owned PostgreSQL. Cluster administration is not business grant approval.

Record authentication/authorization rejection categories, effective policy version, rollout state, JWKS/TLS failures, Gateway rate-limit events and ownership failures. Use approved principal and correlation identifiers for audit without tokens, private keys, raw authorization headers or
entitlement registries. Avoid raw account/order/credential IDs as unbounded metric labels.
Define retention/access for audit evidence during operational review; do not invent values.
Internal diagnostics must distinguish concealed 404 denial from unavailable dependencies without
revealing unauthorized resource existence in HTTP responses. Secret rotation/revocation evidence
must remain redacted, including client scripts and TLS debugging output.

## 10. Delivery and release boundary

Future external phases have independent approval and security gates; integrated acceptance does not defer phase-local tests. Use the current Local acceptance policy for applicable deployed evidence.

Final completion requires approved external routes with both verified certificate and OAuth
credentials, Query-enforced grants, no direct or legacy bypass, and reproducible rotation/revocation/transport/multi-replica evidence. Candidate SLOs and mechanisms require approval and evidence.

## 11. Authoritative reference entry points

Verify selected release compatibility before using examples; links are not capability evidence.

- [OWASP object authorization](https://owasp.org/API-Security/editions/2023/en/0xa1-broken-object-level-authorization/)
  and [authorization guidance](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html).
- [Spring Security architecture](https://docs.spring.io/spring-security/reference/servlet/architecture.html)
  and [JWT Resource Server](https://docs.spring.io/spring-security/reference/servlet/oauth2/resource-server/jwt.html).
- [RFC 6750](https://www.rfc-editor.org/rfc/rfc6750.html),
  [RFC 8705](https://www.rfc-editor.org/rfc/rfc8705.html),
  [RFC 9068](https://www.rfc-editor.org/rfc/rfc9068.html).
- [HTTPRoute](https://gateway-api.sigs.k8s.io/reference/api-types/httproute/),
  [external mTLS](https://gateway.envoyproxy.io/docs/tasks/security/mutual-tls/),
  [backend TLS](https://gateway.envoyproxy.io/docs/tasks/security/backend-tls/),
  [backend mTLS](https://gateway.envoyproxy.io/docs/tasks/security/backend-mtls/),
  [rate limiting](https://gateway.envoyproxy.io/docs/concepts/rate-limiting/),
  [NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/).

## 12. Additional security lifecycle contracts

### A2 — Certificate revocation and connection lifecycle

Handshake validation and revocation on established connections are distinct controls. Before
final mTLS deployment, define issuer/revoker, trusted CAs, supported CRL or equivalent mechanism,
distribution and effective adoption on EVERY serving Envoy replica. Do not assume CRL updates
close existing connections or that a single replica's update establishes global effectiveness.

After effective revocation, new connections with the revoked certificate MUST be rejected.
Existing keep-alive connections need an explicit allow-until-boundary or reject policy; if
continued requests are forbidden, enforce termination, drain or request-level rejection.
Test session resumption under the pinned runtime configuration. If necessary validation cannot
be demonstrated, disable resumption on the affected listener or use another verified mitigation.
No immediate-revocation claim without connection-lifecycle evidence.

When certificate-bound tokens are selected, compare token thumbprint with trusted external-peer
evidence. Specify bounded old/new certificate overlap and behavior of existing tokens during
rotation. An old token cannot be accepted using a certificate that is no longer acceptable under
effective policy; replacement certificate plus old token must fail binding. Token expiration
alone does not satisfy emergency revocation. Token and certificate revocation remain separate.

Phase 5 evidence must include CA/revocation architecture, verified mechanism support, effective
configuration of all serving replicas, new/established/resumed connection tests, measured
propagation, rotation/binding tests, limitations and emergency procedure. Include backend Gateway
client-certificate rotation and rejection of unapproved Gateway identities. Fresh-handshake chain
validation alone cannot complete this gate; Phase 6 extends, not postpones, these tests.

### A3 — Principal, credential and policy lifecycle

Principal IDs are immutable, unique and never reassigned after retirement. Document suspension,
disablement, deletion, reactivation and retirement transitions. Disabled principals cannot
establish an authorized Query identity under effective policy. Rotation preserves identity;
new registration receives no automatically transferred grants. An issuer/subject change cannot
silently inherit grants; approved external mapping requires uniqueness/non-reuse and rejects
duplicates/conflicts. Old credentials cannot recreate a disabled principal or restore a grant.

Document credential issuance/distribution, verifier storage, rotation/overlap, expiry/disablement,
emergency revocation, audit and legacy retirement. Distinguish Grant Approval Authority,
Credential Provisioning Operator, Deployment Operator and Query Enforcement Service. Kubernetes
permission is not business account-access approval.

Designate one authoritative security policy source per environment for principal registration/
status, credential mappings, grants, policy version and revocation. Spring Environment remains
runtime resolution authority; Secrets should hold sensitive verification material. Document
ownership and precedence across Secrets, ConfigMaps, environment variables and any approved
registry; no silent overrides or independent configuration framework.

Before activation validate duplicate IDs/mappings, canonical accounts, required fields, supported
policy schema, verifier configuration, grants referencing unknown/disabled/retired principals and
invalid/regressing policy versions. Authentication and authorization use compatible coherent
immutable snapshots. Invalid activation fails closed, never defaults open. The lifecycle design
must specify atomic removal/deactivation of grants when disabling a principal so these rules do
not conflict. A rejected update must not be mistaken for completed revocation.

Specify how each replica obtains, validates, activates and reports policy, and when it stops
protected serving if its lifecycle contract cannot be met. Secret environment updates require
container replacement to observe changes; volume propagation and application reload must be
verified separately. No Secret-update-equals-adoption assumption. Independently control application
and policy rollback so old bundles cannot restore grants. Prove version non-regression across
restart/rollback using the approved authority mechanism; a version label alone is not enforcement.

### A4 — HTTP security and response contract

The actual version-compatible Spring Security chain authenticates before protected controller
operations and establishes QueryPrincipal. No unintended anonymous, Basic, Form Login or session
fallback. Direct Query access follows the same rules as Gateway-routed requests.

| Route | Default application access rule |
| --- | --- |
| GET account summary | Authenticated principal plus account grant. |
| GET order | Authentication, trusted order ownership and account grant. |
| GET order executions | Authentication, existing parent ownership and account grant. |
| GET market-reference | Explicit authenticated-client policy; public exposure separately approved. |
| GET freshness | Internal-only operations policy, not automatic permission from any network location. |
| POST internal/query/rebuild | Separate operator authentication and controlled deployment. |
| Actuator liveness/readiness | Minimal health for approved infrastructure. |
| Other Actuator routes | Explicit internal operations policy. |
| Unknown routes/methods | Default denial or appropriate routing error; test generated HEAD/OPTIONS behavior. |

Section 7 defines status semantics. OAuth uses RFC 6750-compatible WWW-Authenticate: Bearer
challenge for absent credentials and appropriate invalid_token for invalid access tokens.
Account-specific denial preserves concealed 404 semantics without sensitive error descriptions.
The initial provisioned opaque scheme documents HTTP Bearer use without claiming OAuth issuance.
Do not expose tokens, verifier internals or confidential grants in challenges/errors.

Sensitive Account/Order/Executions responses use no-store by default. Document ambient cookie credentials, if any. Stateless explicit-bearer chains
MAY disable CSRF when justified; do not globally disable CSRF without reviewing every chain.
Review the state-changing rebuild route separately and test its explicit operator credential/
CSRF handling. Do not accidentally add session authentication.

Phase 1 requires compatible Spring Security MockMvc/real filter-chain integration (entry points,
exceptions and route rules) plus PostgreSQL integration, not controller-only tests. Test credential
and principal failures, spoofed headers, cross-account reads, authentication-before-UUID parsing,
methods/routes, rebuild separation, challenges, cache headers and required dependency failure.
