# Security

What is trusted, what each credential can do, and what is not built. Only built and tested behaviour is described. Related: [api](api.md), [fleet](fleet.md).

## Trust model

```mermaid
flowchart LR
    op["operator"]:::user -- "bearer token (role)" --> api["Admin API (TLS)"]:::ctl --> st[("control-plane store")]:::store
    ag["agent"]:::data -- "node id + secret<br/>node-to-node: mTLS + ES256 node token" --> cn["control node"]:::ctl
    tw["thin worker"]:::data -- "ES256 gateway token over wss" --> cn
    rel["release process"]:::user -- "signed software, pinned public key" --> ag
    classDef ctl fill:#1565c0,stroke:#0d47a1,color:#ffffff,stroke-width:2px
    classDef data fill:#2e7d32,stroke:#1b5e20,color:#ffffff,stroke-width:2px
    classDef act fill:#6a1b9a,stroke:#4a148c,color:#ffffff,stroke-width:2px
    classDef store fill:#f9a825,stroke:#f57f17,color:#000000,stroke-width:2px
    classDef user fill:#c2185b,stroke:#880e4f,color:#ffffff,stroke-width:2px
    classDef bad fill:#d32f2f,stroke:#b71c1c,color:#ffffff,stroke-width:2px
```

- The control-plane store is trusted storage. It holds only hashes of secrets, so reading it does not let anyone log in or impersonate a node, and no key exists in it that could mint credentials for other nodes.
- A node is trusted only as itself: labels come from its enrollment record, never from what it reports. Facts it reports are used for selection only.
- An operator is trusted up to the role of the token, which the node verifies before the API runs.

## Credentials

| Credential | Held by | Stored as | Scope |
|---|---|---|---|
| Enrollment token `<id>.<secret>` | an operator hands it to a node once | SHA-256 of the secret | enrolls up to `--max-uses` distinct nodes before it expires; carries the labels |
| Node secret | the node, in `--state-dir/node-secret` (mode 0600) | SHA-256 | authenticates one node id; revoked nodes are refused within 15 s |
| Operator token (JWT) | an operator or CI | not stored (signed by the node key; API tokens are PlexSpaces records) | role `viewer`, `operator` or `admin` in its `roles` claim; has an expiry |
| Cluster ES256 key | the control namespace or host only | PEM file | signs operator, gateway and node tokens and verifies them; whoever holds it can mint any token |
| Gateway token | one thin worker | file, mode 0600 | one node id and tenant, lifetime 1 s to 24 h |
| Software signing key (Ed25519) | the release process | private key file, mode 0600 | signs software releases |

Every refusal of a token (unknown, expired, used, revoked, wrong secret, node id taken) returns the same message, so a caller cannot probe which tokens exist. Enrollment tokens and node ids are single-use by a create-only write that only one concurrent replica can win.

## Admin API

- The Admin API is served by the node itself, on its one port and TLS configuration, behind the node's authentication layer. Bearer tokens carry a role in the `roles` claim (viewer reads, operator changes fleet state, admin, the tenant admin, also reads the audit trail). Access is declared once, in the proto (`option (plexspaces.security.v1.access) = {...}` on every method) and enforced by the node for gRPC and REST alike, before the request reaches our code; a node refuses to start when a mounted method has no declaration, and service code never checks a role. A test fails when a method lacks the declaration or a state-changing method is open to viewers.
- Operators come from PlexSpaces users and API tokens (`POST /api/v1/auth/tokens`). A node with no identity provider creates its first admin from `runtime.security.bootstrap_admin: {email, tenant_id}` in its release file; `tributary fleet api-token-create` then mints long-lived tokens for that user, which `api-token-list` shows and `api-token-revoke` cancels ([example](../examples/api-tokens/README.md)). For short tokens in CI and tests that need no account, `tributary fleet token-sign` signs one from the node's key file (it cannot be revoked one by one, so keep the key file as a root credential).
- TLS is the node's (`runtime.security.mtls` in the release file); clients verify the server certificate (`--admin-ca` for a private CA).
- Every mutation writes an audit entry (verified caller, method, resource) before it acts; no entry, no change. A refused call never reaches the API and is counted by the node's `plexspaces_grpc_auth_*` metrics. Audit entries are create-only and cannot be rewritten.
- Proof: `examples/admin-api/test.sh` (no token, wrong role and right role over gRPC and REST, audit names the caller) and `crates/controlplane/tests/node_auth.rs`.

## Checklist: where each rule is enforced and proved

| Rule | Enforced by | Proof |
|---|---|---|
| Operator tokens are ES256 JWTs with an expiry; an expired, foreign-key or tampered token is refused | the node's authentication layer (PlexSpaces), which verifies the signature with the cluster key and `exp` before the API runs. User tokens are not checked for audience (the node does not); node-to-node tokens carry and check issuer and audience | `api_contract.rs::an_expired_token_and_a_token_of_another_key_are_refused`, `node_auth.rs` |
| Deny by default | every RPC declares its roles in the proto; a node refuses to start when a mounted method has none; a method with no token is 401/`UNAUTHENTICATED` | `crates/proto/tests/conventions.rs`, `node_auth.rs`, `examples/admin-api` |
| A viewer never changes anything | the proto declaration, checked for every state-changing method | `conventions.rs::every_rpc_declares_who_may_call_it_and_a_viewer_never_changes_anything` |
| Per-node identity, never self-asserted | the leader takes a node's tenant, labels and group from its enrollment record; hello, heartbeat, usage and task messages carry no such fields, a mismatched node id or tenant is refused, and unknown fields are ignored | `crates/runtime/src/adapters/fleet.rs` `control_tests` |
| Node id cannot address another key | node ids match `[A-Za-z0-9][A-Za-z0-9._-]{0,255}`; enrollment refuses others and spends no token | `identity.rs` unit tests |
| Secrets are stored hashed and compared as digests | tokens and node secrets are SHA-256 hashed from a random 256-bit secret; the compare is between digests, so the bytes compared are not chosen by the caller (no timing signal on the secret itself) | `identity.rs` unit tests |
| Revocation | `RevokeNode` is a new version of the node record; `authenticate` reads the newest version, so the node is refused from then on; API tokens are revoked with `api-token-revoke` | `identity.rs::a_wrong_secret_or_a_revoked_node_is_refused`, `admin.rs` revoke test, `examples/api-tokens` |
| mTLS between nodes | the node's `runtime.security.mtls` (platform file); the Kubernetes manifests require the PKI Secret | `docs/deployment.md`, `examples/thin-agent` |
| Audit before action | `Admin::mutate` writes the audit entry (caller, method, resource, request id) and only then runs the action; no entry, no change | `admin.rs` unit tests, `api_contract.rs::one_request_id_names_the_response_the_audit_entry_and_the_log_line` |
| No secret in a reply, a log or a metric | errors are fixed text plus a field or resource name; store errors are logged with their cause and answered `INTERNAL`; the REST layer never echoes a body; fleet refusals carry fixed text | `secrets.rs` (key material, an API token and an enrollment token sent into every text position, over gRPC and REST, with a store failure and an oversize body) |
| A failed read is never an empty value | the store returns an error, callers use `?`, and a create-only log refuses a write over an existing version | `faults.rs` (EIO on one read: nothing written, stored bytes unchanged) |
| Bounded input | 4 MiB per Admin message, 1 MiB per agent message, rules on every field, a token-bucket quota per tenant, strict JSON on REST writes | `api_contract.rs`, `fleet.rs` `control_tests`, `conventions.rs` |
| Tenant isolation | a store serves one tenant; another tenant's name is "not found" before the store is read | `scale.rs::a_filtered_list_reads_a_bounded_slice_of_its_own_collection_only` |

## Node to node and thin workers

- Between nodes, traffic uses PlexSpaces node tokens (ES256 JWT) over mTLS, configured in the per-host platform file (`--release-config`, `runtime.security`). The Kubernetes manifests require the Secrets `tributary-node-jwt` and `tributary-node-pki`. Without `--release-config` a node runs embedded: no authentication, loopback only; use it for single-process runs and tests.
- A thin worker authenticates its WebSocket session with a gateway token signed by the cluster key; a token signed by another key is refused, and the leader closes a session whose token expires. Tokens are minted where the key lives (`tributary gateway-token`), written atomically with mode 0600. In the Kubernetes thin-worker variant a CronJob mints one Secret per worker, so an agent pod never holds the cluster key and cannot mint tokens for other nodes. Proof: `examples/thin-agent/test.sh`.
- The node secret is sent with each request, so the transport must be protected (mTLS) until per-request signing exists.

## Signed software

A node applies a software update only if the artifact's SHA-256 matches, the Ed25519 signature verifies against the public key pinned with `run --software-key`, and the size is within 1 GiB. A node started without a key refuses every update. A release signed by another key is refused and the rollout halts. A new version must confirm itself within `healthDeadline` or the node reverts. Proof: `examples/software-update/test.sh`.

## Secrets handling rules

- Secrets come from the environment or files with mode 0600, never from config files. The node config carries no identity, keys or host paths.
- Prefer `TRIBUTARY_ADMIN_TOKEN` and `TRIBUTARY_ENROLL_TOKEN` over `--token` and `--enroll-token`: arguments show up in process listings.
- Secrets and tokens are never logged; a token is shown once, when it is created.
- Object-store credentials for the control store and software downloads come from the environment of the process.
- Kubernetes pods run non-root with a read-only root filesystem and no capabilities; a NetworkPolicy restricts traffic.

## Tenant isolation

Every operation carries a tenant. Control-plane resources are named `tenants/{tenant}/...`; a store serves one tenant, so a request naming another tenant is "not found" and never reads the store. Data-path actors run with an explicit tenant and namespace context, never an internal bypass.

## Not built yet

- OIDC login for the Admin API (tokens are signed with the node key or are API tokens; creating the first PlexSpaces user without an identity provider is not yet possible).
- Per-request signing of the node secret.
- Re-enrolling a node under an existing id (use a new id).
