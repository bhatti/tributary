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
