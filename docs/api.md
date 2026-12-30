# Admin API

The control plane's API for operators, CI and generic clients. A control node serves gRPC and REST on its one node port (the `listen_addr` of its release file), behind the node's authentication. Fleet concepts are in [fleet](fleet.md); trust model in [security](security.md).

## Shape

- **gRPC services** in `proto/tributary/v1/fleet/{admin,group,config_fragment,job}.proto`, plus the standard `google.longrunning.Operations` service.
- **REST** is derived at start from the `google.api.http` annotations in those protos (AIP style: resource names, `/verb` custom methods such as `.../nodes/{n}/revoke`, `pageSize` and `pageToken`, `requestId`). There is no hand-written route list. Bodies are proto3 JSON. Errors are `{"code": <grpc code>, "message": "..."}` with the HTTP status of the code.
- Both transports call the same service code; the `tributary fleet` commands are clients of this API.
- Resource names: `tenants/{tenant}/nodes/{node}`, `.../groups/{group}`, `.../groups/{group}/releases/{ULID}`, `.../configFragments/{id}/versions/{ULID}`, `.../jobs/{ULID}`, `.../softwareReleases/{version}`. A store serves one tenant (`tenants/tributary` for the CLI); a request for another tenant is "not found".
- Client-chosen ids match `^[a-z][a-z0-9-]{0,62}$`; server-chosen ids are ULIDs.

## Authentication, roles, audit

Every call carries `Authorization: Bearer <token>` (gRPC metadata or HTTP header). The node verifies the token, takes the roles from its `roles` claim, and applies the access each method declares in the proto (`plexspaces.security.v1.access`) before the request reaches the API; a call without a token is refused (`UNAUTHENTICATED`, HTTP 401) and a role that is too low is refused (`PERMISSION_DENIED`, HTTP 403).

| Role | May |
|---|---|
| `viewer` | read (basic information): get and list, preview, results |
| `operator` | viewer, plus change fleet state (fragments, groups, releases, jobs, enrollment tokens, revoke nodes, software releases) |
| `admin` | operator, plus the audit trail (the tenant admin of the node) |

- Tokens: a user or API token of the PlexSpaces node (`POST /api/v1/auth/tokens`), or, to bootstrap the first administrator, set `runtime.security.bootstrap_admin` and mint an API token with `tributary fleet api-token-create`, or sign a short role token with the node's key file: `tributary fleet token-sign --key-file jwt.pem --role admin`. Whoever holds the key file can mint any token, so keep it as a root credential. See [security](security.md#admin-api).
- Every mutation writes an audit entry first; if the entry cannot be written the call is refused. The entry names the verified caller; a call the node refuses never reaches the API and so leaves no entry (the node counts it in `plexspaces_grpc_auth_*`). Read with `tributary fleet audit` (admin).
- Create and update calls accept `request_id` (a ULID): a retry with the same id returns the first response and does nothing twice; an id belongs to one method.
- TLS is the node's: set `runtime.security.mtls` in the release file; clients use `https://` and `--admin-ca FILE` (or `TRIBUTARY_ADMIN_CA`) for a private CA.

## RPCs

All paths are under the node's address; `{t}` is the tenant. "gRPC only" methods have no REST route today.

| Service.Method | REST | Role |
|---|---|---|
| NodeService.ListNodes | `GET /v1/tenants/{t}/nodes` | viewer |
| NodeService.RevokeNode | `POST /v1/tenants/{t}/nodes/{n}/revoke` | operator |
| EnrollmentTokenService.CreateEnrollmentToken | `POST /v1/tenants/{t}/enrollmentTokens` | operator |
| ConfigFragmentService.GetConfigFragment | `GET /v1/tenants/{t}/configFragments/{f}` | viewer |
| ConfigFragmentService.ListConfigFragments | `GET /v1/tenants/{t}/configFragments` | viewer |
| ConfigFragmentService.CreateConfigFragment | `POST /v1/tenants/{t}/configFragments` | operator |
| ConfigFragmentService.CreateConfigFragmentVersion | `POST /v1/tenants/{t}/configFragments/{f}/versions` | operator |
| ConfigFragmentService.GetConfigFragmentVersion | `GET /v1/tenants/{t}/configFragments/{f}/versions/{v}` | viewer |
| ConfigFragmentService.ListConfigFragmentVersions | `GET /v1/tenants/{t}/configFragments/{f}/versions` | viewer |
| GroupService.GetGroup | `GET /v1/tenants/{t}/groups/{g}` | viewer |
| GroupService.ListGroups | `GET /v1/tenants/{t}/groups` | viewer |
| GroupService.CreateGroup | `POST /v1/tenants/{t}/groups` | operator |
| GroupService.UpdateGroup | `PATCH /v1/tenants/{t}/groups/{g}` | operator |
| GroupService.PreviewNodeConfig | `POST /v1/tenants/{t}/previewNodeConfig` | viewer |
| GroupService.GetRelease | `GET /v1/tenants/{t}/groups/{g}/releases/{r}` | viewer |
| GroupService.ListReleases | `GET /v1/tenants/{t}/groups/{g}/releases` | viewer |
| GroupService.PauseRelease | `POST /v1/tenants/{t}/groups/{g}/releases/{r}/pause` | operator |
| GroupService.ResumeRelease | `POST /v1/tenants/{t}/groups/{g}/releases/{r}/resume` | operator |
| GroupService.RollbackRelease | `POST /v1/tenants/{t}/groups/{g}/releases/{r}/rollback` | operator |
| GroupService.GetResolvedConfig | `GET /v1/tenants/{t}/configVersions/{c}` | viewer |
| SoftwareReleaseService.CreateSoftwareRelease | `POST /v1/tenants/{t}/softwareReleases` | operator |
| SoftwareReleaseService.GetSoftwareRelease | `GET /v1/tenants/{t}/softwareReleases/{v}` | viewer |
| SoftwareReleaseService.ListSoftwareReleases | `GET /v1/tenants/{t}/softwareReleases` | viewer |
| JobService.CreateJob | `POST /v1/tenants/{t}/jobs` | operator |
| JobService.GetJob | `GET /v1/tenants/{t}/jobs/{j}` | viewer |
| JobService.ListJobs | `GET /v1/tenants/{t}/jobs` | viewer |
| JobService.CancelJob | `POST /v1/tenants/{t}/jobs/{j}/cancel` | operator |
| JobService.RetryJob | `POST /v1/tenants/{t}/jobs/{j}/retry` | operator |
| JobService.ListJobResults | `GET /v1/tenants/{t}/jobs/{j}/results` | viewer |
| AuditService.ListAuditEntries | `GET /v1/tenants/{t}/auditEntries` | admin |
| Operations.GetOperation | gRPC only | viewer |
| Operations.ListOperations | gRPC only | viewer |
| Operations.CancelOperation | gRPC only | operator |
| Operations.DeleteOperation, WaitOperation | gRPC only; return `UNIMPLEMENTED` | n/a |

## curl

```sh
CA=ca.pem; API=https://localhost:8000; T=tenants/tributary
H="Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN"

curl --cacert $CA -H "$H" "$API/v1/$T/nodes?pageSize=10"

# revoke a node by name
curl --cacert $CA -H "$H" -X POST -d '{}' "$API/v1/$T/nodes/<node>/revoke"

# a restart job for nodes labelled role=edge (spec is a oneof; see job.proto)
curl --cacert $CA -H "$H" -X POST \
  -d '{"restart":{},"selector":{"matchLabels":{"role":"edge"}}}' "$API/v1/$T/jobs"
curl --cacert $CA -H "$H" "$API/v1/$T/jobs/<ULID>"
curl --cacert $CA -H "$H" -X POST -d '{}' "$API/v1/$T/jobs/<ULID>/cancel"

# pause the current release of a group
curl --cacert $CA -H "$H" -X POST -d '{"reason":"maintenance"}' "$API/v1/$T/groups/edge/releases/<ULID>/pause"
```

`examples/admin-api/test.sh` runs these calls against a real node with authentication on.

## Long-running operations

Asynchronous work is a Job (`CreateJob` returns at once; poll it). The same jobs are served through the standard `google.longrunning.Operations` gRPC service so a generic client can poll any of them: the operation name is the job name, `done` means the job left `running`, `metadata` is the packed `Job`, `response` the packed `ListJobResultsResponse`, and a cancelled, expired or all-failed job has an `error` (`CANCELLED`, `DEADLINE_EXCEEDED`, `INTERNAL`). `tributary fleet job-wait JOB_ID` waits through this service. `ListOperations` accepts no filter and `page_size` 0 to 1000.

```sh
grpcurl -cacert ca.pem -H "authorization: Bearer $TRIBUTARY_ADMIN_TOKEN" \
  -d '{"name":"tenants/tributary/jobs/<ULID>"}' localhost:8000 google.longrunning.Operations/GetOperation
```

(`grpcurl` needs the server's descriptors or the proto files; the CLI is the tested client.) Proof: `examples/thin-agent/test.sh`.

## Contract files

- Swagger per proto file is generated into `docs/tributary/v1/fleet/*.swagger.json` (for example `admin.swagger.json`, `group.swagger.json`, `job.swagger.json`) by `make proto-openapi` (`buf generate --template buf.gen.docs.yaml`).
- The descriptor set that drives validation and the REST routes is `crates/proto/src/generated/descriptor.binpb` (`make proto-descriptor`).
- `crates/proto/tests/conventions.rs` enforces that every field has validation rules and every RPC an `http` annotation and swagger operation.
