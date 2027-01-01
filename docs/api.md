# Admin API

The control plane's API for operators, CI and generic clients. A control node serves gRPC and REST on its one node port (the `listen_addr` of its release file), behind the node's authentication. Fleet concepts are in [fleet](fleet.md); trust model in [security](security.md).

## Shape

- **gRPC services** in `proto/tributary/v1/fleet/{admin,group,config_fragment,job,usage}.proto`, plus the standard `google.longrunning.Operations` service.
- **REST** is derived at start from the `google.api.http` annotations in those protos (AIP style: resource names, `/verb` custom methods such as `.../nodes/{n}/revoke`, `pageSize` and `pageToken`, `requestId`). There is no hand-written route list. Bodies are proto3 JSON and strict: a field this version does not know is refused (HTTP 400), so a typo never silently does nothing. Errors are typed (see [Errors](#errors)).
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
- Every mutation accepts `request_id` (a ULID): a retry with the same id returns the first response and does nothing twice; an id belongs to one method. A call without one still gets an id (see [Errors](#errors)).
- TLS is the node's: set `runtime.security.mtls` in the release file; clients use `https://` and `--admin-ca FILE` (or `TRIBUTARY_ADMIN_CA`) for a private CA.

## Paging, filtering and ordering

Every `List*` method pages the same way, with one implementation (`crates/controlplane/src/listing.rs`):

- `pageSize` is 0 (default 100) to 1000. The reply has at most that many items and a `nextPageToken`; an empty token ends the list. A call examines at most 1001 names, so a selective `filter` can return a short or even empty page with a token: keep following tokens until one is empty.
- `pageToken` is opaque and bound to the request that made it (method, parent, filter, order): another filter or another method refuses it with `INVALID_ARGUMENT` naming `page_token`. A token is a position, so it does not expire; items created after it was issued appear if they sort after it.
- A page costs the page, not the collection on an object store (S3, GCS, Azure, or the in-memory store the tests use): they list keys in ascending order, so a listing is read from the cursor and stops after the page, and the cost is the same at the first page and the thousandth (proved at 100,000 nodes and 100,000 jobs by counting store reads, `crates/controlplane/tests/scale.rs`). The exception is a store on the local file system, which lists in directory order: it reads and sorts the whole prefix on every call (`crates/controlplane/src/sorted.rs`), so a page costs the collection there. That store is for one machine and small fleets.
- `orderBy` is empty or `name`: ascending by resource name, byte order of the stored key (so ids that differ by `-` or `.` sort as the store does; ULIDs and zero-padded ids sort naturally). Descending is not offered because it would read the whole collection. `ListUsage` keeps `asc` / `desc` because it sorts rows it has already summed.
- `filter` is the same small subset of [AIP-160](https://google.aip.dev/160) everywhere: terms `field = "value"` joined by `AND`, at most 512 bytes, each field at most once. An unknown field or any other syntax is `INVALID_ARGUMENT` naming `filter` (the text is never echoed).

| List | Filter fields |
|---|---|
| ListNodes | `revoked` (`true`/`false`), `labels.<key>` |
| ListSoftwareReleases | `sha256` |
| ListAuditEntries | `caller`, `method` |
| ListJobs | `state` (`RUNNING`, `COMPLETED`, `EXPIRED`, `CANCELLED`), `kind` (`restart`, `drain`, ...) |
| ListJobResults | `succeeded` |
| ListGroups | `software_version` |
| ListReleases | `state` |
| ListConfigFragments | `display_name` |
| ListConfigFragmentVersions | `sha256` |
| ListUsage | `group`, `node`, `stage`, `kind`, `reason` (see [Usage](#usage)) |

```sh
H="Authorization: Bearer $TRIBUTARY_ADMIN_TOKEN"; T=$ADMIN/v1/tenants/tributary
# first page, then follow nextPageToken until it is empty
curl -H "$H" "$T/nodes?pageSize=100"
curl -H "$H" "$T/nodes?pageSize=100&pageToken=$NEXT"
# revoked nodes labelled role=edge (the filter is URL-encoded: revoked = "true" AND labels.role = "edge")
curl -H "$H" -G "$T/nodes" --data-urlencode 'filter=revoked = "true" AND labels.role = "edge"'
# a single node
curl -H "$H" "$T/nodes/<node>"
```

`GetJob` counts `unreached` (selected nodes the job has not reached) over the first 1000 nodes only, so its cost does not grow with the fleet; lists leave it 0.

## Errors

Every error is one typed shape. gRPC: the status code, a fixed message, and a `google.rpc.Status` detail holding `tributary.common.v1.ApiError` (`reason`, `resource`, `field`, `request_id`, `retry_after`). REST: the same as JSON plus the HTTP status.

```json
{"code": 8, "message": "the request quota is used up; retry later",
 "requestId": "01MB4ANFENSEW08D6KXTS55Z14",
 "details": [{"reason": "ERROR_REASON_THROTTLED", "retryAfter": "0.152s"}]}
```

In JSON the reason is spelled `ERROR_REASON_<REASON>`.

| Reason | gRPC | HTTP | Meaning |
|---|---|---|---|
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | 400 | `field` names the field that broke a rule; the value is never echoed |
| `NOT_FOUND` | `NOT_FOUND` | 404 | `resource` names it (another tenant's name is also not found) |
| `ALREADY_EXISTS` | `ALREADY_EXISTS` | 409 | the resource exists |
| `ABORTED` | `ABORTED` | 409 | a concurrent change won (etag mismatch); read again and retry |
| `FAILED_PRECONDITION` | `FAILED_PRECONDITION` | 400 | the state forbids it (for example resuming a release that is not paused) |
| `THROTTLED` | `RESOURCE_EXHAUSTED` | 429 | over the quota; `retry_after` (and `Retry-After`, whole seconds) says when |
| `TOO_LARGE` | `RESOURCE_EXHAUSTED` | 413 | a message over 4 MiB |
| `INTERNAL` | `INTERNAL` | 500 | the store failed; the cause is in the log under the same request id, never in the reply |

An error never carries a request payload, a secret, file content or a store path. Only a well-formed resource name of the tenant is repeated back; text that is not a well-formed name is not (proved by `crates/controlplane/tests/secrets.rs`).

Every call has a request id, ULID: the caller's `x-request-id` header if it is a valid ULID, else generated. It is returned in the `x-request-id` response header and in the error detail, written to the audit entry (`requestId`) and to the log line of the mutation, so one id finds the call in all three (`api_contract.rs`).

## Quotas and limits

- **Request quota.** One token bucket per tenant on the Admin API, gRPC and REST together: `control.admin_requests_per_second` (default 50) refill and `control.admin_burst` (default 100). Past it the call is refused `THROTTLED` with a retry hint and counted in `tributary_admin_throttled_total{method}` (zero from the start, so a rate query works before the first throttle). Node-to-leader fleet traffic is paced separately ([fleet](fleet.md)).
- **Message size.** 4 MiB per message on every gRPC service and per REST body; larger is `TOO_LARGE` before it is decoded. Agent messages to the leader are capped at 1 MiB and refused with `FLEET_ERROR_CODE_TOO_LARGE`.
- **Timeouts.** The CLI sets 10 s to connect and 30 s per call; OTLP gRPC sinks set 10 s and 30 s.
- **Counts.** Lists carry at most 1000 items; every repeated field of a response has a declared maximum (enforced by `crates/proto/tests/conventions.rs`).

## Audit of every RPC against the scale and safety checklist

Applies to every RPC below: typed errors, the per-tenant quota, the 4 MiB cap, role declared in the proto. The columns are what differs by kind of method.

| RPC | Paged | Filter + order | Stable order | `request_id` | Notes |
|---|---|---|---|---|---|
| NodeService.GetNode | n/a | n/a | n/a | n/a | one object read |
| NodeService.ListNodes | cursor | yes | name | n/a | |
| NodeService.RevokeNode | n/a | n/a | n/a | yes | |
| EnrollmentTokenService.CreateEnrollmentToken | n/a | n/a | n/a | yes | the id is the `request_id`; a retry is `ALREADY_EXISTS`, the secret is never stored so it is never replayed |
| SoftwareReleaseService.CreateSoftwareRelease | n/a | n/a | n/a | yes | |
| SoftwareReleaseService.GetSoftwareRelease | n/a | n/a | n/a | n/a | |
| SoftwareReleaseService.ListSoftwareReleases | cursor | yes | name | n/a | |
| AuditService.ListAuditEntries | cursor | yes | call time (entry ids are ULIDs made from the call time) | n/a | |
| ConfigFragmentService.GetConfigFragment, GetConfigFragmentVersion | n/a | n/a | n/a | n/a | |
| ConfigFragmentService.ListConfigFragments | cursor | yes | name | n/a | |
| ConfigFragmentService.ListConfigFragmentVersions | cursor | yes | version id (ULID) | n/a | versions are keyed per fragment, so a page reads one fragment |
| ConfigFragmentService.CreateConfigFragment, CreateConfigFragmentVersion | n/a | n/a | n/a | yes | |
| GroupService.GetGroup, GetRelease, GetResolvedConfig | n/a | n/a | n/a | n/a | |
| GroupService.ListGroups, ListReleases | cursor | yes | name | n/a | |
| GroupService.CreateGroup | n/a | n/a | n/a | yes | |
| GroupService.UpdateGroup | n/a | n/a | n/a | yes | `update_mask`; `etag` is checked when sent, and an empty etag skips the check (last writer wins), so send it |
| GroupService.PreviewNodeConfig | n/a | n/a | n/a | n/a | dry run: composes, stores nothing |
| GroupService.PauseRelease, ResumeRelease, RollbackRelease | n/a | n/a | n/a | yes | |
| JobService.GetJob | n/a | n/a | n/a | n/a | `unreached` capped at 1000 nodes |
| JobService.ListJobs, ListJobResults | cursor | yes | job id (ULID) / node | n/a | |
| JobService.CreateJob | n/a | n/a | n/a | yes | the id is the `request_id` |
| JobService.CancelJob, RetryJob | n/a | n/a | n/a | yes | |
| UsageService.ListUsage | cursor | yes (`asc`/`desc`) | group-by columns | n/a | |
| UsageService.GetUsageSummary | n/a | n/a | n/a | n/a | one range, bounded to 32 days |

Known limits, stated plainly: idempotency records (`requests/`) are not pruned yet; the leader's own background loops (`leader_jobs`, the snapshot, the fleet preview) still read whole collections, which is fine for a leader but is the first thing to change at millions of nodes; page tokens never expire; `orderBy` is ascending only.

## RPCs

All paths are under the node's address; `{t}` is the tenant. "gRPC only" methods have no REST route today.

| Service.Method | REST | Role |
|---|---|---|
| NodeService.GetNode | `GET /v1/tenants/{t}/nodes/{n}` | viewer |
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
| UsageService.ListUsage | `GET /v1/tenants/{t}/usage` | viewer |
| UsageService.GetUsageSummary | `GET /v1/tenants/{t}/usageSummary` | viewer |
| AuditService.ListAuditEntries | `GET /v1/tenants/{t}/auditEntries` | admin |
| Operations.GetOperation | gRPC only | viewer |
| Operations.ListOperations | gRPC only | viewer |
| Operations.CancelOperation | gRPC only | operator |
| Operations.DeleteOperation, WaitOperation | gRPC only; return `UNIMPLEMENTED` | n/a |

## Usage

`ListUsage` sums the usage windows nodes reported in `[startTime, endTime)` (at most 32 days, by the time the node measured them). `groupBy` (repeat the parameter) is any of `GROUP, NODE, STAGE, KIND, REASON, WINDOW, HOUR, DAY`; `filter` is terms `field = "value"` joined by `AND` over `group, node, stage, kind, reason`; `orderBy` is `asc` or `desc`. Rows come in a fixed order (the group-by columns in enum order), pages are cursors (`pageSize` up to 1000, default 100; `pageToken` is only valid for the request that made it), and each row has `events`, `bytes`, `windows` and `lateWindows`. `GetUsageSummary` returns the totals of a range. Enums in a query string are the name with or without the prefix (`STAGE` or `USAGE_GROUP_BY_STAGE`), times are RFC 3339.

```sh
curl -H "Authorization: Bearer $TOKEN" \
  "$ADMIN/v1/tenants/tributary/usage?startTime=2024-02-29T12:00:00Z&endTime=2024-02-29T14:00:00Z&groupBy=STAGE&groupBy=HOUR&filter=kind%3DSOURCE_RECEIVED"
```

How usage is counted, stored and corrected is in [operations](operations.md#usage-accounting).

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
