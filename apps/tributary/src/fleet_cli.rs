// SPDX-License-Identifier: AGPL-3.0-or-later

//! The commands that talk to a control node's Admin API: `fleet ...` and `usage report`. Each
//! returns an exit code like the commands in `commands`.

use crate::commands::{now_ms, pairs, parse_ttl, Api, FAILED, INVALID, TENANT_ID, TENANT_ROOT};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

/// How long the CLI waits to connect to the admin API.
const API_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one admin API call may take before the CLI gives up.
const API_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// A connection to the admin API (TLS when the URL is https).
async fn api_channel(api: &Api) -> Result<tonic::transport::Channel, ExitCode> {
    let invalid = |e: String| {
        eprintln!("--admin '{}': {e}", api.admin);
        ExitCode::from(INVALID)
    };
    let mut endpoint = tonic::transport::Endpoint::from_shared(api.admin.clone())
        .map_err(|e| invalid(e.to_string()))?
        .connect_timeout(API_CONNECT_TIMEOUT)
        .timeout(API_CALL_TIMEOUT);
    if api.admin.starts_with("https://") {
        let mut tls = tonic::transport::ClientTlsConfig::new().with_enabled_roots();
        if let Some(ca) = &api.admin_ca {
            let pem = std::fs::read(ca).map_err(|e| invalid(format!("{}: {e}", ca.display())))?;
            tls = tls.ca_certificate(tonic::transport::Certificate::from_pem(pem));
        }
        endpoint = endpoint
            .tls_config(tls)
            .map_err(|e| invalid(e.to_string()))?;
    }
    endpoint.connect().await.map_err(|e| {
        eprintln!("cannot reach the admin API at {}: {e}", api.admin);
        ExitCode::from(FAILED)
    })
}

fn with_token<T>(token: &str, message: T) -> Result<tonic::Request<T>, ExitCode> {
    let mut request = tonic::Request::new(message);
    let value = format!("Bearer {token}").parse().map_err(|_| {
        eprintln!("the token contains characters that cannot be sent");
        ExitCode::from(INVALID)
    })?;
    request.metadata_mut().insert("authorization", value);
    Ok(request)
}

/// Prints an API failure the way an operator needs it and picks the exit code.
fn api_failure(what: &str, status: &tonic::Status) -> ExitCode {
    eprintln!("{what}: {}: {}", status.code(), status.message());
    match status.code() {
        tonic::Code::InvalidArgument | tonic::Code::NotFound | tonic::Code::AlreadyExists => {
            ExitCode::from(INVALID)
        }
        tonic::Code::Ok
        | tonic::Code::Cancelled
        | tonic::Code::Unknown
        | tonic::Code::DeadlineExceeded
        | tonic::Code::PermissionDenied
        | tonic::Code::ResourceExhausted
        | tonic::Code::FailedPrecondition
        | tonic::Code::Aborted
        | tonic::Code::OutOfRange
        | tonic::Code::Unimplemented
        | tonic::Code::Internal
        | tonic::Code::Unavailable
        | tonic::Code::DataLoss
        | tonic::Code::Unauthenticated => ExitCode::from(FAILED),
    }
}

/// `tributary fleet token-create`: prints the token once.
pub async fn fleet_token_create(
    api: Api,
    labels: Vec<String>,
    ttl: String,
    max_uses: u32,
) -> ExitCode {
    let labels = match pairs(&labels, "label") {
        Ok(l) => l,
        Err(c) => return c,
    };
    let Some(ttl_ms) = parse_ttl(&ttl) else {
        eprintln!("--ttl '{ttl}' must look like 30m, 24h or 7d");
        return ExitCode::from(INVALID);
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::enrollment_token_service_client::EnrollmentTokenServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CreateEnrollmentTokenRequest {
            parent: TENANT_ROOT.to_owned(),
            labels: labels.into_iter().collect(),
            ttl: Some(prost_types::Duration {
                seconds: (ttl_ms / 1000) as i64,
                nanos: 0,
            }),
            max_uses,
            request_id: ulid::Ulid::new().to_string(),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.create_enrollment_token(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().token);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot create the token", &s),
    }
}

/// `tributary usage report`: pages through `ListUsage` and prints the table.
pub async fn usage_report(
    api: Api,
    tenant: String,
    from: String,
    to: String,
    group_by: Vec<String>,
    filter: String,
    desc: bool,
) -> ExitCode {
    use crate::usage::{parse_column, parse_time, render};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let args = (|| {
        let by = group_by
            .iter()
            .map(|c| parse_column(c))
            .collect::<Result<Vec<_>, _>>()?;
        Ok::<_, crate::usage::UsageArgError>((parse_time(&from, now)?, parse_time(&to, now)?, by))
    })();
    let (start, end, by) = match args {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(INVALID);
        }
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::usage_service_client::UsageServiceClient::new(channel);
    let mut rows = Vec::new();
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListUsageRequest {
                parent: format!("tenants/{tenant}"),
                start_time: Some(start),
                end_time: Some(end),
                filter: filter.clone(),
                group_by: by.iter().map(|c| *c as i32).collect(),
                order_by: if desc { "desc" } else { "asc" }.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_usage(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list usage", &s),
        };
        rows.extend(page.rows);
        if page.next_page_token.is_empty() {
            break;
        }
        page_token = page.next_page_token;
    }
    println!("usage of tenant {tenant} from {start} to {end}");
    print!("{}", render(&rows, &by));
    ExitCode::SUCCESS
}

/// `tributary fleet nodes`.
pub async fn fleet_nodes(api: Api) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::node_service_client::NodeServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListNodesRequest {
                parent: TENANT_ROOT.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
                ..Default::default()
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_nodes(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list nodes", &s),
        };
        for n in page.nodes {
            let labels: Vec<String> = n.labels.iter().map(|(k, v)| format!("{k}={v}")).collect();
            let id = n.name.rsplit('/').next().unwrap_or_default();
            println!(
                "node={id} revoked={} labels={}",
                n.revoked,
                labels.join(",")
            );
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet operate restart|drain|diagnostics`.
/// Retry and idempotency options of `fleet operate`.
pub struct Tries {
    /// Tries per node (0 = the server default).
    pub max_attempts: u32,
    /// Idempotency key (a ULID).
    pub request_id: Option<String>,
}

pub async fn fleet_operate(
    api: Api,
    action: String,
    labels: Vec<String>,
    max_concurrent: u32,
    drain_timeout: String,
    retention: String,
    tries: Tries,
) -> ExitCode {
    use tributary_proto::fleet::v1::job::Spec;
    use tributary_proto::fleet::v1::{
        CollectDiagnosticsSpec, DrainSpec, Job, NodeSelector, RestartSpec,
    };
    let labels = match pairs(&labels, "label") {
        Ok(l) => l,
        Err(c) => return c,
    };
    let Some(drain_ms) = parse_ttl(&drain_timeout) else {
        eprintln!("--drain-timeout must look like 30s or 5m");
        return ExitCode::from(INVALID);
    };
    let spec = match action.as_str() {
        "restart" => Spec::Restart(RestartSpec {}),
        "drain" => Spec::Drain(DrainSpec {
            timeout: Some(prost_types::Duration {
                seconds: (drain_ms / 1000) as i64,
                nanos: 0,
            }),
        }),
        "diagnostics" => Spec::CollectDiagnostics(CollectDiagnosticsSpec {}),
        "preview" => Spec::PreviewFleet(tributary_proto::fleet::v1::PreviewFleetSpec {}),
        "prune" => {
            let Some(keep_ms) = parse_ttl(&retention) else {
                eprintln!("--retention must look like 7d or 36h");
                return ExitCode::from(INVALID);
            };
            Spec::PruneJobs(tributary_proto::fleet::v1::PruneJobsSpec {
                retention: Some(prost_types::Duration {
                    seconds: (keep_ms / 1000) as i64,
                    nanos: 0,
                }),
            })
        }
        _ => {
            eprintln!("the action must be restart, drain, diagnostics, preview or prune");
            return ExitCode::from(INVALID);
        }
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CreateJobRequest {
            parent: TENANT_ROOT.to_owned(),
            request_id: tries.request_id.unwrap_or_default(),
            job: Some(Job {
                max_attempts: tries.max_attempts,
                spec: Some(spec),
                selector: Some(NodeSelector {
                    match_labels: labels.into_iter().collect(),
                    requirements: vec![],
                }),
                max_concurrent,
                ..Default::default()
            }),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.create_job(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().name);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot create the job", &s),
    }
}

/// `tributary fleet job-cancel ID`.
pub async fn fleet_job_cancel(api: Api, id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CancelJobRequest {
            name: format!("{TENANT_ROOT}/jobs/{id}"),
            request_id: ulid::Ulid::new().to_string(),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.cancel_job(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().name);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot cancel the job", &s),
    }
}

/// `tributary fleet job-retry ID`.
pub async fn fleet_job_retry(api: Api, id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::RetryJobRequest {
            name: format!("{TENANT_ROOT}/jobs/{id}"),
            request_id: ulid::Ulid::new().to_string(),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.retry_job(request).await {
        Ok(r) => {
            println!("{}", r.into_inner().name);
            ExitCode::SUCCESS
        }
        Err(s) => api_failure("cannot retry the job", &s),
    }
}

/// `tributary fleet job-results ID`: what each node reported, with the output text.
pub async fn fleet_job_results(api: Api, id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListJobResultsRequest {
                parent: format!("{TENANT_ROOT}/jobs/{id}"),
                page_size: 1000,
                page_token: page_token.clone(),
                ..Default::default()
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_job_results(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list the job results", &s),
        };
        for r in page.results {
            println!(
                "node={} succeeded={} detail={:?} output_bytes={}",
                r.node_id,
                r.succeeded,
                r.detail,
                r.output.len()
            );
            if !r.output.is_empty() {
                println!("{}", String::from_utf8_lossy(&r.output));
            }
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet job-wait`: polls `google.longrunning.Operations/GetOperation` until the job is
/// done or `timeout` passes.
pub async fn fleet_job_wait(api: Api, id: String, timeout: String) -> ExitCode {
    use tributary_proto::google::longrunning::{
        operation::Result as Outcome, operations_client::OperationsClient, GetOperationRequest,
    };
    let Some(timeout_ms) = parse_ttl(&timeout) else {
        eprintln!("--timeout must look like 30s or 5m");
        return ExitCode::from(INVALID);
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = OperationsClient::new(channel);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let request = match with_token(
            &api.token,
            GetOperationRequest {
                name: format!("{TENANT_ROOT}/jobs/{id}"),
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let op = match client.get_operation(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot read the operation", &s),
        };
        match op.result {
            Some(Outcome::Response(_)) => {
                println!("done {}", op.name);
                return ExitCode::SUCCESS;
            }
            Some(Outcome::Error(e)) => {
                eprintln!("failed {}: {} (code {})", op.name, e.message, e.code);
                return ExitCode::from(FAILED);
            }
            None => {}
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!("timed out waiting for {}", op.name);
            return ExitCode::from(FAILED);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// `tributary fleet jobs`.
pub async fn fleet_jobs(api: Api) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client = tributary_proto::fleet::v1::job_service_client::JobServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListJobsRequest {
                parent: TENANT_ROOT.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
                ..Default::default()
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_jobs(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list jobs", &s),
        };
        for o in page.jobs {
            let kind = o
                .spec
                .as_ref()
                .map_or("unknown", tributary_controlplane::jobs::kind_label);
            let state = tributary_proto::fleet::v1::JobState::try_from(o.state)
                .map_or("unknown".to_owned(), |k| format!("{k:?}"));
            println!(
                "job={} kind={kind} state={state} pending={} granted={} completed={} failed={}",
                o.name.rsplit('/').next().unwrap_or_default(),
                o.pending,
                o.granted,
                o.completed,
                o.failed
            );
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet audit`.
pub async fn fleet_audit(api: Api) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::audit_service_client::AuditServiceClient::new(channel);
    let mut page_token = String::new();
    loop {
        let request = match with_token(
            &api.token,
            tributary_proto::fleet::v1::ListAuditEntriesRequest {
                parent: TENANT_ROOT.to_owned(),
                page_size: 1000,
                page_token: page_token.clone(),
                ..Default::default()
            },
        ) {
            Ok(r) => r,
            Err(c) => return c,
        };
        let page = match client.list_audit_entries(request).await {
            Ok(r) => r.into_inner(),
            Err(s) => return api_failure("cannot list the audit trail", &s),
        };
        for e in page.entries {
            let at = e.time.map_or(0, |t| t.seconds);
            println!(
                "time={at} caller={} method={} resource={}",
                e.caller, e.method, e.resource
            );
        }
        if page.next_page_token.is_empty() {
            return ExitCode::SUCCESS;
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet revoke NODE`.
pub async fn fleet_revoke(api: Api, node_id: String) -> ExitCode {
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::node_service_client::NodeServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::RevokeNodeRequest {
            name: format!("{TENANT_ROOT}/nodes/{node_id}"),
            request_id: ulid::Ulid::new().to_string(),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.revoke_node(request).await {
        Ok(_) => {
            println!("revoked {node_id}");
            ExitCode::SUCCESS
        }
        Err(s) => api_failure(&format!("cannot revoke '{node_id}'"), &s),
    }
}

/// `tributary fleet token-sign`: signs a role token with the node's JWT key file (bootstrap: it
/// proves the caller holds the node's key, so it needs no identity provider).
pub fn fleet_token_sign(key_file: PathBuf, role: String, subject: String, ttl: String) -> ExitCode {
    use plexspaces_grpc_middleware::jwt::{sign_jwt_with_keypair, JwtClaims};
    if !["viewer", "operator", "admin"].contains(&role.as_str()) {
        eprintln!("--role must be viewer, operator or admin");
        return ExitCode::from(INVALID);
    }
    let Some(ttl_secs) = parse_ttl(&ttl) else {
        eprintln!("--ttl '{ttl}' must look like 24h or 30d");
        return ExitCode::from(INVALID);
    };
    let key = match plexspaces_grpc_middleware::JwtKeyPair::load_or_generate(&key_file) {
        Ok(k) => k,
        Err(e) => {
            eprintln!("cannot read {}: {e}", key_file.display());
            return ExitCode::from(FAILED);
        }
    };
    let now = (now_ms() / 1000) as i64;
    let claims = JwtClaims {
        sub: subject,
        iat: now,
        exp: now + ttl_secs as i64,
        iss: "plexspaces".into(),
        tenant_id: TENANT_ID.into(),
        is_admin: role == "admin",
        roles: vec![role],
        namespaces: vec!["*".into()],
        ..Default::default()
    };
    match sign_jwt_with_keypair(&key, &claims) {
        Ok(token) => {
            println!("{token}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("cannot sign the token: {e}");
            ExitCode::from(FAILED)
        }
    }
}

/// `tributary fleet software-keygen`: writes the private key (0600) and prints the public key.
pub fn fleet_software_keygen(out: PathBuf) -> ExitCode {
    let (private, public) = match tributary_runtime::generate_signing_key() {
        Ok(k) => k,
        Err(e) => {
            eprintln!("cannot create a key: {e}");
            return ExitCode::from(FAILED);
        }
    };
    if let Err(e) = write_private(&out, &private) {
        eprintln!("cannot write {}: {e}", out.display());
        return ExitCode::from(FAILED);
    }
    println!("{}", tributary_runtime::to_hex(&public));
    ExitCode::SUCCESS
}

/// Creates the file with mode 0600 and refuses to overwrite an existing key.
fn write_private(path: &PathBuf, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(bytes)
}

/// `tributary fleet software-register`.
pub async fn fleet_software_register(
    api: Api,
    version: String,
    artifact: PathBuf,
    uri: String,
    key: PathBuf,
    health_deadline: String,
) -> ExitCode {
    let Some(deadline_ms) = parse_ttl(&health_deadline) else {
        eprintln!("--health-deadline must look like 90s, 5m or 1h");
        return ExitCode::from(INVALID);
    };
    let signed = std::fs::read(&key)
        .map_err(|e| format!("cannot read {}: {e}", key.display()))
        .and_then(|pkcs8| {
            let sha = tributary_runtime::digest_file(&artifact)
                .map_err(|e| format!("cannot read {}: {e}", artifact.display()))?;
            let signature =
                tributary_runtime::sign_digest(&pkcs8, &sha).map_err(|e| e.to_string())?;
            Ok((sha, signature))
        });
    let (sha256, signature) = match signed {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::from(INVALID);
        }
    };
    // The signature is made here, with the private key, so the control plane never holds it.
    let release = tributary_proto::fleet::v1::SoftwareRelease {
        artifact_uri: uri,
        sha256: sha256.clone(),
        signature: signature.into(),
        health_deadline: Some(prost_types::Duration {
            seconds: (deadline_ms / 1000) as i64,
            nanos: 0,
        }),
        ..Default::default()
    };
    let channel = match api_channel(&api).await {
        Ok(c) => c,
        Err(c) => return c,
    };
    let mut client =
        tributary_proto::fleet::v1::software_release_service_client::SoftwareReleaseServiceClient::new(channel);
    let request = match with_token(
        &api.token,
        tributary_proto::fleet::v1::CreateSoftwareReleaseRequest {
            parent: TENANT_ROOT.to_owned(),
            software_release_id: version.clone(),
            software_release: Some(release),
            request_id: ulid::Ulid::new().to_string(),
        },
    ) {
        Ok(r) => r,
        Err(c) => return c,
    };
    match client.create_software_release(request).await {
        Ok(_) => {
            println!("software {version} sha256={sha256}");
            ExitCode::SUCCESS
        }
        Err(s) => api_failure(&format!("cannot register '{version}'"), &s),
    }
}

/// `tributary fleet apply`: creates or updates fragments and groups through the admin API. A
/// fragment file is a new immutable version; a group file is the new content of that group.
pub async fn fleet_apply(api: Api, groups: Vec<PathBuf>, fragments: Vec<PathBuf>) -> ExitCode {
    match apply(&api, &groups, &fragments).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn apply(api: &Api, groups: &[PathBuf], fragments: &[PathBuf]) -> Result<(), ExitCode> {
    use tributary_proto::fleet::v1::config_fragment_service_client::ConfigFragmentServiceClient;
    use tributary_proto::fleet::v1::group_service_client::GroupServiceClient;
    use tributary_proto::fleet::v1::{
        CreateConfigFragmentRequest, CreateConfigFragmentVersionRequest, CreateGroupRequest,
        GetGroupRequest, UpdateGroupRequest,
    };
    let channel = api_channel(api).await?;
    let mut fragment_client = ConfigFragmentServiceClient::new(channel.clone());
    let mut group_client = GroupServiceClient::new(channel);
    let read = |f: &PathBuf| {
        std::fs::read_to_string(f).map_err(|e| {
            eprintln!("{}: {e}", f.display());
            ExitCode::from(INVALID)
        })
    };
    for f in fragments {
        let version = tributary_config::load_fragment_version(&read(f)?).map_err(|e| {
            eprintln!("{}: {e}", f.display());
            ExitCode::from(INVALID)
        })?;
        let Some((parent, _)) = version.name.split_once("/versions/") else {
            eprintln!(
                "{}: the version name must be <fragment>/versions/<ULID>",
                f.display()
            );
            return Err(ExitCode::from(INVALID));
        };
        let parent = parent.to_owned();
        let created = fragment_client
            .create_config_fragment(with_token(
                &api.token,
                CreateConfigFragmentRequest {
                    parent: TENANT_ROOT.to_owned(),
                    config_fragment_id: parent.rsplit('/').next().unwrap_or_default().to_owned(),
                    config_fragment: Some(Default::default()),
                    request_id: String::new(),
                },
            )?)
            .await;
        // The container exists after the first version; only a real failure stops the apply.
        if let Err(s) = created {
            if s.code() != tonic::Code::AlreadyExists {
                return Err(api_failure(&format!("{}", f.display()), &s));
            }
        }
        fragment_client
            .create_config_fragment_version(with_token(
                &api.token,
                CreateConfigFragmentVersionRequest {
                    parent,
                    fragment_version: Some(version.clone()),
                    request_id: String::new(),
                },
            )?)
            .await
            .map_err(|s| api_failure(&format!("{}", f.display()), &s))?;
        println!("fragment version {}", version.name);
    }
    for f in groups {
        let mut group = tributary_config::load_group(&read(f)?).map_err(|e| {
            eprintln!("{}: {e}", f.display());
            ExitCode::from(INVALID)
        })?;
        if group.name.is_empty() {
            eprintln!("{}: a group file needs a name", f.display());
            return Err(ExitCode::from(INVALID));
        }
        let id = group.name.rsplit('/').next().unwrap_or_default().to_owned();
        group.name = format!("{TENANT_ROOT}/groups/{id}");
        let exists = group_client
            .get_group(with_token(
                &api.token,
                GetGroupRequest {
                    name: group.name.clone(),
                },
            )?)
            .await;
        let result = match exists {
            Ok(_) => {
                group_client
                    .update_group(with_token(
                        &api.token,
                        UpdateGroupRequest {
                            group: Some(group.clone()),
                            update_mask: None,
                            request_id: String::new(),
                        },
                    )?)
                    .await
            }
            Err(s) if s.code() == tonic::Code::NotFound => {
                group_client
                    .create_group(with_token(
                        &api.token,
                        CreateGroupRequest {
                            parent: TENANT_ROOT.to_owned(),
                            group_id: id,
                            group: Some(group.clone()),
                            request_id: String::new(),
                        },
                    )?)
                    .await
            }
            Err(s) => return Err(api_failure(&format!("{}", f.display()), &s)),
        };
        result.map_err(|s| api_failure(&format!("{}", f.display()), &s))?;
        println!("group {}", group.name);
    }
    Ok(())
}

fn state_name(state: i32) -> String {
    tributary_proto::fleet::v1::ReleaseState::try_from(state)
        .map(|s| {
            s.as_str_name()
                .trim_start_matches("RELEASE_STATE_")
                .to_lowercase()
        })
        .unwrap_or_else(|_| "unknown".to_owned())
}

/// `tributary fleet status`: each group's current release, its state and node counts.
pub async fn fleet_status(api: Api) -> ExitCode {
    match status(&api).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn status(api: &Api) -> Result<(), ExitCode> {
    use tributary_proto::fleet::v1::group_service_client::GroupServiceClient;
    use tributary_proto::fleet::v1::{GetReleaseRequest, ListGroupsRequest};
    let mut client = GroupServiceClient::new(api_channel(api).await?);
    let mut page_token = String::new();
    loop {
        let page = client
            .list_groups(with_token(
                &api.token,
                ListGroupsRequest {
                    parent: TENANT_ROOT.to_owned(),
                    page_size: 1000,
                    page_token: page_token.clone(),
                    ..Default::default()
                },
            )?)
            .await
            .map_err(|s| api_failure("cannot list groups", &s))?
            .into_inner();
        for g in page.groups {
            let id = g.name.rsplit('/').next().unwrap_or_default();
            let release = if g.current_release.is_empty() {
                None
            } else {
                Some(
                    client
                        .get_release(with_token(
                            &api.token,
                            GetReleaseRequest {
                                name: g.current_release.clone(),
                            },
                        )?)
                        .await
                        .map_err(|s| api_failure("cannot read the release", &s))?
                        .into_inner(),
                )
            };
            let c = g.convergence.unwrap_or_default();
            println!(
                "group={id} release={} state={} members={} on_desired={} failed={} pending={}",
                g.current_release.rsplit('/').next().unwrap_or("none"),
                release.map_or_else(|| "none".to_owned(), |r| state_name(r.state)),
                c.members,
                c.on_desired,
                c.failed,
                c.pending,
            );
        }
        if page.next_page_token.is_empty() {
            return Ok(());
        }
        page_token = page.next_page_token;
    }
}

/// `tributary fleet release pause|resume|rollback`: acts on the group's current release.
pub async fn fleet_release(api: Api, action: String, group: String, reason: String) -> ExitCode {
    match release_action(&api, &action, &group, reason).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn release_action(
    api: &Api,
    action: &str,
    group: &str,
    reason: String,
) -> Result<(), ExitCode> {
    use tributary_proto::fleet::v1::group_service_client::GroupServiceClient;
    use tributary_proto::fleet::v1::{GetGroupRequest, ReleaseActionRequest};
    if !["pause", "resume", "rollback"].contains(&action) {
        eprintln!("the action must be pause, resume or rollback");
        return Err(ExitCode::from(INVALID));
    }
    let mut client = GroupServiceClient::new(api_channel(api).await?);
    let current = client
        .get_group(with_token(
            &api.token,
            GetGroupRequest {
                name: format!("{TENANT_ROOT}/groups/{group}"),
            },
        )?)
        .await
        .map_err(|s| api_failure("cannot read the group", &s))?
        .into_inner()
        .current_release;
    let request = with_token(
        &api.token,
        ReleaseActionRequest {
            name: current,
            reason,
            request_id: ulid::Ulid::new().to_string(),
        },
    )?;
    let released = match action {
        "pause" => client.pause_release(request).await,
        "resume" => client.resume_release(request).await,
        _ => client.rollback_release(request).await,
    }
    .map_err(|s| api_failure(&format!("cannot {action} the release"), &s))?
    .into_inner();
    println!(
        "release {} state={}",
        released.name,
        state_name(released.state)
    );
    Ok(())
}
