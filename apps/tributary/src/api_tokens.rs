// SPDX-License-Identifier: AGPL-3.0-or-later

//! `tributary fleet api-token-create|api-token-list|api-token-revoke`: long-lived, revocable API
//! tokens of a control node.
//!
//! Theory of operation: whoever holds the node's JWT key file is already fully trusted (it can
//! sign any token), so these commands sign a five-minute admin token from it and call the node's
//! own token routes. Every rule of minting (role caps, lifetime limit, the revocation row) stays
//! the node's; there is one code path. The user must exist: the node creates its first admin from
//! `runtime.security.bootstrap_admin` in its release file. `fleet token-sign` stays for tokens that
//! need no account (CI, tests); these are for people and services that must be listed and revoked.

use plexspaces_grpc_middleware::jwt::{sign_jwt_with_keypair, JwtClaims};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::ExitCode;

const TENANT_ID: &str = "tributary";
const USERS_PATH: &str = "/api/v1/auth/users";
const TOKENS_PATH: &str = "/api/v1/auth/tokens";
/// Lifetime of the admin token the commands sign for themselves.
const ADMIN_JWT_SECS: i64 = 300;
const FAILED: u8 = 1;
const INVALID: u8 = 2;

/// Which node to call and the key that proves the caller owns it.
#[derive(clap::Args, Clone)]
pub struct NodeKey {
    /// The control node's address, for example https://control:9090.
    #[arg(long, env = "TRIBUTARY_ADMIN")]
    pub admin: String,
    /// CA certificate (PEM) that signed the node's certificate, when it is not a public CA.
    #[arg(long, env = "TRIBUTARY_ADMIN_CA")]
    pub admin_ca: Option<PathBuf>,
    /// The node's JWT private key (PEM), as in its release file.
    #[arg(long)]
    pub key_file: PathBuf,
}

/// Why a command failed, in words for the operator.
#[derive(Debug, thiserror::Error)]
enum TokenError {
    #[error("{0}")]
    Usage(String),
    #[error("cannot read the key file {0}: {1}")]
    Key(String, String),
    #[error("cannot reach the node: {0}")]
    Unreachable(String),
    #[error("the node answered {status}: {message}")]
    Refused { status: u16, message: String },
    #[error("no user {0}; a node creates its first admin from runtime.security.bootstrap_admin")]
    NoUser(String),
}

impl TokenError {
    fn exit(&self) -> ExitCode {
        match self {
            TokenError::Usage(_) | TokenError::NoUser(_) => ExitCode::from(INVALID),
            TokenError::Key(..) | TokenError::Unreachable(_) | TokenError::Refused { .. } => {
                ExitCode::from(FAILED)
            }
        }
    }
}

/// Seconds in `30d`, `12h`, `90m` or `600s`.
fn parse_lifetime(text: &str) -> Result<i64, TokenError> {
    let bad = || {
        TokenError::Usage(format!(
            "--ttl '{text}' must look like 30d, 12h, 90m or 600s"
        ))
    };
    let unit = text.chars().last().ok_or_else(bad)?;
    let per_unit: i64 = match unit {
        'd' => 86_400,
        'h' => 3_600,
        'm' => 60,
        's' => 1,
        _ => return Err(bad()),
    };
    text[..text.len() - 1]
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
        .and_then(|n| n.checked_mul(per_unit))
        .ok_or_else(bad)
}

/// A token id is a ULID: refuse anything that would change the route when put in the path.
fn check_token_id(id: &str) -> Result<(), TokenError> {
    let ok = !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    ok.then_some(())
        .ok_or_else(|| TokenError::Usage(format!("'{id}' is not a token id")))
}

fn admin_claims(now_secs: i64) -> JwtClaims {
    JwtClaims {
        sub: "tributary-cli".into(),
        iat: now_secs,
        exp: now_secs + ADMIN_JWT_SECS,
        iss: "plexspaces".into(),
        tenant_id: TENANT_ID.into(),
        is_admin: true,
        roles: vec!["admin".into()],
        namespaces: vec!["*".into()],
        ..Default::default()
    }
}

struct NodeApi {
    http: reqwest::Client,
    base: String,
    bearer: String,
}

impl NodeApi {
    fn connect(node: &NodeKey, now_secs: i64) -> Result<Self, TokenError> {
        let key = plexspaces_grpc_middleware::JwtKeyPair::load_or_generate(&node.key_file)
            .map_err(|e| TokenError::Key(node.key_file.display().to_string(), e.to_string()))?;
        let bearer = sign_jwt_with_keypair(&key, &admin_claims(now_secs))
            .map_err(|e| TokenError::Key(node.key_file.display().to_string(), e.to_string()))?;
        let mut http = reqwest::Client::builder();
        if let Some(ca) = &node.admin_ca {
            let pem = std::fs::read(ca)
                .map_err(|e| TokenError::Usage(format!("cannot read {}: {e}", ca.display())))?;
            let cert = reqwest::Certificate::from_pem(&pem).map_err(|e| {
                TokenError::Usage(format!("{} is not a PEM certificate: {e}", ca.display()))
            })?;
            http = http.add_root_certificate(cert);
        }
        Ok(Self {
            http: http.build().map_err(|e| TokenError::Usage(e.to_string()))?,
            base: node.admin.trim_end_matches('/').to_owned(),
            bearer,
        })
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<Value, TokenError> {
        let response = request
            .bearer_auth(&self.bearer)
            .send()
            .await
            .map_err(|e| TokenError::Unreachable(e.to_string()))?;
        let status = response.status();
        let body: Value = response
            .bytes()
            .await
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(TokenError::Refused {
                status: status.as_u16(),
                message: body["message"].as_str().unwrap_or("no message").to_owned(),
            });
        }
        Ok(body)
    }

    async fn user_id(&self, email: &str) -> Result<String, TokenError> {
        let found = self
            .send(
                self.http
                    .get(format!("{}{USERS_PATH}", self.base))
                    .query(&[("email", email)]),
            )
            .await?;
        found["users"]
            .as_array()
            .and_then(|u| u.first())
            .and_then(|u| u["user_id"].as_str())
            .map(str::to_owned)
            .ok_or_else(|| TokenError::NoUser(email.to_owned()))
    }
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

fn report(result: Result<(), TokenError>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            e.exit()
        }
    }
}

/// `fleet api-token-create`: prints the token alone on stdout; it is shown once and not stored.
pub async fn create(
    node: NodeKey,
    user: String,
    name: String,
    roles: Vec<String>,
    ttl: Option<String>,
) -> ExitCode {
    report(
        async {
            let ttl_seconds = ttl.as_deref().map(parse_lifetime).transpose()?;
            let api = NodeApi::connect(&node, now_secs())?;
            let user_id = api.user_id(&user).await?;
            let mut body =
                json!({"name": name, "user_id": user_id, "roles": roles, "namespaces": ["*"]});
            if let Some(secs) = ttl_seconds {
                body["ttl_seconds"] = json!(secs);
            }
            let created = api
                .send(
                    api.http
                        .post(format!("{}{TOKENS_PATH}", api.base))
                        .header("content-type", "application/json")
                        .body(body.to_string()),
                )
                .await?;
            let token = created["token"]
                .as_str()
                .ok_or_else(|| TokenError::Refused {
                    status: 200,
                    message: "the node returned no token".into(),
                })?;
            println!("{token}");
            eprintln!(
                "token_id: {}  roles: {}",
                created["token_id"].as_str().unwrap_or_default(),
                roles.join(",")
            );
            Ok(())
        }
        .await,
    )
}

/// `fleet api-token-list`: every token of a user, following the node's pages.
pub async fn list(node: NodeKey, user: String) -> ExitCode {
    report(
        async {
            let api = NodeApi::connect(&node, now_secs())?;
            let user_id = api.user_id(&user).await?;
            let mut seen = 0usize;
            loop {
                let page = api
                    .send(
                        api.http
                            .get(format!("{}{TOKENS_PATH}", api.base))
                            .query(&[("user_id", user_id.as_str()), ("offset", &seen.to_string())]),
                    )
                    .await?;
                let tokens = page["tokens"].as_array().cloned().unwrap_or_default();
                for t in &tokens {
                    println!(
                        "{}\t{}\troles={}\texpires_at={}",
                        t["token_id"].as_str().unwrap_or_default(),
                        t["name"].as_str().unwrap_or_default(),
                        t["roles"],
                        t["expires_at"]
                    );
                }
                seen += tokens.len();
                if tokens.is_empty() || page["page"]["has_next"] != true {
                    return Ok(());
                }
            }
        }
        .await,
    )
}

/// `fleet api-token-revoke`: calls with the token are refused from then on.
pub async fn revoke(node: NodeKey, token_id: String) -> ExitCode {
    report(
        async {
            check_token_id(&token_id)?;
            let api = NodeApi::connect(&node, now_secs())?;
            api.send(
                api.http
                    .delete(format!("{}{TOKENS_PATH}/{token_id}", api.base)),
            )
            .await?;
            eprintln!("revoked {token_id}");
            Ok(())
        }
        .await,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifetimes_need_a_unit_and_a_positive_number() {
        assert_eq!(parse_lifetime("30d").unwrap(), 30 * 86_400);
        assert_eq!(parse_lifetime("12h").unwrap(), 43_200);
        assert_eq!(parse_lifetime("90m").unwrap(), 5_400);
        assert_eq!(parse_lifetime("600s").unwrap(), 600);
        for bad in ["", "30", "d", "0d", "-1d", "1.5h", "99999999999999999999d"] {
            assert!(parse_lifetime(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn token_ids_cannot_change_the_route() {
        assert!(check_token_id("01ARZ3NDEKTSV4RRFFQ69G5FAV").is_ok());
        for bad in ["", "../x", "a/b", "a?b", "a b"] {
            assert!(check_token_id(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_signed_admin_token_is_short_lived_and_admin_of_the_tenant() {
        let c = admin_claims(1_000);
        assert!(c.is_admin && c.roles == ["admin"] && c.tenant_id == TENANT_ID);
        assert_eq!(c.exp - c.iat, ADMIN_JWT_SECS);
    }
}
