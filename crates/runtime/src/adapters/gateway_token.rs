// SPDX-License-Identifier: AGPL-3.0-or-later

//! Tokens for thin workers: a worker dials its leader over one outbound WebSocket and proves its
//! tenant with an ES256 JWT signed by the cluster key. Tokens are short-lived; the worker's
//! gateway re-reads the token file on every (re)connect, so a renewal loop that rewrites the
//! file atomically is all a deployment needs. The key never leaves the cluster.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use plexspaces_grpc_middleware::{sign_jwt_with_keypair, JwtClaims, JwtKeyPair};

/// Why a gateway token could not be made or written.
#[derive(Debug, thiserror::Error)]
pub enum GatewayTokenError {
    /// The cluster key is missing or unreadable.
    #[error("cluster key {path}: {reason}")]
    Key {
        /// The key path.
        path: String,
        /// What went wrong.
        reason: String,
    },
    /// The lifetime is zero or longer than a day.
    #[error("ttl must be between 1 second and 24 hours")]
    Ttl,
    /// The tenant name is not valid for a node with authentication on.
    #[error("tenant: {0}")]
    Tenant(String),
    /// Signing failed.
    #[error("signing: {0}")]
    Sign(String),
    /// The token file could not be written.
    #[error("token file {path}: {source}")]
    Write {
        /// The file.
        path: String,
        /// The I/O error.
        source: std::io::Error,
    },
}

/// Longest lifetime a worker token may have.
const MAX_TTL: Duration = Duration::from_secs(24 * 3600);

/// Signs a token for `node_id` in `tenant` with the key in `key_file`, valid for `ttl` from `now`.
pub fn mint(
    key_file: &Path,
    tenant: &str,
    node_id: &str,
    ttl: Duration,
    now: SystemTime,
) -> Result<String, GatewayTokenError> {
    if ttl.is_zero() || ttl > MAX_TTL {
        return Err(GatewayTokenError::Ttl);
    }
    plexspaces_common::validate_tenant_name(tenant, true)
        .map_err(|e| GatewayTokenError::Tenant(e.to_string()))?;
    // The loader would generate a key for a missing file; a token signed by a fresh key is useless.
    if !key_file.is_file() {
        return Err(GatewayTokenError::Key {
            path: key_file.display().to_string(),
            reason: "not a file".to_owned(),
        });
    }
    let key = JwtKeyPair::from_config("", &key_file.to_string_lossy(), false).map_err(|e| {
        GatewayTokenError::Key {
            path: key_file.display().to_string(),
            reason: e.to_string(),
        }
    })?;
    let issued = now
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let claims = JwtClaims {
        sub: format!("node:{node_id}"),
        iat: issued,
        exp: issued + ttl.as_secs() as i64,
        tenant_id: tenant.to_owned(),
        namespaces: vec!["*".to_owned()],
        ..Default::default()
    };
    sign_jwt_with_keypair(&key, &claims).map_err(|e| GatewayTokenError::Sign(e.to_string()))
}

/// Writes `token` to `path` atomically (a reader sees the old or the new token, never half),
/// readable by the owner only.
pub fn write_atomic(path: &Path, token: &str) -> Result<(), GatewayTokenError> {
    use std::io::Write as _;
    let fail = |source| GatewayTokenError::Write {
        path: path.display().to_string(),
        source,
    };
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp).map_err(fail)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(fail)?;
    }
    file.write_all(token.as_bytes()).map_err(fail)?;
    file.sync_all().map_err(fail)?;
    std::fs::rename(&tmp, path).map_err(fail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use plexspaces_grpc_middleware::validate_jwt_token_with_keypair;

    fn key_file(dir: &Path) -> std::path::PathBuf {
        let path = dir.join("jwt.pem");
        JwtKeyPair::load_or_generate(&path).expect("a key is generated");
        path
    }

    #[test]
    fn a_minted_token_verifies_with_the_same_key_and_names_the_node_and_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let path = key_file(dir.path());
        let now = SystemTime::now();
        let token = mint(
            &path,
            "tributary",
            "agent-0",
            Duration::from_secs(3600),
            now,
        )
        .unwrap();
        let key = JwtKeyPair::from_config("", &path.to_string_lossy(), false).unwrap();
        let claims = validate_jwt_token_with_keypair(&key, &token).expect("valid token");
        assert_eq!(claims.tenant_id, "tributary");
        assert_eq!(claims.sub, "node:agent-0");
        assert_eq!(claims.exp - claims.iat, 3600);
        assert!(!claims.is_admin, "a worker token never carries admin");
    }

    #[test]
    fn a_zero_or_over_long_ttl_and_a_reserved_tenant_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = key_file(dir.path());
        let now = SystemTime::now();
        assert!(matches!(
            mint(&path, "tributary", "a", Duration::ZERO, now),
            Err(GatewayTokenError::Ttl)
        ));
        assert!(matches!(
            mint(&path, "tributary", "a", Duration::from_secs(25 * 3600), now),
            Err(GatewayTokenError::Ttl)
        ));
        assert!(matches!(
            mint(&path, "default", "a", Duration::from_secs(60), now),
            Err(GatewayTokenError::Tenant(_))
        ));
    }

    #[test]
    fn a_missing_key_is_an_error_not_a_generated_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.pem");
        let err = mint(
            &path,
            "tributary",
            "a",
            Duration::from_secs(60),
            SystemTime::now(),
        );
        assert!(matches!(err, Err(GatewayTokenError::Key { .. })));
        assert!(!path.exists(), "minting must not create the cluster key");
    }

    #[test]
    fn the_token_file_is_replaced_whole_and_private() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        write_atomic(&path, "one").unwrap();
        write_atomic(&path, "two").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "two");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }
}
