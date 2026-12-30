// SPDX-License-Identifier: AGPL-3.0-or-later

//! A minimal Kubernetes API client for the sources that read cluster state: GET a JSON document
//! with the pod's service account token. The token file is read on every request because the
//! kubelet rotates it. Plain `reqwest` (already a dependency) is enough: the sources only list
//! and read, so a full client library would be dead weight.

use std::path::PathBuf;
use std::time::Duration;
use tributary_proto::config::v1::KubernetesApi;

const DEFAULT_URL: &str = "https://kubernetes.default.svc";
const DEFAULT_TOKEN: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
const DEFAULT_CA: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
const TIMEOUT: Duration = Duration::from_secs(10);
/// Largest response the sources read.
const MAX_BODY: usize = 16 << 20;

/// Why a request failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ApiError {
    #[error("cannot read the token file {path}: {source}")]
    Token {
        path: String,
        source: std::io::Error,
    },
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    #[error("response is larger than {MAX_BODY} bytes")]
    TooLarge,
    #[error("bad request path: {0}")]
    Path(String),
    #[error("response is not JSON: {0}")]
    Json(#[from] serde_json::Error),
}

/// A reachable API server.
#[derive(Clone)]
pub(crate) struct Api {
    client: reqwest::Client,
    base: reqwest::Url,
    token_file: PathBuf,
}

impl Api {
    /// Builds the client; a missing CA for an https server refuses the config.
    pub(crate) fn new(cfg: Option<&KubernetesApi>) -> Result<Self, String> {
        let pick = |v: Option<&str>, d: &str| match v {
            Some(s) if !s.is_empty() => s.to_owned(),
            _ => d.to_owned(),
        };
        let url = pick(cfg.map(|c| c.url.as_str()), DEFAULT_URL);
        let base = reqwest::Url::parse(&url).map_err(|e| format!("api url {url}: {e}"))?;
        if base.scheme() != "http" && base.scheme() != "https" {
            return Err(format!("api url {url}: only http and https are supported"));
        }
        let mut client = reqwest::Client::builder().timeout(TIMEOUT);
        if base.scheme() == "https" {
            let ca = pick(cfg.map(|c| c.ca_file.as_str()), DEFAULT_CA);
            let pem = std::fs::read(&ca).map_err(|e| format!("ca file {ca}: {e}"))?;
            let cert =
                reqwest::Certificate::from_pem(&pem).map_err(|e| format!("ca file {ca}: {e}"))?;
            client = client.add_root_certificate(cert);
        }
        Ok(Self {
            client: client.build().map_err(|e| e.to_string())?,
            base,
            token_file: pick(cfg.map(|c| c.token_file.as_str()), DEFAULT_TOKEN).into(),
        })
    }

    /// GETs `path` (for example `/api/v1/events`) with `query` parameters as JSON.
    pub(crate) async fn get(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<serde_json::Value, ApiError> {
        let token =
            std::fs::read_to_string(&self.token_file).map_err(|source| ApiError::Token {
                path: self.token_file.display().to_string(),
                source,
            })?;
        let mut url = self
            .base
            .join(path)
            .map_err(|e| ApiError::Path(e.to_string()))?;
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut response = self
            .client
            .get(url)
            .bearer_auth(token.trim())
            .send()
            .await?
            .error_for_status()?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if body.len() + chunk.len() > MAX_BODY {
                return Err(ApiError::TooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok(serde_json::from_slice(&body)?)
    }
}
