// SPDX-License-Identifier: AGPL-3.0-or-later
//! `ConfigFragmentService`: config fragments and their immutable versions.

use crate::access::caller_of;
use tonic::{Request, Response, Status};
use tributary_proto::fleet::v1::config_fragment_service_server::ConfigFragmentService;
use tributary_proto::fleet::v1::{
    ConfigFragment, ConfigFragmentVersion, CreateConfigFragmentRequest,
    CreateConfigFragmentVersionRequest, GetConfigFragmentRequest, GetConfigFragmentVersionRequest,
    ListConfigFragmentVersionsRequest, ListConfigFragmentVersionsResponse,
    ListConfigFragmentsRequest, ListConfigFragmentsResponse,
};

use super::{internal, store_status, timestamp, Admin};
use crate::apierr::ApiError;
use crate::catalog::{
    fragment_key, fragment_versions_prefix, get_fragment, get_fragment_version, put_fragment,
    put_fragment_version, short,
};
use crate::listing::{self, Query, Terms};
use crate::sha256_hex;

use prost::Message;

const SERVICE: &str = "/tributary.fleet.v1.ConfigFragmentService";

impl Admin {
    /// The id of the fragment named `name` (`{root}/configFragments/{id}`), after the tenant check.
    fn fragment_id<'a>(&self, name: &'a str) -> Result<&'a str, ApiError> {
        self.tenant(name)?;
        Ok(short(name))
    }
}

/// What the version digest covers: the content, not the name or times.
fn version_digest(v: &ConfigFragmentVersion) -> String {
    let content = ConfigFragmentVersion {
        fragment: v.fragment.clone(),
        params: v.params.clone(),
        ..Default::default()
    };
    sha256_hex(&content.encode_to_vec())
}

#[tonic::async_trait]
impl ConfigFragmentService for Admin {
    async fn get_config_fragment(
        &self,
        request: Request<GetConfigFragmentRequest>,
    ) -> Result<Response<ConfigFragment>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetConfigFragmentRequest", &req)?;
        let id = self.fragment_id(&req.name)?;
        get_fragment(&self.store, id)
            .await
            .map_err(internal)?
            .map(Response::new)
            .ok_or_else(|| ApiError::not_found(&req.name).into())
    }

    async fn list_config_fragments(
        &self,
        request: Request<ListConfigFragmentsRequest>,
    ) -> Result<Response<ListConfigFragmentsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListConfigFragmentsRequest", &req)?;
        self.tenant_root(&req.parent)?;
        let terms = Terms::parse(&req.filter, |f| f == "display_name").map_err(ApiError::from)?;
        let query = Query::new(
            &[
                "ListConfigFragments",
                &req.parent,
                &req.filter,
                &req.order_by,
            ],
            req.page_size,
            &req.page_token,
        )?;
        let terms = &terms;
        let page = listing::scan(
            &self.store,
            "fragments",
            &query,
            move |id: String| async move {
                let Some(f) = get_fragment(&self.store, &id).await.map_err(internal)? else {
                    return Ok(None);
                };
                let keeps =
                    terms.all(|field| (field == "display_name").then(|| f.display_name.clone()));
                Ok(keeps.then_some(f))
            },
        )
        .await?;
        Ok(Response::new(ListConfigFragmentsResponse {
            config_fragments: page.items,
            next_page_token: page.next_page_token,
        }))
    }

    async fn create_config_fragment(
        &self,
        request: Request<CreateConfigFragmentRequest>,
    ) -> Result<Response<ConfigFragment>, Status> {
        let m = format!("{SERVICE}/CreateConfigFragment");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateConfigFragmentRequest", &req)?;
        self.tenant_root(&req.parent)?;
        let request_id = req.request_id.clone();
        if let Some(done) = self.replayed(&m, &request_id).await? {
            return Ok(Response::new(done));
        }
        if req.config_fragment_id.is_empty() {
            return Err(ApiError::invalid("config_fragment_id").into());
        }
        let given = req.config_fragment.unwrap_or_default();
        let mut fragment = ConfigFragment {
            name: format!("{}/configFragments/{}", req.parent, req.config_fragment_id),
            display_name: given.display_name,
            description: given.description,
            etag: String::new(),
            create_time: Some(timestamp(self.now())),
        };
        fragment.etag = sha256_hex(&fragment.encode_to_vec());
        let out = self
            .mutate(&caller, &m, &fragment.name.clone(), async {
                put_fragment(&self.store, &fragment)
                    .await
                    .map_err(|e| store_status(e, &fragment.name))?;
                Ok(fragment)
            })
            .await?;
        self.remember(&m, &request_id, out.get_ref()).await?;
        Ok(out)
    }

    async fn create_config_fragment_version(
        &self,
        request: Request<CreateConfigFragmentVersionRequest>,
    ) -> Result<Response<ConfigFragmentVersion>, Status> {
        let m = format!("{SERVICE}/CreateConfigFragmentVersion");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid(
            "tributary.fleet.v1.CreateConfigFragmentVersionRequest",
            &req,
        )?;
        let id = self.fragment_id(&req.parent)?;
        let request_id = req.request_id.clone();
        if let Some(done) = self.replayed(&m, &request_id).await? {
            return Ok(Response::new(done));
        }
        let mut version = req.fragment_version.unwrap_or_default();
        if !version
            .name
            .starts_with(&format!("{}/versions/", req.parent))
        {
            return Err(ApiError::invalid("fragment_version.name").into());
        }
        // The error is the field only: a placeholder name is the caller's content.
        tributary_config::check_placeholders(&version)
            .map_err(|_| ApiError::invalid("fragment_version.fragment"))?;
        version.sha256 = version_digest(&version);
        version.create_time = Some(timestamp(self.now()));
        let name = version.name.clone();
        let out = self
            .mutate(&caller, &m, &name, async {
                if get_fragment(&self.store, id)
                    .await
                    .map_err(internal)?
                    .is_none()
                {
                    return Err(ApiError::not_found(&req.parent).into());
                }
                put_fragment_version(&self.store, &version)
                    .await
                    .map_err(|e| store_status(e, &name))?;
                Ok(version)
            })
            .await?;
        self.remember(&m, &request_id, out.get_ref()).await?;
        Ok(out)
    }

    async fn get_config_fragment_version(
        &self,
        request: Request<GetConfigFragmentVersionRequest>,
    ) -> Result<Response<ConfigFragmentVersion>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetConfigFragmentVersionRequest", &req)?;
        self.tenant(&req.name)?;
        get_fragment_version(&self.store, &req.name)
            .await
            .map_err(internal)?
            .filter(|v| v.name == req.name)
            .map(Response::new)
            .ok_or_else(|| ApiError::not_found(&req.name).into())
    }

    async fn list_config_fragment_versions(
        &self,
        request: Request<ListConfigFragmentVersionsRequest>,
    ) -> Result<Response<ListConfigFragmentVersionsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListConfigFragmentVersionsRequest", &req)?;
        self.tenant(&req.parent)?;
        let terms = Terms::parse(&req.filter, |f| f == "sha256").map_err(ApiError::from)?;
        let query = Query::new(
            &[
                "ListConfigFragmentVersions",
                &req.parent,
                &req.filter,
                &req.order_by,
            ],
            req.page_size,
            &req.page_token,
        )?;
        let prefix = fragment_versions_prefix(&req.parent);
        let (terms, parent) = (&terms, req.parent.as_str());
        let page = listing::scan(
            &self.store,
            &prefix,
            &query,
            move |ulid: String| async move {
                let name = format!("{parent}/versions/{ulid}");
                let Some(v) = self
                    .store
                    .latest::<ConfigFragmentVersion>(&fragment_key(&name))
                    .await
                    .map_err(internal)?
                    .map(|(_, v)| v)
                else {
                    return Ok(None);
                };
                let keeps = terms.all(|f| (f == "sha256").then(|| v.sha256.clone()));
                Ok(keeps.then_some(v))
            },
        )
        .await?;
        Ok(Response::new(ListConfigFragmentVersionsResponse {
            fragment_versions: page.items,
            next_page_token: page.next_page_token,
        }))
    }
}
