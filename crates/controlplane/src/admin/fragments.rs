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

use super::{internal, page, store_status, timestamp, Admin};
use crate::catalog::{
    fragment_versions, fragments, get_fragment, get_fragment_version, put_fragment,
    put_fragment_version, short,
};
use crate::sha256_hex;

use prost::Message;

const SERVICE: &str = "/tributary.fleet.v1.ConfigFragmentService";

impl Admin {
    /// The id of the fragment named `name` (`{root}/configFragments/{id}`), after the tenant check.
    fn fragment_id<'a>(&self, name: &'a str) -> Result<&'a str, Status> {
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
            .ok_or_else(|| Status::not_found("unknown config fragment"))
    }

    async fn list_config_fragments(
        &self,
        request: Request<ListConfigFragmentsRequest>,
    ) -> Result<Response<ListConfigFragmentsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListConfigFragmentsRequest", &req)?;
        self.tenant_root(&req.parent)?;
        let all = fragments(&self.store).await.map_err(internal)?;
        let (config_fragments, next_page_token) =
            page(all, req.page_size, &req.page_token, |f| f.name.clone());
        Ok(Response::new(ListConfigFragmentsResponse {
            config_fragments,
            next_page_token,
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
            return Err(Status::invalid_argument("config_fragment_id is required"));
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
                    .map_err(|e| store_status(e, "this config fragment already exists"))?;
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
            return Err(Status::invalid_argument(
                "the version name must be <parent>/versions/<ULID>",
            ));
        }
        tributary_config::check_placeholders(&version)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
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
                    return Err(Status::not_found("unknown config fragment"));
                }
                put_fragment_version(&self.store, &version)
                    .await
                    .map_err(|e| store_status(e, "this version already exists"))?;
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
            .ok_or_else(|| Status::not_found("unknown config fragment version"))
    }

    async fn list_config_fragment_versions(
        &self,
        request: Request<ListConfigFragmentVersionsRequest>,
    ) -> Result<Response<ListConfigFragmentVersionsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListConfigFragmentVersionsRequest", &req)?;
        self.tenant(&req.parent)?;
        let all = fragment_versions(&self.store, &req.parent)
            .await
            .map_err(internal)?;
        let (fragment_versions, next_page_token) =
            page(all, req.page_size, &req.page_token, |v| v.name.clone());
        Ok(Response::new(ListConfigFragmentVersionsResponse {
            fragment_versions,
            next_page_token,
        }))
    }
}
