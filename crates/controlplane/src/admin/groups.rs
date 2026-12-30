// SPDX-License-Identifier: AGPL-3.0-or-later
//! `GroupService`: groups, their releases and the composition preview.
//!
//! A group's content change creates a release (see [`crate::release`]); pause and resume act on
//! the current release, and a rollback re-applies the previous release's snapshot as a new one.

use crate::access::caller_of;
use tonic::{Request, Response, Status};
use tributary_kernel::NodeAttributes;
use tributary_proto::config::v1::Capability;
use tributary_proto::fleet::prv::RolloutHeader;
use tributary_proto::fleet::v1::group_service_server::GroupService;
use tributary_proto::fleet::v1::{
    CreateGroupRequest, GetGroupRequest, GetReleaseRequest, GetResolvedConfigRequest, Group,
    ListGroupsRequest, ListGroupsResponse, ListReleasesRequest, ListReleasesResponse,
    PreviewNodeConfigRequest, PreviewNodeConfigResponse, Release, ReleaseActionRequest,
    ReleaseState, ResolvedConfig, UpdateGroupRequest,
};

use super::{internal, page, store_status, Admin};
use crate::catalog::{
    get_fragment_version, get_group, get_resolved, get_software, groups, pinned_versions,
    put_group, rollout_key, short,
};
use crate::{release, sha256_hex};

const SERVICE: &str = "/tributary.fleet.v1.GroupService";

/// The fields an update may change.
const MUTABLE: [&str; 5] = [
    "display_name",
    "selector",
    "fragments",
    "desired_software_version",
    "rollout",
];

impl Admin {
    /// The rollout state of `group` if it belongs to the group's current revision.
    async fn rollout_of(&self, group: &Group) -> Result<Option<RolloutHeader>, Status> {
        Ok(self
            .store
            .latest::<RolloutHeader>(&rollout_key(&group.name))
            .await
            .map_err(internal)?
            .map(|(_, s)| s)
            .filter(|s| s.version == group.etag))
    }

    /// The group with its output-only fields (current release, convergence) filled in.
    async fn present_group(&self, mut group: Group) -> Result<Group, Status> {
        let current = release::current(&self.store, short(&group.name))
            .await
            .map_err(internal)?;
        group.current_release = current.map(|(_, r)| r.name).unwrap_or_default();
        group.convergence = self
            .rollout_of(&group)
            .await?
            .map(|s| release::convergence(&s));
        Ok(group)
    }

    /// The release as an operator sees it. `group` is the group it belongs to.
    async fn present_release(
        &self,
        group: &Group,
        ulid: &str,
        r: Release,
    ) -> Result<Release, Status> {
        let current = release::current(&self.store, short(&group.name))
            .await
            .map_err(internal)?
            .is_some_and(|(u, _)| u == ulid);
        let rollout = self.rollout_of(group).await?;
        Ok(release::view(r, current, rollout.as_ref()))
    }

    /// `(group id, release id)` of a release name, after the tenant check.
    fn release_ids<'a>(&self, name: &'a str) -> Result<(&'a str, &'a str), Status> {
        self.tenant(name)?;
        let rest = name
            .strip_prefix(self.store.root())
            .and_then(|r| r.strip_prefix("/groups/"))
            .and_then(|r| r.split_once("/releases/"))
            .ok_or_else(|| Status::not_found("unknown release"))?;
        Ok(rest)
    }

    async fn group_named(&self, id: &str) -> Result<Group, Status> {
        get_group(&self.store, id)
            .await
            .map_err(internal)?
            .ok_or_else(|| Status::not_found("unknown group"))
    }

    /// Everything a group pins must exist, so a typo is refused now and not when a node composes.
    async fn check_refs(&self, group: &Group) -> Result<(), Status> {
        for r in &group.fragments {
            let found = get_fragment_version(&self.store, &r.fragment_version)
                .await
                .map_err(internal)?;
            if found.is_none_or(|v| v.name != r.fragment_version) {
                return Err(Status::failed_precondition(format!(
                    "config fragment version '{}' does not exist",
                    r.fragment_version
                )));
            }
        }
        let version = &group.desired_software_version;
        if !version.is_empty()
            && get_software(&self.store, version)
                .await
                .map_err(internal)?
                .is_none()
        {
            return Err(Status::failed_precondition(format!(
                "software version '{version}' is not registered"
            )));
        }
        Ok(())
    }

    /// Loads a release by name, with the group it belongs to.
    async fn release_named(&self, name: &str) -> Result<(Group, String, Release), Status> {
        let (gid, ulid) = self.release_ids(name)?;
        let group = self.group_named(gid).await?;
        let r = release::get(&self.store, gid, ulid)
            .await
            .map_err(internal)?
            .ok_or_else(|| Status::not_found("unknown release"))?;
        Ok((group, ulid.to_owned(), r))
    }
}

/// Clears what only the server sets.
fn client_fields(mut g: Group) -> Group {
    g.etag.clear();
    g.current_release.clear();
    g.convergence = None;
    g
}

#[tonic::async_trait]
impl GroupService for Admin {
    async fn get_group(
        &self,
        request: Request<GetGroupRequest>,
    ) -> Result<Response<Group>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetGroupRequest", &req)?;
        self.tenant(&req.name)?;
        let group = self.group_named(short(&req.name)).await?;
        Ok(Response::new(self.present_group(group).await?))
    }

    async fn list_groups(
        &self,
        request: Request<ListGroupsRequest>,
    ) -> Result<Response<ListGroupsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListGroupsRequest", &req)?;
        self.tenant_root(&req.parent)?;
        let all = groups(&self.store).await.map_err(internal)?;
        let (shown, next_page_token) =
            page(all, req.page_size, &req.page_token, |g| g.name.clone());
        let mut out = Vec::with_capacity(shown.len());
        for g in shown {
            out.push(self.present_group(g).await?);
        }
        Ok(Response::new(ListGroupsResponse {
            groups: out,
            next_page_token,
        }))
    }

    async fn create_group(
        &self,
        request: Request<CreateGroupRequest>,
    ) -> Result<Response<Group>, Status> {
        let m = format!("{SERVICE}/CreateGroup");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateGroupRequest", &req)?;
        self.tenant_root(&req.parent)?;
        let request_id = req.request_id.clone();
        if let Some(done) = self.replayed(&m, &request_id).await? {
            return Ok(Response::new(done));
        }
        if req.group_id.is_empty() {
            return Err(Status::invalid_argument("group_id is required"));
        }
        let mut group = client_fields(req.group.unwrap_or_default());
        group.name = format!("{}/groups/{}", req.parent, req.group_id);
        self.check_refs(&group).await?;
        let out = self
            .mutate(&caller, &m, &group.name.clone(), async {
                if get_group(&self.store, &req.group_id)
                    .await
                    .map_err(internal)?
                    .is_some()
                {
                    return Err(Status::already_exists("this group already exists"));
                }
                put_group(&self.store, &group)
                    .await
                    .map_err(|e| store_status(e, "this group already exists"))?;
                let stored = self.group_named(&req.group_id).await?;
                self.present_group(stored).await
            })
            .await?;
        self.remember(&m, &request_id, out.get_ref()).await?;
        Ok(out)
    }

    async fn update_group(
        &self,
        request: Request<UpdateGroupRequest>,
    ) -> Result<Response<Group>, Status> {
        let m = format!("{SERVICE}/UpdateGroup");
        let (_, ext, req) = request.into_parts();
        let given = req.group.clone().unwrap_or_default();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.UpdateGroupRequest", &req)?;
        self.tenant(&given.name)?;
        let request_id = req.request_id.clone();
        if let Some(done) = self.replayed(&m, &request_id).await? {
            return Ok(Response::new(done));
        }
        let paths: Vec<String> = match req.update_mask {
            Some(mask) if !mask.paths.is_empty() => mask.paths,
            Some(_) | None => MUTABLE.iter().map(|p| (*p).to_owned()).collect(),
        };
        if let Some(bad) = paths.iter().find(|p| !MUTABLE.contains(&p.as_str())) {
            return Err(Status::invalid_argument(format!(
                "'{bad}' cannot be updated"
            )));
        }
        let mut group = self.group_named(short(&given.name)).await?;
        if !given.etag.is_empty() && given.etag != group.etag {
            return Err(Status::aborted(
                "the group changed since it was read; read it again",
            ));
        }
        for p in &paths {
            match p.as_str() {
                "display_name" => group.display_name = given.display_name.clone(),
                "selector" => group.selector = given.selector.clone(),
                "fragments" => group.fragments = given.fragments.clone(),
                "desired_software_version" => {
                    group.desired_software_version = given.desired_software_version.clone()
                }
                "rollout" => group.rollout = given.rollout.clone(),
                _ => return Err(Status::invalid_argument(format!("'{p}' cannot be updated"))),
            }
        }
        self.check_refs(&group).await?;
        let id = short(&group.name).to_owned();
        let out = self
            .mutate(&caller, &m, &group.name.clone(), async {
                put_group(&self.store, &group)
                    .await
                    .map_err(|e| store_status(e, "the group changed; try again"))?;
                let stored = self.group_named(&id).await?;
                self.present_group(stored).await
            })
            .await?;
        self.remember(&m, &request_id, out.get_ref()).await?;
        Ok(out)
    }

    async fn preview_node_config(
        &self,
        request: Request<PreviewNodeConfigRequest>,
    ) -> Result<Response<PreviewNodeConfigResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.PreviewNodeConfigRequest", &req)?;
        self.tenant_root(&req.parent)?;
        let mut all = groups(&self.store).await.map_err(internal)?;
        if let Some(p) = req.proposed {
            match all.iter_mut().find(|g| g.name == p.name) {
                Some(existing) => *existing = p,
                None => all.push(p),
            }
        }
        let versions = pinned_versions(&self.store, &all).await.map_err(internal)?;
        let node = NodeAttributes {
            labels: req.labels.into_iter().collect(),
            facts: req.facts.into_iter().collect(),
        };
        let caps = [
            Capability::CapabilityData,
            Capability::CapabilityControl,
            Capability::CapabilityRelay,
        ];
        let mut out = PreviewNodeConfigResponse::default();
        match tributary_config::preview(&node, &caps, &all, &versions) {
            Ok(p) => {
                out.groups = p.matched_groups.clone();
                let config = p.config.unwrap_or_default();
                let yaml = tributary_config::to_yaml(&config);
                out.resolved = Some(ResolvedConfig {
                    name: format!("{}/configVersions/{}", self.store.root(), ulid::Ulid::new()),
                    config: Some(config),
                    sha256: sha256_hex(yaml.as_bytes()),
                    fragment_versions: all
                        .iter()
                        .filter(|g| p.matched_groups.contains(&g.name))
                        .flat_map(|g| g.fragments.iter().map(|r| r.fragment_version.clone()))
                        .collect(),
                });
            }
            Err(tributary_config::ConfigError::Conflicts(found)) => {
                out.conflicts = found;
            }
            Err(e) => out.errors.push(e.to_string()),
        }
        Ok(Response::new(out))
    }

    async fn get_release(
        &self,
        request: Request<GetReleaseRequest>,
    ) -> Result<Response<Release>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetReleaseRequest", &req)?;
        let (group, ulid, r) = self.release_named(&req.name).await?;
        Ok(Response::new(self.present_release(&group, &ulid, r).await?))
    }

    async fn list_releases(
        &self,
        request: Request<ListReleasesRequest>,
    ) -> Result<Response<ListReleasesResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListReleasesRequest", &req)?;
        self.tenant(&req.parent)?;
        let group = self.group_named(short(&req.parent)).await?;
        let all = release::list(&self.store, short(&req.parent))
            .await
            .map_err(internal)?;
        let (shown, next_page_token) =
            page(all, req.page_size, &req.page_token, |(_, r)| r.name.clone());
        let mut releases = Vec::with_capacity(shown.len());
        for (ulid, r) in shown {
            releases.push(self.present_release(&group, &ulid, r).await?);
        }
        Ok(Response::new(ListReleasesResponse {
            releases,
            next_page_token,
        }))
    }

    async fn pause_release(
        &self,
        request: Request<ReleaseActionRequest>,
    ) -> Result<Response<Release>, Status> {
        let m = format!("{SERVICE}/PauseRelease");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.ReleaseActionRequest", &req)?;
        let (group, ulid, r) = self.release_named(&req.name).await?;
        let shown = self.present_release(&group, &ulid, r).await?;
        let pausable = [
            ReleaseState::ReleaseStatePending,
            ReleaseState::ReleaseStateCanary,
            ReleaseState::ReleaseStateRolling,
        ];
        if !self.is_current(&group, &ulid).await?
            || !pausable.iter().any(|s| *s as i32 == shown.state)
        {
            return Err(Status::failed_precondition(
                "only the group's current release, while it is rolling out, can be paused",
            ));
        }
        self.mutate(&caller, &m, &req.name.clone(), async {
            self.settle(&group, &ulid, ReleaseState::ReleaseStatePaused, &req.reason)
                .await
        })
        .await
    }

    async fn resume_release(
        &self,
        request: Request<ReleaseActionRequest>,
    ) -> Result<Response<Release>, Status> {
        let m = format!("{SERVICE}/ResumeRelease");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.ReleaseActionRequest", &req)?;
        let (group, ulid, r) = self.release_named(&req.name).await?;
        if r.state != ReleaseState::ReleaseStatePaused as i32 {
            return Err(Status::failed_precondition("the release is not paused"));
        }
        self.mutate(&caller, &m, &req.name.clone(), async {
            self.settle(&group, &ulid, ReleaseState::ReleaseStatePending, "")
                .await
        })
        .await
    }

    async fn rollback_release(
        &self,
        request: Request<ReleaseActionRequest>,
    ) -> Result<Response<Release>, Status> {
        let m = format!("{SERVICE}/RollbackRelease");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.ReleaseActionRequest", &req)?;
        let (group, ulid, r) = self.release_named(&req.name).await?;
        if !self.is_current(&group, &ulid).await? {
            return Err(Status::failed_precondition(
                "only the group's current release can be rolled back",
            ));
        }
        let previous = release::list(&self.store, short(&group.name))
            .await
            .map_err(internal)?
            .into_iter()
            .find(|(_, p)| p.name == r.previous)
            .map(|(_, p)| p)
            .ok_or_else(|| Status::failed_precondition("the release has no previous release"))?;
        self.mutate(&caller, &m, &req.name.clone(), async {
            let mut restored = group.clone();
            restored.fragments = previous.fragments;
            restored.desired_software_version = previous.software_version;
            restored.rollout = previous.rollout;
            self.check_refs(&restored).await?;
            put_group(&self.store, &restored)
                .await
                .map_err(|e| store_status(e, "the group changed; try again"))?;
            let reason = if req.reason.is_empty() {
                "rolled back"
            } else {
                &req.reason
            };
            self.settle(&group, &ulid, ReleaseState::ReleaseStateRolledBack, reason)
                .await
        })
        .await
    }

    async fn get_resolved_config(
        &self,
        request: Request<GetResolvedConfigRequest>,
    ) -> Result<Response<ResolvedConfig>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetResolvedConfigRequest", &req)?;
        self.tenant(&req.name)?;
        get_resolved(&self.store, &req.name)
            .await
            .map_err(internal)?
            .filter(|r| r.name == req.name)
            .map(Response::new)
            .ok_or_else(|| Status::not_found("unknown resolved config"))
    }
}

impl Admin {
    async fn is_current(&self, group: &Group, ulid: &str) -> Result<bool, Status> {
        Ok(release::current(&self.store, short(&group.name))
            .await
            .map_err(internal)?
            .is_some_and(|(u, _)| u == ulid))
    }

    /// Stores the state and returns the release as shown.
    async fn settle(
        &self,
        group: &Group,
        ulid: &str,
        state: ReleaseState,
        reason: &str,
    ) -> Result<Release, Status> {
        let r = release::set_state(&self.store, short(&group.name), ulid, state, reason)
            .await
            .map_err(internal)?
            .ok_or_else(|| Status::not_found("unknown release"))?;
        self.present_release(group, ulid, r).await
    }
}
