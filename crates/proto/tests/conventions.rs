// SPDX-License-Identifier: AGPL-3.0-or-later

//! Proto conventions, enforced from the compiled descriptor set so a new message or RPC cannot
//! skip them:
//! - every file has an OpenAPI (`openapiv2_swagger`) block;
//! - every service has an `openapiv2_tag`; every RPC has `google.api.http` and an
//!   `openapiv2_operation` with a summary and tags;
//! - every string, bytes, numeric, enum, map and repeated field has a `buf.validate` rule, unless
//!   it is OUTPUT_ONLY or listed in `NO_RULE_NEEDED` with the reason.

use prost_reflect::{DescriptorPool, ExtensionDescriptor, FieldDescriptor, Kind, Value};

/// Fields where every value of the type is valid, so a rule would say nothing.
const NO_RULE_NEEDED: &[(&str, &str)] = &[
    (
        "tributary.runtime.prv.Sample.value",
        "any double is a valid sample, including NaN stale markers",
    ),
    (
        "tributary.event.v1.Metric.value",
        "any double is a valid sample, including NaN and infinities",
    ),
    (
        "tributary.runtime.prv.TailFile.device",
        "any device id is valid",
    ),
    (
        "tributary.runtime.prv.TailFile.inode",
        "any inode number is valid",
    ),
    (
        "tributary.runtime.prv.TailFile.offset",
        "any byte offset is valid; a position past the end means the file was truncated",
    ),
    (
        "tributary.event.v1.Value.int_value",
        "any 64-bit integer is a valid value",
    ),
    (
        "tributary.event.v1.Value.double_value",
        "any double is a valid value",
    ),
    (
        "tributary.event.v1.Event.time_unix_nano",
        "0 means unknown; any value is valid",
    ),
    (
        "tributary.event.v1.Event.observed_time_unix_nano",
        "0 means unknown; any value is valid",
    ),
    (
        "tributary.event.v1.EventBatch.sequence",
        "monotonic counter; any value is valid",
    ),
    (
        "tributary.config.v1.Capability",
        "enum values are checked where the field is used",
    ),
    (
        "tributary.fleet.prv.ApplyResult.status",
        "checked by rule on the field itself",
    ),
];

fn pool() -> DescriptorPool {
    DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET).expect("descriptor set decodes")
}

fn ext(pool: &DescriptorPool, name: &str) -> ExtensionDescriptor {
    pool.get_extension_by_name(name)
        .unwrap_or_else(|| panic!("extension {name} missing from the descriptor set"))
}

fn is_ours(full_name: &str) -> bool {
    full_name.starts_with("tributary.")
}

#[test]
fn every_file_has_an_openapi_block() {
    let pool = pool();
    let swagger = ext(
        &pool,
        "grpc.gateway.protoc_gen_openapiv2.options.openapiv2_swagger",
    );
    let mut missing = vec![];
    for file in pool
        .files()
        .filter(|f| f.package_name().starts_with("tributary."))
    {
        if !file.options().has_extension(&swagger) {
            missing.push(file.name().to_owned());
        }
    }
    assert!(
        missing.is_empty(),
        "files without an openapiv2_swagger option: {missing:?}"
    );
}

#[test]
fn every_service_and_rpc_is_annotated_for_http_and_openapi() {
    let pool = pool();
    let (http, op, tag) = (
        ext(&pool, "google.api.http"),
        ext(
            &pool,
            "grpc.gateway.protoc_gen_openapiv2.options.openapiv2_operation",
        ),
        ext(
            &pool,
            "grpc.gateway.protoc_gen_openapiv2.options.openapiv2_tag",
        ),
    );
    let mut problems = vec![];
    let mut rpcs = 0;
    for svc in pool.services().filter(|s| is_ours(s.full_name())) {
        if !svc.options().has_extension(&tag) {
            problems.push(format!("{}: no openapiv2_tag", svc.full_name()));
        }
        for m in svc.methods() {
            rpcs += 1;
            let o = m.options();
            if !o.has_extension(&http) {
                problems.push(format!("{}: no google.api.http", m.full_name()));
            }
            match o.get_extension(&op).as_message() {
                None => problems.push(format!("{}: no openapiv2_operation", m.full_name())),
                Some(msg) => {
                    let text = |f: &str| {
                        msg.get_field_by_name(f)
                            .and_then(|v| v.as_str().map(str::to_owned))
                            .unwrap_or_default()
                    };
                    let tags = msg
                        .get_field_by_name("tags")
                        .and_then(|v| v.as_list().map(<[Value]>::len))
                        .unwrap_or(0);
                    if text("summary").is_empty() || text("description").is_empty() || tags == 0 {
                        problems.push(format!(
                            "{}: openapiv2_operation needs summary, description and tags",
                            m.full_name()
                        ));
                    }
                }
            }
        }
    }
    assert!(rpcs > 0, "no RPCs found; the test would pass vacuously");
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn every_rpc_declares_who_may_call_it_and_a_viewer_never_changes_anything() {
    let pool = pool();
    let (access, http) = (
        ext(&pool, "plexspaces.security.v1.access"),
        ext(&pool, "google.api.http"),
    );
    let mut problems = vec![];
    let mut rpcs = 0;
    for svc in pool.services().filter(|s| is_ours(s.full_name())) {
        for m in svc.methods() {
            rpcs += 1;
            let o = m.options();
            let Some(declared) = o.get_extension(&access).as_message().cloned() else {
                problems.push(format!(
                    "{}: no plexspaces.security.v1.access",
                    m.full_name()
                ));
                continue;
            };
            let roles: Vec<String> = declared
                .get_field_by_name("roles")
                .and_then(|v| {
                    v.as_list().map(|l| {
                        l.iter()
                            .filter_map(|r| r.as_str().map(str::to_owned))
                            .collect()
                    })
                })
                .unwrap_or_default();
            let reads = o
                .get_extension(&http)
                .as_message()
                .is_some_and(|h| h.has_field_by_name("get"));
            // PreviewNodeConfig is a POST only because it takes a body; it composes and stores nothing.
            let dry_run = m.full_name() == "tributary.fleet.v1.GroupService.PreviewNodeConfig";
            if !reads && !dry_run && roles.iter().any(|r| r == "viewer") {
                problems.push(format!(
                    "{}: changes state but is open to viewers",
                    m.full_name()
                ));
            }
        }
    }
    assert!(rpcs > 0, "no RPCs found; the test would pass vacuously");
    assert!(problems.is_empty(), "{problems:#?}");
}

fn needs_rule(f: &FieldDescriptor) -> bool {
    if f.is_map() || f.is_list() {
        return true;
    }
    match f.kind() {
        Kind::Message(_) | Kind::Bool => false,
        Kind::String | Kind::Bytes | Kind::Enum(_) => true,
        Kind::Double
        | Kind::Float
        | Kind::Int32
        | Kind::Int64
        | Kind::Uint32
        | Kind::Uint64
        | Kind::Sint32
        | Kind::Sint64
        | Kind::Fixed32
        | Kind::Fixed64
        | Kind::Sfixed32
        | Kind::Sfixed64 => true,
    }
}

#[test]
fn every_field_that_can_be_wrong_has_a_validation_rule() {
    let pool = pool();
    let (rule, behavior) = (
        ext(&pool, "buf.validate.field"),
        ext(&pool, "google.api.field_behavior"),
    );
    let mut missing = vec![];
    let mut checked = 0;
    for msg in pool
        .all_messages()
        .filter(|m| is_ours(m.full_name()) && !m.is_map_entry())
    {
        for f in msg.fields() {
            if !needs_rule(&f) {
                continue;
            }
            checked += 1;
            let o = f.options();
            let output_only = o
                .get_extension(&behavior)
                .as_list()
                .is_some_and(|l| l.iter().any(|v| v.as_enum_number() == Some(3)));
            let exempt = NO_RULE_NEEDED
                .iter()
                .any(|(name, _)| *name == f.full_name());
            if !o.has_extension(&rule) && !output_only && !exempt {
                missing.push(f.full_name().to_owned());
            }
        }
    }
    assert!(
        checked > 50,
        "only {checked} fields checked; the test would pass vacuously"
    );
    assert!(missing.is_empty(), "fields without a buf.validate rule (add one, mark OUTPUT_ONLY, or justify in NO_RULE_NEEDED):\n{missing:#?}");
}

fn public_methods(pool: &DescriptorPool) -> Vec<prost_reflect::MethodDescriptor> {
    pool.services()
        .filter(|s| s.full_name().starts_with("tributary.") && s.full_name().contains(".v1."))
        .flat_map(|s| s.methods().collect::<Vec<_>>())
        .collect()
}

fn rule_of(
    f: &FieldDescriptor,
    rule: &ExtensionDescriptor,
) -> Option<prost_reflect::DynamicMessage> {
    f.options().get_extension(rule).as_message().cloned()
}

#[test]
fn every_list_pages_filters_and_orders_the_same_way() {
    let pool = pool();
    let rule = ext(&pool, "buf.validate.field");
    let mut problems = vec![];
    let mut lists = 0;
    for m in public_methods(&pool)
        .into_iter()
        .filter(|m| m.name().starts_with("List"))
    {
        lists += 1;
        let (req, res) = (m.input(), m.output());
        for field in ["page_size", "page_token", "filter", "order_by"] {
            if req.get_field_by_name(field).is_none() {
                problems.push(format!("{}: request has no {field}", m.full_name()));
            }
        }
        if res.get_field_by_name("next_page_token").is_none() {
            problems.push(format!(
                "{}: response has no next_page_token",
                m.full_name()
            ));
        }
        // The server cap is a validation rule on page_size: a bound the client cannot exceed.
        let capped = req
            .get_field_by_name("page_size")
            .and_then(|f| rule_of(&f, &rule))
            .and_then(|r| r.get_field_by_name("int32").map(|v| v.into_owned()))
            .and_then(|v| v.as_message().cloned())
            .is_some_and(|i| i.has_field_by_name("lte") || i.has_field_by_name("lt"));
        if !capped {
            problems.push(format!("{}: page_size has no upper bound", m.full_name()));
        }
    }
    assert!(
        lists >= 10,
        "only {lists} lists found; the test would pass vacuously"
    );
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn every_mutation_carries_a_request_id_and_every_update_an_etag_and_mask() {
    let pool = pool();
    let http = ext(&pool, "google.api.http");
    let mut problems = vec![];
    let mut mutations = 0;
    for m in public_methods(&pool) {
        let reads = m
            .options()
            .get_extension(&http)
            .as_message()
            .is_some_and(|h| h.has_field_by_name("get"));
        // A dry run composes and stores nothing.
        if reads || m.name() == "PreviewNodeConfig" {
            continue;
        }
        mutations += 1;
        if m.input().get_field_by_name("request_id").is_none() {
            problems.push(format!("{}: no request_id", m.full_name()));
        }
        if m.name().starts_with("Update") {
            if m.input().get_field_by_name("update_mask").is_none() {
                problems.push(format!("{}: no update_mask", m.full_name()));
            }
            let etag = m
                .input()
                .fields()
                .filter_map(|f| f.kind().as_message().cloned())
                .any(|msg| msg.get_field_by_name("etag").is_some());
            if !etag && m.input().get_field_by_name("etag").is_none() {
                problems.push(format!("{}: nothing carries an etag", m.full_name()));
            }
        }
    }
    assert!(mutations >= 10, "only {mutations} mutations found");
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn no_repeated_field_of_a_public_response_is_unbounded() {
    let pool = pool();
    let rule = ext(&pool, "buf.validate.field");
    let mut problems = vec![];
    let mut checked = 0;
    for m in public_methods(&pool) {
        for f in m.output().fields().filter(FieldDescriptor::is_list) {
            checked += 1;
            let bounded = rule_of(&f, &rule)
                .and_then(|r| r.get_field_by_name("repeated").map(|v| v.into_owned()))
                .and_then(|v| v.as_message().cloned())
                .is_some_and(|r| r.has_field_by_name("max_items"));
            if !bounded {
                problems.push(f.full_name().to_owned());
            }
        }
    }
    assert!(checked >= 8, "only {checked} repeated fields found");
    assert!(
        problems.is_empty(),
        "repeated response fields without max_items:\n{problems:#?}"
    );
}
