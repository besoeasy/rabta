//! OpenAPI 3.1 description of the public API.
//!
//! The document is derived from the `#[utoipa::path]` attributes on the
//! handlers and from the wire DTOs in [`dto`](super::dto); this module only
//! composes the generated pieces. Paths are built from
//! [`routes`](super::routes), so renaming a route changes both the router and
//! this document.

use utoipa::OpenApi;

use super::routes;

/// The generated OpenAPI document for the public client API.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "Rabta API",
        version = routes::API_VERSION,
        description = "Signed-event relay with local content-addressed blobs. Clients canonicalize, hash, and sign envelopes; the node verifies signatures, stores opaque JSON, and expires data on a TTL. Every failure uses the Error schema."
    ),
    servers((url = routes::PREFIX, description = "This node.")),
    paths(
        super::events::list_get,
        super::events::publish,
        super::events::count_get,
        super::events::get_one,
        super::events::size,
        super::blob_get::get,
        super::blob_get::head,
        super::blobs_api::put,
        super::misc::health,
        super::misc::node,
        super::misc::api_index,
        serve,
    ),
    components(schemas(
        crate::error::ErrorBody,
        crate::types::EventId,
        crate::types::BlobHash,
        crate::types::OwnerKey,
        crate::types::Timestamp,
        super::dto::HealthResponse,
        super::dto::HealthError,
        super::dto::ApiIndex,
        super::dto::NodeIdentity,
        super::dto::EventEnvelope,
        super::dto::PublishResponse,
        super::dto::EventList,
        super::dto::EventCount,
        super::dto::EventSize,
        super::dto::BlobUploadResponse,
    )),
    tags(
        (name = "ops", description = "Liveness and monitoring."),
        (name = "events", description = "Signed event envelopes and queried listing."),
        (name = "blobs", description = "Raw content-addressed blob upload and download."),
        (name = "meta", description = "Machine-readable API description."),
    ),
)]
pub struct ApiDoc;

/// `GET /api/v1/openapi.json` — the generated document.
#[utoipa::path(
    get,
    path = routes::OPENAPI,
    tag = "meta",
    operation_id = "getOpenApi",
    summary = "OpenAPI description of this API",
    description = "This document. Paths are relative to the `/api/v1` server URL.",
    responses(
        (status = 200, description = "The OpenAPI 3.1 document.", body = serde_json::Value),
    ),
)]
pub async fn serve() -> axum::Json<utoipa::openapi::OpenApi> {
    axum::Json(spec())
}

/// Build the OpenAPI document from the canonical route constants.
pub fn spec() -> utoipa::openapi::OpenApi {
    ApiDoc::openapi()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn collect_refs<'a>(value: &'a Value, out: &mut Vec<&'a str>) {
        match value {
            Value::Object(map) => {
                for (key, child) in map {
                    if key == "$ref"
                        && let Some(reference) = child.as_str()
                    {
                        out.push(reference);
                    }
                    collect_refs(child, out);
                }
            }
            Value::Array(items) => {
                for child in items {
                    collect_refs(child, out);
                }
            }
            _ => {}
        }
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn type_matches(instance: &Value, ty: &str) -> bool {
        match ty {
            "object" => instance.is_object(),
            "array" => instance.is_array(),
            "string" => instance.is_string(),
            "integer" => instance.is_i64() || instance.is_u64(),
            "number" => instance.is_number(),
            "boolean" => instance.is_boolean(),
            "null" => instance.is_null(),
            _ => true,
        }
    }

    /// Minimal validator for the schema subset this spec uses ($ref, oneOf,
    /// type incl. type arrays, required, additionalProperties: false,
    /// properties, items) — enough to keep payloads honest without a
    /// validation dependency. Formats/enums/minimums are not checked.
    fn validate(instance: &Value, schema: &Value, root: &Value) -> Result<(), String> {
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            let pointer = reference
                .strip_prefix("#/")
                .unwrap_or_else(|| panic!("non-local reference {reference}"));
            let mut node = root;
            for part in pointer.split('/') {
                node = &node[part];
            }
            return validate(instance, node, root);
        }
        if let Some(one_of) = schema.get("oneOf").and_then(Value::as_array) {
            return if one_of
                .iter()
                .any(|branch| validate(instance, branch, root).is_ok())
            {
                Ok(())
            } else {
                Err(format!("no oneOf branch matched {instance}"))
            };
        }
        if let Some(types) = schema.get("type") {
            let ok = match types {
                Value::String(ty) => type_matches(instance, ty),
                Value::Array(ts) => ts
                    .iter()
                    .any(|t| t.as_str().is_some_and(|t| type_matches(instance, t))),
                _ => true,
            };
            if !ok {
                return Err(format!(
                    "type mismatch: instance {instance} vs schema {schema}"
                ));
            }
        }
        if let Value::Object(obj) = instance {
            if let Some(required) = schema.get("required").and_then(Value::as_array) {
                for req in required {
                    if let Some(key) = req.as_str()
                        && !obj.contains_key(key)
                    {
                        return Err(format!("missing required property {key}"));
                    }
                }
            }
            if let Some(Value::Object(props)) = schema.get("properties") {
                if schema.get("additionalProperties") == Some(&json!(false)) {
                    for key in obj.keys() {
                        if !props.contains_key(key) {
                            return Err(format!("additional property {key} not in schema"));
                        }
                    }
                }
                for (key, sub) in props {
                    if let Some(child) = obj.get(key) {
                        validate(child, sub, root)?;
                    }
                }
            }
        }
        if let Value::Array(items) = instance
            && let Some(item_schema) = schema.get("items")
        {
            for item in items {
                validate(item, item_schema, root)?;
            }
        }
        Ok(())
    }

    fn document() -> Value {
        serde_json::to_value(spec()).expect("the OpenAPI document serializes to JSON")
    }

    #[tokio::test]
    async fn node_payload_matches_schema() {
        let dir = temp_dir("openapi-node-payload");
        let cfg = crate::config::Config::test_cfg(dir.clone(), 1_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let state = crate::api::Node::new(cfg, db, identity, access.tracker);
        let axum::Json(payload) = crate::api::misc::node(axum::extract::State(state)).await;
        let payload = serde_json::to_value(payload).unwrap();

        let document = document();
        let schema = document["components"]["schemas"]["NodeIdentity"].clone();
        validate(&payload, &schema, &document).unwrap();

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn served_document_is_valid_json_with_expected_info() {
        let axum::Json(served) = serve().await;
        let document: Value =
            serde_json::from_str(&serde_json::to_string(&served).unwrap()).unwrap();

        assert_eq!(document["openapi"], "3.1.0");
        assert_eq!(document["info"]["title"], "Rabta API");
        assert_eq!(document["info"]["version"], routes::API_VERSION);
        assert_eq!(document["servers"][0]["url"], routes::PREFIX);
        assert!(
            document["paths"].as_object().is_some_and(|p| !p.is_empty()),
            "the served document has no paths"
        );
    }

    #[test]
    fn spec_covers_every_public_route_and_resolves_refs() {
        let document = document();
        assert_eq!(document["openapi"], "3.1.0");
        assert_eq!(routes::PREFIX, format!("/api/{}", routes::API_VERSION));
        assert_eq!(document["info"]["version"], routes::API_VERSION);
        assert_eq!(document["servers"][0]["url"], routes::PREFIX);

        let paths = document["paths"].as_object().expect("paths object");
        for route in [
            routes::HEALTH,
            routes::NODE,
            routes::EVENTS,
            routes::EVENTS_COUNT,
            routes::EVENT_BY_ID,
            routes::EVENT_SIZE,
            routes::BLOBS,
            routes::BLOB_BY_HASH,
            routes::OPENAPI,
        ] {
            let item = paths
                .get(route)
                .unwrap_or_else(|| panic!("missing path {route}"));
            assert!(
                item.as_object()
                    .is_some_and(|operations| !operations.is_empty()),
                "{route} has no operations"
            );
        }
        // The index is mounted at PREFIX; under the /api/v1 server URL it is
        // the document root.
        assert!(
            paths.contains_key("/"),
            "missing path for {}",
            routes::INDEX
        );

        // The peer protocol and metrics are internal: they must not appear in
        // the public spec, or agents reading the document will treat them as a
        // client API.
        assert!(
            !paths.contains_key(routes::SYNC),
            "{} must stay out of the public OpenAPI document",
            routes::SYNC
        );
        assert!(
            !paths.contains_key(routes::METRICS),
            "{} must stay out of the public OpenAPI document",
            routes::METRICS
        );

        let mut refs = Vec::new();
        collect_refs(&document, &mut refs);
        assert!(!refs.is_empty());
        for reference in refs {
            let pointer = reference
                .strip_prefix("#/")
                .unwrap_or_else(|| panic!("non-local reference {reference}"));
            let mut node = &document;
            for part in pointer.split('/') {
                node = node
                    .get(part)
                    .unwrap_or_else(|| panic!("unresolved reference {reference}"));
            }
        }
    }
}
