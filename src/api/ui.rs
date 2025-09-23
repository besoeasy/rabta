//! Dashboard (web UI) serving: `GET /` and the embedded assets under
//! `/ui/`.
//!
//! Caching mechanism: content-versioned URLs, not timers on stable URLs.
//! The HTML shell is `no-store` — it is the freshness point, fetched on
//! every load — and it (plus every module import inside the served JS)
//! references assets as `/ui/<path>?v=<hash of the exact bytes served>`.
//! A changed asset is therefore a different URL, so versioned responses
//! are `public, max-age=31536000, immutable`: the bytes behind a
//! versioned URL never change, so they never need revalidation. A
//! deploy takes effect on the next page load, when the fresh shell
//! points at the new URLs.
//!
//! The shell also carries `<link rel="modulepreload">` hints for every
//! module reachable from `app.js` (derived from the import graph at
//! build time), so the browser fetches the whole graph in parallel
//! instead of waterfalling app → components → lib across round trips.
//! On repeat loads the hints simply hit the immutable cache.
//!
//! Fallbacks keep non-versioned requests correct: a bare `/ui/<path>`
//! (or a stale `?v=` that no longer matches) is served the current
//! bytes with a bounded three-day max-age and the usual ETag
//! revalidation, instead of pinning mutable bytes as immutable.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::response::IntoResponse;
use sha2::{Digest, Sha256};

/// Self-contained node status page (no external assets), embedded at build time.
pub const INDEX_HTML: &str = include_str!("../../ui/index.html");

/// Cache policy for a request whose `?v=` matches the hash of the bytes
/// served: the URL is content-addressed, so it can be kept for a year
/// and reloaded without revalidation (`immutable`).
pub(crate) const UI_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";

/// Cache policy for unversioned (or stale-versioned) requests: the URL
/// is mutable, so reuse is bounded to three days, with ETag
/// revalidation after that.
pub(crate) const UI_UNVERSIONED_CACHE_CONTROL: &str = "public, max-age=259200";

/// Every embedded asset, in the form `GET /ui/{path}` accepts the path.
const UI_ASSET_PATHS: &[&str] = &[
    "favicon.svg",
    "styles.css",
    "app.js",
    "lib/vue.js",
    "lib/format.js",
    "lib/store.js",
    "lib/copy.js",
    "lib/motion.js",
    "lib/sigil.js",
    "components/vitals-grid.js",
    "components/storage-panel.js",
    "components/eviction-watch.js",
    "components/sync-battery.js",
    "components/recent-events.js",
    "components/node-status.js",
    "components/protocol-strip.js",
    "components/shared-canvas.js",
    "components/agent-prompt.js",
    "components/node-sigil.js",
    "vendor/vue.global.prod.js",
    "vendor/tweetnacl.min.js",
];

/// `GET /` — self-contained HTML status page (UI only).
///
/// Always `no-store`: this shell is what points browsers at the current
/// versioned asset URLs, so it must never be served stale.
pub async fn index() -> axum::response::Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        ui_assets().html.as_str(),
    )
        .into_response()
}

/// Embedded dashboard assets at build time: `(content_type, raw bytes)`.
///
/// Everything the page needs ships inside the binary: Vue and tweetnacl
/// are vendored under `ui/vendor/`, never loaded from a CDN. These are
/// the *raw* bytes; modules are rewritten to versioned imports when
/// served (see [`ui_assets`]).
fn ui_asset_lookup(path: &str) -> Option<(&'static str, &'static [u8])> {
    match path {
        "favicon.svg" => Some((
            "image/svg+xml",
            include_bytes!("../../ui/favicon.svg"),
        )),
        "styles.css" => Some((
            "text/css; charset=utf-8",
            include_bytes!("../../ui/styles.css"),
        )),
        "app.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/app.js"),
        )),
        "lib/vue.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/vue.js"),
        )),
        "lib/format.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/format.js"),
        )),
        "lib/store.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/store.js"),
        )),
        "lib/copy.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/copy.js"),
        )),
        "lib/motion.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/motion.js"),
        )),
        "lib/sigil.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/sigil.js"),
        )),
        "components/vitals-grid.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/vitals-grid.js"),
        )),
        "components/storage-panel.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/storage-panel.js"),
        )),
        "components/eviction-watch.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/eviction-watch.js"),
        )),
        "components/sync-battery.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/sync-battery.js"),
        )),
        "components/recent-events.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/recent-events.js"),
        )),
        "components/node-status.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/node-status.js"),
        )),
        "components/protocol-strip.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/protocol-strip.js"),
        )),
        "components/shared-canvas.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/shared-canvas.js"),
        )),
        "components/agent-prompt.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/agent-prompt.js"),
        )),
        "components/node-sigil.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/node-sigil.js"),
        )),
        "vendor/vue.global.prod.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/vendor/vue.global.prod.js"),
        )),
        "vendor/tweetnacl.min.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/vendor/tweetnacl.min.js"),
        )),
        _ => None,
    }
}

/// Version token for one asset: the first 16 hex chars of the SHA-256 of
/// the bytes actually served. Hashing the *served* (rewritten) bytes is
/// what propagates changes transitively: if `lib/format.js` changes, the
/// version embedded in every importer changes, so `app.js` gets a new
/// version too and the fresh shell reaches the new bytes.
fn content_version(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))[..16].to_owned()
}

/// Strong validator for one served asset: quoted SHA-256 of its bytes.
fn ui_asset_etag(bytes: &[u8]) -> String {
    format!("\"{}\"", hex::encode(Sha256::digest(bytes)))
}

fn ui_etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let Some(im) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let bare = etag.trim_matches('"');
    im.split(',').any(|p| {
        let p = p.trim().strip_prefix("W/").unwrap_or(p.trim());
        p == "*" || p == etag || p == bare
    })
}

/// First-party modules get their imports rewritten; vendored classic
/// scripts (globals, no imports) and CSS (only a data-URI `url()`) are
/// served raw.
fn is_module(path: &str) -> bool {
    path.ends_with(".js") && !path.starts_with("vendor/")
}

/// Resolve a relative import specifier against the importer's path
/// (`components/x.js` + `../lib/vue.js` → `lib/vue.js`).
fn resolve_import(importer: &str, spec: &str) -> Option<String> {
    if !spec.starts_with("./") && !spec.starts_with("../") {
        return None;
    }
    let mut segments: Vec<&str> = match importer.rsplit_once('/') {
        Some((dir, _)) => dir.split('/').collect(),
        None => Vec::new(),
    };
    for part in spec.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                segments.pop()?;
            }
            other => segments.push(other),
        }
    }
    Some(segments.join("/"))
}

fn preceded_by_keyword(src: &str, quote_idx: usize, keyword: &str) -> bool {
    let trimmed = src[..quote_idx].trim_end_matches([' ', '\t']);
    let Some(before) = trimmed.strip_suffix(keyword) else {
        return false;
    };
    before
        .chars()
        .last()
        .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_' || c == '$'))
}

/// Static import specifiers in one module source, in the same
/// `from '<spec>'` / `import '<spec>'` sense [`rewrite_imports`] uses.
fn import_specifiers(src: &str) -> Vec<&str> {
    let mut specs = Vec::new();
    let mut i = 0;
    while i < src.len() {
        let ch = src[i..].chars().next().unwrap_or('\0');
        if (ch == '\'' || ch == '"')
            && (preceded_by_keyword(src, i, "from") || preceded_by_keyword(src, i, "import"))
            && let Some(end) = src[i + 1..].find(ch)
        {
            specs.push(&src[i + 1..i + 1 + end]);
            i += 1 + end + 1;
            continue;
        }
        i += ch.len_utf8();
    }
    specs
}

/// Every module reachable from the entry module, following the raw
/// import graph. Returned in [`UI_ASSET_PATHS`] order for deterministic
/// output. The entry itself is excluded: the shell loads it with a
/// plain module `<script>`, so preloading it would only duplicate.
fn reachable_module_preloads() -> Vec<String> {
    const ENTRY: &str = "app.js";
    let mut seen: HashSet<String> = HashSet::from([ENTRY.to_owned()]);
    let mut stack = vec![ENTRY.to_owned()];
    while let Some(path) = stack.pop() {
        let Some((_, raw)) = ui_asset_lookup(&path) else {
            continue;
        };
        let Ok(src) = std::str::from_utf8(raw) else {
            continue;
        };
        for spec in import_specifiers(src) {
            if let Some(resolved) = resolve_import(&path, spec)
                && is_module(&resolved)
                && seen.insert(resolved.clone())
            {
                stack.push(resolved);
            }
        }
    }
    UI_ASSET_PATHS
        .iter()
        .filter(|path| **path != ENTRY && seen.contains(**path))
        .map(|path| (*path).to_owned())
        .collect()
}

/// Rewrite static import specifiers (`from '<spec>'`, `import '<spec>'`)
/// in one module to versioned absolute URLs. The current UI uses only
/// `from '<relative>.js'` forms (see `ui/README.md`); anything else —
/// strings, comments, dynamic `import(` — is left untouched, and a
/// specifier that does not resolve to an embedded asset stays relative
/// (the tests assert none survive in the shipped UI).
fn rewrite_imports(
    importer: &str,
    src: &str,
    memo: &mut HashMap<String, Vec<u8>>,
    stack: &mut Vec<String>,
) -> String {
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < src.len() {
        let ch = src[i..].chars().next().unwrap_or('\0');
        if (ch == '\'' || ch == '"')
            && (preceded_by_keyword(src, i, "from") || preceded_by_keyword(src, i, "import"))
            && let Some(end) = src[i + 1..].find(ch)
        {
            let spec = &src[i + 1..i + 1 + end];
            let rewritten = resolve_import(importer, spec).and_then(|resolved| {
                let served = build_served(&resolved, memo, stack)?;
                Some(format!("/ui/{resolved}?v={}", content_version(&served)))
            });
            match rewritten {
                Some(url) => {
                    out.push(ch);
                    out.push_str(&url);
                    out.push(ch);
                    i += 1 + end + 1;
                    continue;
                }
                None => {
                    out.push(ch);
                    i += ch.len_utf8();
                    continue;
                }
            }
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Served bytes for one asset: raw, except first-party modules whose
/// imports are rewritten (recursively, so target versions hash the
/// target's served bytes). Memoized per build; a cycle resolves to
/// `None` and the specifier is left relative rather than looping.
fn build_served(
    path: &str,
    memo: &mut HashMap<String, Vec<u8>>,
    stack: &mut Vec<String>,
) -> Option<Vec<u8>> {
    if let Some(bytes) = memo.get(path) {
        return Some(bytes.clone());
    }
    if stack.iter().any(|p| p == path) {
        return None;
    }
    let (_, raw) = ui_asset_lookup(path)?;
    let served = if is_module(path) {
        match std::str::from_utf8(raw) {
            Ok(src) => {
                stack.push(path.to_owned());
                let rewritten = rewrite_imports(path, src, memo, stack);
                stack.pop();
                rewritten.into_bytes()
            }
            Err(_) => raw.to_vec(),
        }
    } else {
        raw.to_vec()
    };
    memo.insert(path.to_owned(), served.clone());
    Some(served)
}

struct ServedAsset {
    content_type: &'static str,
    bytes: Vec<u8>,
    etag: String,
    version: String,
}

struct UiAssets {
    /// The shell with every `/ui/…` reference versioned and
    /// `modulepreload` hints for the transitive module graph injected
    /// into `<head>`.
    html: String,
    assets: HashMap<String, ServedAsset>,
}

static UI_ASSETS: OnceLock<UiAssets> = OnceLock::new();

/// All assets in served form, built once per process: rewriting and
/// hashing ~300 KB stays off the request path.
fn ui_assets() -> &'static UiAssets {
    UI_ASSETS.get_or_init(build_ui_assets)
}

fn build_ui_assets() -> UiAssets {
    let mut memo: HashMap<String, Vec<u8>> = HashMap::new();
    let mut stack: Vec<String> = Vec::new();
    let mut assets: HashMap<String, ServedAsset> = HashMap::new();
    for path in UI_ASSET_PATHS {
        stack.clear();
        let (content_type, raw) = ui_asset_lookup(path).expect("listed asset must exist");
        let bytes = build_served(path, &mut memo, &mut stack).unwrap_or_else(|| raw.to_vec());
        let version = content_version(&bytes);
        let etag = ui_asset_etag(&bytes);
        assets.insert(
            (*path).to_owned(),
            ServedAsset {
                content_type,
                bytes,
                etag,
                version,
            },
        );
    }
    let mut html = INDEX_HTML.to_owned();
    for path in UI_ASSET_PATHS {
        let version = &assets[*path].version;
        html = html.replace(&format!("/ui/{path}"), &format!("/ui/{path}?v={version}"));
    }
    // Flatten the module waterfall: hint every reachable module (the
    // entry is loaded by its own <script> tag) so the browser starts
    // fetching components/lib while the shell is still parsing.
    let module_preloads = reachable_module_preloads();
    let hints: String = module_preloads
        .iter()
        .map(|path| {
            format!(
                "<link rel=\"modulepreload\" href=\"/ui/{path}?v={}\">\n",
                assets[path].version
            )
        })
        .collect();
    html = if html.contains("</head>") {
        html.replacen("</head>", &format!("{hints}</head>"), 1)
    } else {
        format!("{html}{hints}")
    };
    UiAssets { html, assets }
}

fn requested_version(uri: &Uri) -> Option<&str> {
    uri.query()?
        .split('&')
        .find_map(|pair| pair.strip_prefix("v="))
}

/// `GET /ui/{path}` — serve one embedded dashboard asset.
///
/// A request whose `?v=` matches the served bytes' version gets the
/// `immutable` year-long policy; any other request to the (mutable)
/// bare URL gets three days plus ETag revalidation.
pub async fn ui_asset(
    axum::extract::Path(path): axum::extract::Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> axum::response::Response {
    let assets = ui_assets();
    match assets.assets.get(&path) {
        Some(asset) => {
            let cache_control = if requested_version(&uri) == Some(asset.version.as_str()) {
                UI_CACHE_CONTROL
            } else {
                UI_UNVERSIONED_CACHE_CONTROL
            };
            let etag_value = header::HeaderValue::from_str(&asset.etag)
                .unwrap_or_else(|_| header::HeaderValue::from_static("\"\""));
            if ui_etag_matches(&headers, &asset.etag) {
                return axum::response::Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header(header::ETAG, etag_value)
                    .header(header::CACHE_CONTROL, cache_control)
                    .body(axum::body::Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, asset.content_type)
                .header(header::CACHE_CONTROL, cache_control)
                .header(header::ETAG, etag_value)
                .body(axum::body::Body::from(asset.bytes.as_slice()))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        None => crate::error::ApiError::not_found("no such asset").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn body_bytes(res: axum::response::Response) -> Vec<u8> {
        axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec()
    }

    async fn get(path: &str, uri: &str, headers: HeaderMap) -> axum::response::Response {
        ui_asset(
            axum::extract::Path(path.to_owned()),
            headers,
            uri.parse().unwrap(),
        )
        .await
    }

    #[test]
    fn resolve_import_handles_dot_dotdot_and_root() {
        assert_eq!(
            resolve_import("app.js", "./lib/store.js").as_deref(),
            Some("lib/store.js")
        );
        assert_eq!(
            resolve_import("components/vitals-grid.js", "../lib/vue.js").as_deref(),
            Some("lib/vue.js")
        );
        assert_eq!(
            resolve_import("lib/store.js", "./vue.js").as_deref(),
            Some("lib/vue.js")
        );
        assert_eq!(resolve_import("app.js", "../escape.js"), None);
        assert_eq!(resolve_import("app.js", "vue"), None);
    }

    /// The shell is the freshness point: `no-store`, and every asset
    /// reference in it versioned with the hash of the bytes served.
    #[tokio::test]
    async fn shell_is_no_store_and_references_versioned_assets() {
        let res = index().await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let html = String::from_utf8(body_bytes(res).await).unwrap();
        let assets = ui_assets();
        for path in [
            "styles.css",
            "vendor/vue.global.prod.js",
            "vendor/tweetnacl.min.js",
            "app.js",
        ] {
            let versioned = format!("/ui/{path}?v={}", assets.assets[path].version);
            assert!(html.contains(&versioned), "{path} not versioned in shell");
        }
    }

    /// The shell preloads exactly the modules reachable from `app.js`
    /// (entry excluded — its own `<script>` loads it), each once, with
    /// the served version, and the hints sit in `<head>` ahead of the
    /// module script so fetching starts during the initial parse.
    #[tokio::test]
    async fn shell_modulepreload_hints_cover_transitive_graph() {
        let html = String::from_utf8(body_bytes(index().await).await).unwrap();
        let assets = ui_assets();

        // Independently re-derive the reachable set from the raw import
        // graph (split-based, not the production specifier scanner).
        let mut reachable: HashSet<String> = HashSet::from(["app.js".to_owned()]);
        let mut stack = vec!["app.js".to_owned()];
        while let Some(path) = stack.pop() {
            let (_, raw) = ui_asset_lookup(&path).unwrap();
            let text = std::str::from_utf8(raw).unwrap();
            for spec in text.split("from '").skip(1) {
                let spec = spec.split('\'').next().unwrap();
                let resolved = resolve_import(&path, spec).unwrap();
                if reachable.insert(resolved.clone()) {
                    stack.push(resolved);
                }
            }
        }
        let expected: HashSet<&str> = reachable
            .iter()
            .filter(|p| p.as_str() != "app.js")
            .map(String::as_str)
            .collect();
        let preloads = reachable_module_preloads();
        let actual: HashSet<&str> = preloads.iter().map(String::as_str).collect();
        assert_eq!(actual, expected);
        assert_eq!(preloads.len(), expected.len());

        for path in &preloads {
            let needle = format!("/ui/{path}?v={}", assets.assets[path.as_str()].version);
            assert_eq!(html.matches(&needle).count(), 1, "{path}");
        }
        assert_eq!(
            html.matches("rel=\"modulepreload\"").count(),
            preloads.len()
        );

        let first_hint = html.find("modulepreload").expect("must hint");
        assert!(
            first_hint < html.find("</head>").unwrap(),
            "hints in <head>"
        );
        assert!(
            first_hint < html.find("<script type=\"module\"").unwrap(),
            "hints must precede the module script"
        );
    }

    /// Transitive versioning: no served module keeps a relative import,
    /// and the version embedded for a target equals the hash of that
    /// target's *served* bytes (so deep changes propagate to `app.js`).
    #[test]
    fn module_imports_are_rewritten_to_served_content_versions() {
        let assets = ui_assets();
        for (path, asset) in &assets.assets {
            if !is_module(path) {
                continue;
            }
            let served = std::str::from_utf8(&asset.bytes).unwrap();
            for relative in ["from './", "from '../", "from \"./", "from \"../"] {
                assert!(!served.contains(relative), "{path} keeps {relative}");
            }
            // The embedded token for each direct target must be the
            // target's served version as recorded in the asset table.
            let (_, raw) = ui_asset_lookup(path).unwrap();
            let raw_text = std::str::from_utf8(raw).unwrap();
            for spec in raw_text.split("from '").skip(1) {
                let spec = spec.split('\'').next().unwrap();
                let resolved = resolve_import(path, spec).unwrap();
                let needle = format!("/ui/{resolved}?v={}", assets.assets[&resolved].version);
                assert!(served.contains(&needle), "{path} missing {needle}");
            }
        }
        // The propagation chain in concrete terms: app.js embeds the
        // served hash of components/store, whose own hash covers vue.js.
        let app = std::str::from_utf8(&assets.assets["app.js"].bytes).unwrap();
        assert!(app.contains(&format!(
            "/ui/lib/store.js?v={}",
            assets.assets["lib/store.js"].version
        )));
    }

    #[tokio::test]
    async fn versioned_assets_are_immutable_unversioned_get_three_days() {
        let assets = ui_assets();
        for path in ["app.js", "styles.css", "vendor/vue.global.prod.js"] {
            let version = &assets.assets[path].version;

            // Matching ?v=: content-addressed URL, year-long immutable.
            let res = get(path, &format!("/ui/{path}?v={version}"), HeaderMap::new()).await;
            assert_eq!(res.status(), StatusCode::OK, "{path}");
            assert_eq!(
                res.headers().get(header::CACHE_CONTROL).unwrap(),
                "public, max-age=31536000, immutable",
                "{path}"
            );
            let etag = res.headers().get(header::ETAG).unwrap().clone();
            assert!(!body_bytes(res).await.is_empty(), "{path}");

            // ETag revalidation still applies (expiry, proxies, curl).
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_NONE_MATCH, etag);
            let res = get(path, &format!("/ui/{path}?v={version}"), headers).await;
            assert_eq!(res.status(), StatusCode::NOT_MODIFIED, "{path}");
            assert!(body_bytes(res).await.is_empty(), "{path}");

            // Bare or stale-version URLs are mutable: bounded three days.
            for uri in [format!("/ui/{path}"), format!("/ui/{path}?v=deadbeef")] {
                let res = get(path, &uri, HeaderMap::new()).await;
                assert_eq!(res.status(), StatusCode::OK, "{uri}");
                assert_eq!(
                    res.headers().get(header::CACHE_CONTROL).unwrap(),
                    "public, max-age=259200",
                    "{uri}"
                );
                assert!(!body_bytes(res).await.is_empty(), "{uri}");
            }
        }

        let missing = get("nope.js", "/ui/nope.js", HeaderMap::new()).await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn imports_stay_acyclic_and_resolvable() {
        // Every relative specifier in the shipped UI resolves to an
        // embedded asset — the rewrite (and the page) depends on it.
        let mut checked = 0;
        for path in UI_ASSET_PATHS {
            if !is_module(path) {
                continue;
            }
            let (_, raw) = ui_asset_lookup(path).unwrap();
            let text = std::str::from_utf8(raw).unwrap();
            for spec in text.split("from '").skip(1) {
                let spec = spec.split('\'').next().unwrap();
                let resolved = resolve_import(path, spec)
                    .unwrap_or_else(|| panic!("{path}: unresolvable specifier {spec}"));
                assert!(
                    ui_asset_lookup(&resolved).is_some(),
                    "{path}: missing asset {resolved}"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 42);
    }

    #[test]
    fn status_page_is_self_contained() {
        // No external origins: the page only uses assets served by this binary.
        for needle in [
            "https://unpkg.com",
            "cdn.jsdelivr",
            "cdnjs",
            "fonts.googleapis",
        ] {
            assert!(
                !INDEX_HTML.contains(needle),
                "index must not reference {needle}"
            );
        }
        assert!(INDEX_HTML.contains("/ui/vendor/vue.global.prod.js"));
        assert!(INDEX_HTML.contains("/ui/vendor/tweetnacl.min.js"));
        assert!(INDEX_HTML.contains("/ui/app.js"));
        assert!(INDEX_HTML.contains("/ui/styles.css"));

        // Every /ui/ reference in the page resolves to an embedded asset
        // (query stripped: served HTML carries `?v=` versions).
        let mut checked = 0;
        for part in INDEX_HTML.split("/ui/").skip(1) {
            let path = part.split(['"', '\'', ')']).next().unwrap_or("");
            let path = path.split('?').next().unwrap_or("");
            if path.is_empty() || path.contains('<') {
                continue;
            }
            assert!(
                ui_asset_lookup(path).is_some(),
                "missing embedded asset: /ui/{path}"
            );
            checked += 1;
        }
        assert!(checked >= 4);
    }
}
