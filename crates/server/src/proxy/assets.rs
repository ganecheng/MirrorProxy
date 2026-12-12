use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, Method},
    response::Response,
};
use reqwest::Url;
use url::form_urlencoded;

use super::ProxyError;
use crate::AppState;

const POLYHAVEN_PREFIX: &str = "/assets/polyhaven/";
const AMBIENTCG_GET: &str = "/assets/ambientcg/get";
const POLYHAVEN_ROOTS: &[&str] = &["HDRIs/", "Textures/", "Models/"];
const POLYHAVEN_EXTENSIONS: &[&str] = &[
    "hdr", "exr", "jpg", "jpeg", "png", "webp", "fbx", "obj", "blend", "gltf", "glb", "usd",
    "usdz", "mtlx", "zip",
];
// ambientCG answers `get?file=...` with a redirect to its own download CDN. The
// host is static and operator-vetted, so it may be followed even when a global
// outbound proxy resolves the redirect itself. Keep it limited to HTTPS/443.
const AMBIENTCG_REDIRECT_HOSTS: &[&str] = &["acg-download.struffelproductions.com"];
const MAX_PATH_CHARS: usize = 1024;
const MAX_FILE_NAME_CHARS: usize = 128;

pub async fn root(State(state): State<AppState>) -> Result<Response, ProxyError> {
    if !state.config().is_enabled("assets") {
        return Err(ProxyError::Disabled("assets"));
    }
    Response::builder()
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(
            "MirrorProxy read-only 3D asset cache\n\
             Poly Haven: /assets/polyhaven/<HDRIs|Textures|Models>/<path>\n\
             ambientCG:  /assets/ambientcg/get?file=<name>.zip\n",
        ))
        .map_err(|_| ProxyError::InvalidHeader)
}

pub async fn polyhaven(
    State(state): State<AppState>,
    request: axum::extract::Request,
) -> Result<Response, ProxyError> {
    let config = state.config();
    if !config.is_enabled("assets") {
        return Err(ProxyError::Disabled("assets"));
    }
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return Err(ProxyError::MethodNotAllowed);
    }
    let path = request
        .uri()
        .path()
        .strip_prefix(POLYHAVEN_PREFIX)
        .ok_or(ProxyError::InvalidUrl)?;
    let url = polyhaven_url(&config.upstreams.polyhaven, path, request.uri().query())?;
    if config.upstream_auth_for(&url).is_some() {
        return Err(ProxyError::InvalidUrl);
    }
    let ttl_override = asset_ttl_override(&config);
    let headers = public_download_headers(request.headers());
    super::forward_with_ttl_and_redirects(
        &state,
        request.method().clone(),
        url,
        &headers,
        ttl_override,
        &[],
    )
    .await
}

pub async fn ambientcg(
    State(state): State<AppState>,
    request: axum::extract::Request,
) -> Result<Response, ProxyError> {
    let config = state.config();
    if !config.is_enabled("assets") {
        return Err(ProxyError::Disabled("assets"));
    }
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return Err(ProxyError::MethodNotAllowed);
    }
    if request.uri().path() != AMBIENTCG_GET {
        return Err(ProxyError::UnsupportedTarget);
    }
    let file = ambientcg_file(request.uri().query())?;
    let url = ambientcg_url(&config.upstreams.ambientcg, &file)?;
    if config.upstream_auth_for(&url).is_some() {
        return Err(ProxyError::InvalidUrl);
    }
    let ttl_override = asset_ttl_override(&config);
    let headers = public_download_headers(request.headers());
    super::forward_with_ttl_and_redirects(
        &state,
        request.method().clone(),
        url,
        &headers,
        ttl_override,
        AMBIENTCG_REDIRECT_HOSTS,
    )
    .await
}

fn public_download_headers(headers: &HeaderMap) -> HeaderMap {
    let mut headers = headers.clone();
    headers.remove(header::AUTHORIZATION);
    headers.remove(header::COOKIE);
    headers
}

fn asset_ttl_override(config: &crate::config::Config) -> Option<u64> {
    (config.cache.asset_ttl_secs > 0).then_some(config.cache.asset_ttl_secs)
}

fn polyhaven_url(base: &str, path: &str, query: Option<&str>) -> Result<Url, ProxyError> {
    if query.is_some() {
        return Err(ProxyError::InvalidUrl);
    }
    let decoded = decode_path(path)?;
    if decoded.len() > MAX_PATH_CHARS
        || decoded.contains(['\\', '%', '?', '#'])
        || decoded.chars().any(char::is_control)
        || decoded
            .chars()
            .any(|value| !value.is_ascii_alphanumeric() && !matches!(value, '/' | '.' | '_' | '-'))
        || decoded
            .split('/')
            .any(|segment| segment.is_empty() || matches!(segment, "." | ".."))
    {
        return Err(ProxyError::InvalidUrl);
    }
    if !POLYHAVEN_ROOTS
        .iter()
        .any(|root| decoded.starts_with(root))
    {
        return Err(ProxyError::UnsupportedTarget);
    }
    let extension = decoded
        .rsplit_once('.')
        .map(|(_, extension)| extension)
        .unwrap_or_default();
    if !POLYHAVEN_EXTENSIONS
        .iter()
        .any(|allowed| extension.eq_ignore_ascii_case(*allowed))
    {
        return Err(ProxyError::UnsupportedTarget);
    }
    let mut url = Url::parse(super::select_upstream(base)?).map_err(|_| ProxyError::InvalidUrl)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ProxyError::InvalidUrl);
    }
    url.set_path(&format!("{}/{}", url.path().trim_end_matches('/'), decoded));
    url.set_query(None);
    Ok(url)
}

fn ambientcg_file(query: Option<&str>) -> Result<String, ProxyError> {
    let Some(query) = query else {
        return Err(ProxyError::InvalidUrl);
    };
    let mut pairs = form_urlencoded::parse(query.as_bytes());
    let (key, value) = pairs.next().ok_or(ProxyError::InvalidUrl)?;
    if key.as_ref() != "file" || pairs.next().is_some() {
        return Err(ProxyError::InvalidUrl);
    }
    let file = value.into_owned();
    if file.is_empty()
        || file.len() > MAX_FILE_NAME_CHARS
        || file.starts_with('.')
        || !file.to_ascii_lowercase().ends_with(".zip")
        || !file
            .chars()
            .all(|value| value.is_ascii_alphanumeric() || matches!(value, '.' | '_' | '-'))
    {
        return Err(ProxyError::InvalidUrl);
    }
    Ok(file)
}

fn ambientcg_url(base: &str, file: &str) -> Result<Url, ProxyError> {
    let mut url = Url::parse(super::select_upstream(base)?).map_err(|_| ProxyError::InvalidUrl)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ProxyError::InvalidUrl);
    }
    url.set_path(&format!("{}/get", url.path().trim_end_matches('/')));
    url.set_query(Some(&format!("file={file}")));
    Ok(url)
}

fn decode_path(path: &str) -> Result<String, ProxyError> {
    let mut bytes = Vec::with_capacity(path.len());
    let mut input = path.bytes();
    while let Some(byte) = input.next() {
        bytes.push(if byte == b'%' {
            let high = input.next().and_then(|value| (value as char).to_digit(16));
            let low = input.next().and_then(|value| (value as char).to_digit(16));
            match (high, low) {
                (Some(high), Some(low)) => (high * 16 + low) as u8,
                _ => return Err(ProxyError::InvalidUrl),
            }
        } else {
            byte
        });
    }
    String::from_utf8(bytes).map_err(|_| ProxyError::InvalidUrl)
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLYHAVEN_BASE: &str = "https://dl.polyhaven.org/file/ph-assets";
    const AMBIENTCG_BASE: &str = "https://ambientcg.com";

    #[test]
    fn polyhaven_maps_locked_asset_paths() {
        assert_eq!(
            polyhaven_url(
                POLYHAVEN_BASE,
                "HDRIs/hdr/4k/kloofendal_48d_partly_cloudy_puresky_4k.hdr",
                None,
            )
            .unwrap()
            .as_str(),
            "https://dl.polyhaven.org/file/ph-assets/HDRIs/hdr/4k/kloofendal_48d_partly_cloudy_puresky_4k.hdr"
        );
        assert_eq!(
            polyhaven_url(
                POLYHAVEN_BASE,
                "Models/fbx/2k/food_apple_01/food_apple_01_2k.fbx",
                None,
            )
            .unwrap()
            .as_str(),
            "https://dl.polyhaven.org/file/ph-assets/Models/fbx/2k/food_apple_01/food_apple_01_2k.fbx"
        );
        assert_eq!(
            polyhaven_url(POLYHAVEN_BASE, "Textures/jpg/1k/rock_01/rock_01_diff_1k.jpg", None)
                .unwrap()
                .as_str(),
            "https://dl.polyhaven.org/file/ph-assets/Textures/jpg/1k/rock_01/rock_01_diff_1k.jpg"
        );
    }

    #[test]
    fn polyhaven_rejects_traversal_unknown_roots_and_queries() {
        for path in [
            "",
            "HDRIs/../secret.hdr",
            "HDRIs/%2e%2e/secret.hdr",
            "Textures/..%2fsecret.jpg",
            "HDRIs//empty.hdr",
            "HDRIs/./secret.hdr",
            "Other/secret.hdr",
            "HDRIs/secret.exe",
            "HDRIs/secret",
            "HDRIs/secret.hdr?token=1",
            "HDRIs/secret hdr.hdr",
        ] {
            assert!(
                polyhaven_url(POLYHAVEN_BASE, path, None).is_err(),
                "{path} must be rejected"
            );
        }
        assert!(
            polyhaven_url(POLYHAVEN_BASE, "HDRIs/hdr/1k/test.hdr", Some("token=1")).is_err()
        );
    }

    #[test]
    fn ambientcg_maps_the_documented_download_parameter() {
        assert_eq!(
            ambientcg_url(AMBIENTCG_BASE, "Ground054_1K-JPG.zip")
                .unwrap()
                .as_str(),
            "https://ambientcg.com/get?file=Ground054_1K-JPG.zip"
        );
        assert_eq!(
            ambientcg_file(Some("file=Ground054_2K-JPG.zip"))
                .unwrap(),
            "Ground054_2K-JPG.zip"
        );
    }

    #[test]
    fn ambientcg_rejects_paths_extra_parameters_and_non_zip_files() {
        for query in [
            None,
            Some(""),
            Some("name=Ground054_1K-JPG.zip"),
            Some("file="),
            Some("file=Ground054_1K-JPG.zip&token=1"),
            Some("file=Ground054_1K-JPG.zip&file=other.zip"),
            Some("file=..%2fsecret.zip"),
            Some("file=Ground054_1K-JPG"),
            Some("file=Ground054_1K-JPG.tar.gz"),
            Some("file=.hidden.zip"),
            Some("file=Ground054_1K-JPG.zip/evil.zip"),
        ] {
            assert!(ambientcg_file(query).is_err(), "{query:?} must be rejected");
        }
    }
}
