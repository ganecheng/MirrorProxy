use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, HeaderValue},
    response::Response,
};
use serde_json::json;

use crate::{proxy, AppState};

use super::ProxyError;

pub async fn index_root(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ProxyError> {
    let public_base_url = state.public_base_url(&headers);
    proxy_index_path(state, "config.json", None, public_base_url, None).await
}

pub async fn index(
    State(state): State<AppState>,
    Path(path): Path<String>,
    request: axum::extract::Request,
) -> Result<Response, ProxyError> {
    let query = request.uri().query().map(ToString::to_string);
    let public_base_url = state.public_base_url(request.headers());
    proxy_index_path(
        state,
        &path,
        query.as_deref(),
        public_base_url,
        Some(request),
    )
    .await
}

pub async fn download(
    State(state): State<AppState>,
    Path((krate, version)): Path<(String, String)>,
    request: axum::extract::Request,
) -> Result<Response, ProxyError> {
    let config = state.config();
    if !config.is_enabled("crates") {
        return Err(ProxyError::Disabled("crates"));
    }

    let krate = sanitize_segment(&krate)?;
    let version = sanitize_segment(&version)?;
    let path = format!("/api/v1/crates/{krate}/{version}/download");
    let url = proxy::build_url(&config.upstreams.crates_api, &path, request.uri().query())?;

    proxy::forward(&state, request.method().clone(), url, request.headers()).await
}

async fn proxy_index_path(
    state: AppState,
    path: &str,
    query: Option<&str>,
    public_base_url: String,
    request: Option<axum::extract::Request>,
) -> Result<Response, ProxyError> {
    let config = state.config();
    if !config.is_enabled("crates") {
        return Err(ProxyError::Disabled("crates"));
    }

    let clean_path = sanitize_index_path(path)?;
    if clean_path == "config.json" {
        let body = json!({
            "dl": format!("{public_base_url}/crates/api/v1/crates"),
            "api": public_base_url,
        });

        return Response::builder()
            .status(200)
            .header(header::CACHE_CONTROL, super::metadata_cache_value())
            .header(header::VARY, super::metadata_vary_value())
            .header(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )
            .body(Body::from(body.to_string()))
            .map_err(|_| ProxyError::InvalidHeader);
    }

    let upstream_path = format!("/{clean_path}");
    let url = proxy::build_url(&config.upstreams.crates_index, &upstream_path, query)?;
    let headers = request
        .as_ref()
        .map(|req| req.headers())
        .cloned()
        .unwrap_or_default();
    let method = request
        .as_ref()
        .map(|req| req.method().clone())
        .unwrap_or(axum::http::Method::GET);

    // A mirror keeps sparse-index metadata for `cache.index_ttl_secs` instead
    // of the short max-age its CDN advertises; `0` follows the upstream.
    let ttl_override = (config.cache.index_ttl_secs > 0).then_some(config.cache.index_ttl_secs);
    proxy::forward_with_ttl(&state, method, url, &headers, ttl_override).await
}

fn sanitize_index_path(path: &str) -> Result<String, ProxyError> {
    let path = path.trim_start_matches('/');
    if path.is_empty()
        || path.contains('\\')
        || path
            .split('/')
            .any(|part| part == "." || part == ".." || part.contains('\0'))
    {
        return Err(ProxyError::InvalidUrl);
    }
    Ok(path.to_string())
}

fn sanitize_segment(segment: &str) -> Result<String, ProxyError> {
    if segment.is_empty()
        || segment.contains('/')
        || segment.contains('\\')
        || segment == "."
        || segment == ".."
        || segment.contains('\0')
    {
        return Err(ProxyError::InvalidUrl);
    }
    Ok(segment.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use axum::body::Bytes;
    use axum::response::IntoResponse;
    use std::path::PathBuf;
    use std::sync::Arc;

    #[test]
    fn accepts_sparse_index_paths() {
        assert!(sanitize_index_path("config.json").is_ok());
        assert!(sanitize_index_path("ca/rg/cargo").is_ok());
        assert!(sanitize_index_path("3/s/serde").is_ok());
    }

    #[test]
    fn rejects_invalid_sparse_index_paths() {
        assert!(sanitize_index_path("../config.json").is_err());
        assert!(sanitize_index_path("ca\\rg\\cargo").is_err());
        assert!(sanitize_index_path("").is_err());
    }

    #[test]
    fn validates_download_segments() {
        assert!(sanitize_segment("serde").is_ok());
        assert!(sanitize_segment("1.0.0").is_ok());
        assert!(sanitize_segment("../serde").is_err());
    }

    /// Spawns a local upstream that answers a sparse-index document with
    /// `cache-control` but no `content-length`, the shape a CDN serves after
    /// transparent decompression, and counts the requests it received.
    async fn spawn_chunked_index_upstream(
        cache_control: &'static str,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>, tokio::task::JoinHandle<()>) {
        use axum::routing::any;

        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = Arc::clone(&requests);
        let app = axum::Router::new().fallback(any(move |headers: HeaderMap| {
            let observed = Arc::clone(&observed);
            async move {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let etag = headers
                    .get("if-none-match")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                if etag == "\"index\"" {
                    axum::http::StatusCode::NOT_MODIFIED.into_response()
                } else {
                    let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
                        Ok(Bytes::from_static(b"window-system-tier\n")),
                        Ok(Bytes::from_static(b"1.0.0\twindow-system\n")),
                    ];
                    (
                        axum::http::StatusCode::OK,
                        [
                            ("etag", "\"index\""),
                            ("cache-control", cache_control),
                            ("content-type", "text/plain"),
                        ],
                        axum::body::Body::from_stream(futures_util::stream::iter(chunks)),
                    )
                        .into_response()
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{address}/index"), requests, task)
    }

    async fn cache_test_state(config: Config) -> (AppState, PathBuf) {
        let directory =
            std::env::temp_dir().join(format!("mirrorproxy-index-cache-{}", uuid::Uuid::new_v4()));
        let mut config = config;
        config.cache.enabled = true;
        config.cache.directory = directory.display().to_string();
        (crate::test_app_state(config).await, directory)
    }

    #[tokio::test]
    async fn chunked_index_documents_are_cached_and_hit() {
        let (upstream, requests, task) = spawn_chunked_index_upstream("public,max-age=600").await;
        let mut config = Config::default();
        config.upstreams.crates_index = upstream.clone();
        config.cache.max_entry_mb = 1;
        let (state, directory) = cache_test_state(config).await;
        let url = reqwest::Url::parse(&format!("{upstream}/wi/nd/windows")).unwrap();

        let response = proxy::forward_with_ttl(
            &state,
            axum::http::Method::GET,
            url.clone(),
            &HeaderMap::new(),
            Some(24 * 60 * 60),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("window-system-tier"));

        // The streamed answer carries no content-length, yet it must be stored
        // so the next build reads it from disk instead of the upstream again.
        let response = proxy::forward_with_ttl(
            &state,
            axum::http::Method::GET,
            url.clone(),
            &HeaderMap::new(),
            Some(24 * 60 * 60),
        )
        .await
        .unwrap();
        assert_eq!(
            response
                .headers()
                .get("x-mirrorproxy-cache")
                .and_then(|value| value.to_str().ok()),
            Some("HIT")
        );
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);

        let (_, metadata_path) = crate::proxy::cache::cache_paths(&state.config().cache, &url)
            .expect("cache paths");
        let metadata: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&metadata_path).unwrap()).unwrap();
        assert_eq!(
            metadata["expires_at"].as_u64().unwrap()
                - metadata["stored_at"].as_u64().unwrap(),
            24 * 60 * 60,
            "the configured index TTL replaces the upstream max-age"
        );

        let _ = task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn index_ttl_zero_follows_upstream_max_age() {
        let (upstream, _, task) = spawn_chunked_index_upstream("public,max-age=600").await;
        let mut config = Config::default();
        config.upstreams.crates_index = upstream.clone();
        config.cache.max_entry_mb = 1;
        config.cache.index_ttl_secs = 0;
        let (state, directory) = cache_test_state(config).await;
        let url = reqwest::Url::parse(&format!("{upstream}/tr/ac/tracing")).unwrap();

        let response = proxy::forward_with_ttl(
            &state,
            axum::http::Method::GET,
            url.clone(),
            &HeaderMap::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let (_, metadata_path) = crate::proxy::cache::cache_paths(&state.config().cache, &url)
            .expect("cache paths");
        let metadata: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&metadata_path).unwrap()).unwrap();
        assert_eq!(
            metadata["expires_at"].as_u64().unwrap()
                - metadata["stored_at"].as_u64().unwrap(),
            600
        );

        let _ = task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }

    #[tokio::test]
    async fn oversize_chunked_answers_stream_through_uncached() {
        let app = axum::Router::new().fallback(|| async {
            let chunks: Vec<Result<Bytes, std::io::Error>> = vec![
                Ok(Bytes::from(vec![b'a'; 600 * 1024])),
                Ok(Bytes::from(vec![b'b'; 600 * 1024])),
            ];
            (
                axum::http::StatusCode::OK,
                [("cache-control", "public,max-age=600")],
                axum::body::Body::from_stream(futures_util::stream::iter(chunks)),
            )
                .into_response()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut config = Config::default();
        config.upstreams.crates_index = format!("http://{address}/index");
        config.cache.max_entry_mb = 1;
        let (state, directory) = cache_test_state(config).await;
        let url = reqwest::Url::parse(&format!("http://{address}/index/big/crate")).unwrap();

        let response = proxy::forward_with_ttl(
            &state,
            axum::http::Method::GET,
            url.clone(),
            &HeaderMap::new(),
            Some(24 * 60 * 60),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.len(), 1200 * 1024);
        assert!(
            crate::proxy::cache::cache_paths(&state.config().cache, &url)
                .and_then(|(_, metadata_path)| std::fs::read(metadata_path).ok())
                .is_none(),
            "an answer larger than the entry cap must not be cached"
        );

        let _ = task.abort();
        let _ = std::fs::remove_dir_all(directory);
    }
}
