//! # reqkit
//!
//! A production-focused, client-side HTTP requester built on **hyper + rustls**.
//!
//! reqkit aims to be a small, dependable building block for API clients:
//! - **HTTPS-only** client (prevents accidental downgrade)
//! - **HTTP/2 preferred**, HTTP/1.1 fallback
//! - Connection pooling for concurrent usage
//! - One IO timeout that covers **request + full body download**
//! - Hard caps for both downloaded bytes and decoded output bytes
//! - Content decoding for `gzip`, `deflate`, and `br` (Brotli)
//! - Convenience request constructors and response decoders (feature-gated)
//!
//! ## Quickstart
//! ```no_run
//! use reqkit::{HttpClient, HttpRequest, HeaderMap, Method};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), reqkit::HttpError> {
//!     let client = HttpClient::new_https("api.example.com")?;
//!     let req = HttpRequest::empty(Method::GET, "/v1/ping", HeaderMap::new());
//!     let (status, _headers, body) = client.send_bytes_decoded(req).await?;
//!     println!("status={status} body_len={}", body.len());
//!     Ok(())
//! }
//! ```
//!
//! ## Safety & hardening
//! - **No automatic retries** (retry policy is app-specific)
//! - **Body caps apply twice**:
//!   1) compressed download cap (streamed into memory), and
//!   2) decoded output cap (prevents decompression bombs)
//!
//! ## Feature flags
//! - `json` (default): enables JSON request bodies and JSON decode helpers
//! - `form` (default): enables x-www-form-urlencoded request bodies
//! - `gzip` (default): enables `gzip` and `deflate` content decoding
//! - `brotli` (default): enables `br` (Brotli) content decoding
//! - `json5`: enables JSON5 decode helpers
//!
//! ## Notes
//! - `HttpClient` is scoped to a single `host` and constructs `https://{host}{path}` URIs.
//! - `path` **must** start with `/`.
//!
//! ---
//! If you build an API-specific wrapper on top of reqkit, keep retry/backoff,
//! auth, and domain-specific error mapping in your wrapper layer.

pub mod request;

// ---- Re-exports for an ergonomic public API ----
//
// Consumers should be able to use reqkit without needing to add hyper/bytes explicitly.

pub use bytes::Bytes;

pub use hyper::header;
pub use hyper::header::{HeaderName, HeaderValue};
pub use hyper::{HeaderMap, Method, Uri};
pub use request::HttpRequest;

use bytes::{BufMut, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, Request, Response};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::TokioExecutor;
use std::error::Error;
use std::fmt;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// Errors returned by reqkit.
///
/// The variants aim to be useful both for logging and for application-level matching.
#[derive(Debug)]
pub enum HttpError {
    /// Invalid URI construction (typically a bad host or path).
    InvalidUri(String),

    /// Returned by `send_*_ok` helpers for non-2xx responses.
    Status(u16),

    /// IO timeout (covers request + full body download).
    Timeout,

    /// Response body exceeded configured cap.
    BodyTooLarge {
        /// Maximum permitted body size in bytes.
        limit_bytes: usize,
    },

    /// Content decoding failed (gzip/deflate/br).
    DecodeBody(String),

    /// JSON parsing error (feature: `json`).
    Json(String),

    /// JSON5 parsing error (feature: `json5`).
    Json5(String),

    /// Typed decoding error (serde mapping or related).
    Decode(String),

    /// x-www-form-urlencoded encoding error (feature: `form`).
    UrlEncoded(String),

    /// Hyper-util legacy client error.
    Client(hyper_util::client::legacy::Error),

    /// Hyper protocol error.
    Hyper(hyper::Error),

    /// IO error.
    Io(std::io::Error),

    /// TLS configuration / verifier error.
    Tls(String),
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUri(msg) => write!(f, "invalid uri: {msg}"),
            Self::Status(code) => write!(f, "http status: {code}"),
            Self::Timeout => f.write_str("timeout"),
            Self::BodyTooLarge { limit_bytes } => {
                write!(f, "response body too large (limit {limit_bytes} bytes)")
            }
            Self::DecodeBody(msg) => write!(f, "content decode failed: {msg}"),
            Self::Json(msg) => write!(f, "json parse error: {msg}"),
            Self::Json5(msg) => write!(f, "json5 parse error: {msg}"),
            Self::Decode(msg) => write!(f, "typed decode error: {msg}"),
            Self::UrlEncoded(msg) => write!(f, "urlencoded encode error: {msg}"),
            Self::Client(err) => write!(f, "http client error: {err}"),
            Self::Hyper(err) => write!(f, "hyper error: {err}"),
            Self::Io(err) => write!(f, "io error: {err}"),
            Self::Tls(msg) => write!(f, "tls error: {msg}"),
        }
    }
}

impl Error for HttpError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Client(err) => Some(err),
            Self::Hyper(err) => Some(err),
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<hyper_util::client::legacy::Error> for HttpError {
    fn from(err: hyper_util::client::legacy::Error) -> Self {
        Self::Client(err)
    }
}

impl From<hyper::Error> for HttpError {
    fn from(err: hyper::Error) -> Self {
        Self::Hyper(err)
    }
}

impl From<std::io::Error> for HttpError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

/// An HTTPS-only, host-scoped client capable of making requests with pooling, timeouts and body caps.
///
/// Create with [`HttpClient::new_https`].
#[derive(Clone)]
pub struct HttpClient {
    host: String,
    client: Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>,
    io_timeout: Duration,
    max_body_bytes: usize,
}

impl HttpClient {
    /// Default max download size (compressed AND decompressed output cap) = 50 MB.
    pub const DEFAULT_MAX_BODY_BYTES: usize = 50 * 1024 * 1024;

    /// Create an HTTPS-capable client for a specific host (e.g., `"api.example.com"`).
    ///
    /// Production properties:
    /// - HTTP/2 preferred, HTTP/1.1 fallback
    /// - Connection pooling for concurrent usage
    /// - Platform TLS verification (AIA/intermediate fetching like browsers) via `rustls-platform-verifier`
    pub fn new_https(host: impl Into<String>) -> Result<Self, HttpError> {
        let host = host.into();

        // Allow https scheme. Actual enforcement happens via `.https_only()`.
        let mut http = HttpConnector::new();
        http.enforce_http(false);

        let tls_config = platform_tls_config()?;

        let https = HttpsConnectorBuilder::new()
            .with_tls_config(tls_config)
            .https_only()
            .enable_http1()
            .enable_http2()
            .build();

        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(64)
            .build(https);

        Ok(Self {
            host,
            client,
            io_timeout: Duration::from_secs(60),
            max_body_bytes: Self::DEFAULT_MAX_BODY_BYTES,
        })
    }

    /// Return the configured host.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Set a single "IO timeout" that covers:
    /// - request send + response headers
    /// - full response body download/collection
    pub fn set_timeout(&mut self, d: Duration) {
        self.io_timeout = d;
    }

    /// Set max body size (bytes) for BOTH:
    /// - downloaded compressed bytes
    /// - decoded (decompressed) output bytes
    pub fn set_max_body_bytes(&mut self, max: usize) {
        self.max_body_bytes = max;
    }

    fn uri(&self, path_and_query: &str) -> Result<Uri, HttpError> {
        if !path_and_query.starts_with('/') {
            return Err(HttpError::InvalidUri(format!(
                "path_and_query must start with '/': {}",
                path_and_query
            )));
        }
        let full = format!("https://{}{}", self.host, path_and_query);
        full.parse::<Uri>().map_err(|_| HttpError::InvalidUri(full))
    }

    /// Low-level request helper returning raw bytes.
    ///
    /// Hardening:
    /// - Adds `Accept-Encoding: gzip, deflate, br` if not present
    /// - Adds a default `User-Agent` if not present
    /// - Caps download to `max_body_bytes`
    ///
    /// IMPORTANT: This crate does **not** retry requests.
    pub async fn request_bytes(
        &self,
        method: Method,
        path_and_query: &str,
        mut headers: HeaderMap,
        body: Bytes,
    ) -> Result<(u16, HeaderMap, Bytes), HttpError> {
        let uri = self.uri(path_and_query)?;

        if !headers.contains_key(header::ACCEPT_ENCODING)
            && let Some(enc) = default_accept_encoding()
        {
            headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static(enc));
        }

        if !headers.contains_key(header::USER_AGENT) {
            // "reqkit/<version>" at compile-time.
            const UA: &str = concat!("reqkit/", env!("CARGO_PKG_VERSION"));
            headers.insert(header::USER_AGENT, HeaderValue::from_static(UA));
        }

        async fn attempt(
            client: &Client<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>,
            io_timeout: Duration,
            max_body_bytes: usize,
            method: Method,
            uri: Uri,
            headers: HeaderMap,
            body: Bytes,
        ) -> Result<(u16, HeaderMap, Bytes), HttpError> {
            let deadline = Instant::now() + io_timeout;

            let mut builder = Request::builder().method(method).uri(uri);
            {
                let h = builder.headers_mut().expect("builder headers");
                *h = headers;
            }

            let req = builder
                .body(Full::new(body))
                .map_err(|e| HttpError::InvalidUri(e.to_string()))?;

            let resp: Response<Incoming> = match timeout_at(deadline, client.request(req)).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => return Err(HttpError::Client(e)),
                Err(_) => return Err(HttpError::Timeout),
            };

            let status = resp.status().as_u16();
            let headers = resp.headers().clone();

            let bytes = collect_limited(resp.into_body(), deadline, max_body_bytes).await?;
            Ok((status, headers, bytes))
        }

        attempt(
            &self.client,
            self.io_timeout,
            self.max_body_bytes,
            method,
            uri,
            headers,
            body,
        )
        .await
    }
}

fn default_accept_encoding() -> Option<&'static str> {
    match (cfg!(feature = "gzip"), cfg!(feature = "brotli")) {
        (true, true) => Some("gzip, deflate, br"),
        (true, false) => Some("gzip, deflate"),
        (false, true) => Some("br"),
        (false, false) => None,
    }
}

/// Collect an Incoming body into `Bytes` with an upper bound.
///
/// Deadline covers request + full body download.
async fn collect_limited(
    mut body: Incoming,
    deadline: Instant,
    max: usize,
) -> Result<Bytes, HttpError> {
    let fut = async move {
        let mut out = BytesMut::new();
        while let Some(frame) = body.frame().await {
            let frame = frame?;
            if let Some(chunk) = frame.data_ref() {
                if out.len().saturating_add(chunk.len()) > max {
                    return Err(HttpError::BodyTooLarge { limit_bytes: max });
                }
                out.put_slice(chunk);
            }
        }
        Ok::<Bytes, HttpError>(out.freeze())
    };

    match timeout_at(deadline, fut).await {
        Ok(r) => r,
        Err(_) => Err(HttpError::Timeout),
    }
}

/// Decode the response bytes according to `Content-Encoding`.
///
/// Supports: `gzip` / `deflate` (feature: `gzip`) and `br` (feature: `brotli`).
///
/// Safety:
/// - Caps the decoded output to `max_out`
/// - Runs in `spawn_blocking` because flate2/brotli decode paths are synchronous
pub async fn decode_content(
    headers: &HeaderMap,
    body: Bytes,
    max_out: usize,
) -> Result<Bytes, HttpError> {
    if body.is_empty() {
        return Ok(body);
    }

    let encs: Vec<String> = headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty() && t != "identity")
        .collect();

    if encs.is_empty() {
        return Ok(body);
    }

    #[cfg(not(any(feature = "gzip", feature = "brotli")))]
    {
        let _ = max_out;
        Err(HttpError::DecodeBody(format!(
            "unsupported content-encoding: {}",
            encs[0]
        )))
    }

    #[cfg(any(feature = "gzip", feature = "brotli"))]
    {
        let body_vec = body.to_vec();
        let res = tokio::task::spawn_blocking(move || {
            let mut cur = body_vec;

            for enc in encs.into_iter().rev() {
                cur = match enc.as_str() {
                    #[cfg(feature = "gzip")]
                    "gzip" => decode_gzip_limited(&cur, max_out)?,
                    #[cfg(feature = "gzip")]
                    "deflate" => decode_deflate_limited(&cur, max_out)?,
                    #[cfg(feature = "brotli")]
                    "br" => decode_brotli_limited(&cur, max_out)?,
                    other => {
                        return Err(HttpError::DecodeBody(format!(
                            "unsupported content-encoding: {other}"
                        )));
                    }
                };
            }

            Ok::<Vec<u8>, HttpError>(cur)
        })
        .await;

        match res {
            Ok(Ok(v)) => Ok(Bytes::from(v)),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(HttpError::DecodeBody(format!("decoder task failed: {e}"))),
        }
    }
}

#[cfg(feature = "gzip")]
fn decode_gzip_limited(input: &[u8], max_out: usize) -> Result<Vec<u8>, HttpError> {
    use flate2::read::GzDecoder;
    let mut dec = GzDecoder::new(input);
    read_to_end_limited(&mut dec, max_out)
}

#[cfg(feature = "gzip")]
fn decode_deflate_limited(input: &[u8], max_out: usize) -> Result<Vec<u8>, HttpError> {
    use flate2::read::{DeflateDecoder, ZlibDecoder};

    // "deflate" is usually zlib-wrapped, but sometimes raw DEFLATE is sent.
    let mut z = ZlibDecoder::new(input);
    match read_to_end_limited(&mut z, max_out) {
        Ok(v) => Ok(v),
        Err(_) => {
            let mut d = DeflateDecoder::new(input);
            read_to_end_limited(&mut d, max_out)
        }
    }
}

#[cfg(feature = "brotli")]
fn decode_brotli_limited(input: &[u8], max_out: usize) -> Result<Vec<u8>, HttpError> {
    use brotli::Decompressor;
    let mut dec = Decompressor::new(input, 4096);
    read_to_end_limited(&mut dec, max_out)
}

#[cfg(any(feature = "gzip", feature = "brotli"))]
fn read_to_end_limited<R: std::io::Read>(r: &mut R, max_out: usize) -> Result<Vec<u8>, HttpError> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];

    loop {
        let n = r
            .read(&mut buf)
            .map_err(|e| HttpError::DecodeBody(e.to_string()))?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > max_out {
            return Err(HttpError::BodyTooLarge {
                limit_bytes: max_out,
            });
        }
        out.extend_from_slice(&buf[..n]);
    }

    Ok(out)
}

/// Build a rustls `ClientConfig` that uses the OS/platform certificate verifier.
///
/// This is what makes "missing intermediate" sites work without user-provided PEMs.
fn platform_tls_config() -> Result<rustls::ClientConfig, HttpError> {
    use rustls::crypto::CryptoProvider;
    use rustls_platform_verifier::BuilderVerifierExt;

    let provider: std::sync::Arc<CryptoProvider> = if let Some(p) = CryptoProvider::get_default() {
        p.clone()
    } else {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        CryptoProvider::get_default()
            .ok_or_else(|| {
                HttpError::Tls("CryptoProvider still None after install_default()".into())
            })?
            .clone()
    };

    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| HttpError::Tls(format!("protocol versions init failed: {e:?}")))?;

    let cfg = builder
        .with_platform_verifier()
        .map_err(|e| HttpError::Tls(format!("with_platform_verifier failed: {e:?}")))?
        .with_no_client_auth();

    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_error_implements_standard_traits() {
        fn assert_error<T: Error + Send + Sync + 'static>() {}
        assert_error::<HttpError>();

        let io_err = HttpError::from(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "timed out",
        ));
        assert!(io_err.source().is_some());
        assert!(io_err.to_string().contains("io error"));

        assert!(HttpError::Timeout.source().is_none());
        assert_eq!(HttpError::Timeout.to_string(), "timeout");
        assert_eq!(
            HttpError::BodyTooLarge { limit_bytes: 128 }.to_string(),
            "response body too large (limit 128 bytes)"
        );
    }

    #[test]
    fn uri_validation_and_host_scoping() {
        let client = HttpClient::new_https("api.example.com").unwrap();
        assert_eq!(client.host(), "api.example.com");
        assert_eq!(
            client.uri("/v1/ping?ok=1").unwrap().to_string(),
            "https://api.example.com/v1/ping?ok=1"
        );
        assert!(matches!(
            client.uri("v1/ping"),
            Err(HttpError::InvalidUri(_))
        ));
    }

    #[tokio::test]
    async fn decode_content_identity_and_unsupported() {
        let headers = HeaderMap::new();
        let empty = decode_content(&headers, Bytes::new(), 1024).await.unwrap();
        assert!(empty.is_empty());

        let mut id_headers = HeaderMap::new();
        id_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("identity"));
        let raw = Bytes::from_static(b"plain");
        assert_eq!(
            decode_content(&id_headers, raw.clone(), 1024)
                .await
                .unwrap(),
            raw
        );

        let mut zstd_headers = HeaderMap::new();
        zstd_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("zstd"));
        assert!(matches!(
            decode_content(&zstd_headers, raw, 1024).await,
            Err(HttpError::DecodeBody(_))
        ));
    }

    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn decode_content_gzip_deflate_and_size_cap() {
        use flate2::Compression;
        use flate2::write::{GzEncoder, ZlibEncoder};
        use std::io::Write;

        let payload = b"hello gzip and deflate world!";

        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(payload).unwrap();
        let gz_bytes = Bytes::from(gz.finish().unwrap());

        let mut gz_headers = HeaderMap::new();
        gz_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert_eq!(
            decode_content(&gz_headers, gz_bytes.clone(), 1024)
                .await
                .unwrap()
                .as_ref(),
            payload
        );
        assert!(matches!(
            decode_content(&gz_headers, gz_bytes, 4).await,
            Err(HttpError::BodyTooLarge { limit_bytes: 4 })
        ));

        let mut zlib = ZlibEncoder::new(Vec::new(), Compression::default());
        zlib.write_all(payload).unwrap();
        let zlib_bytes = Bytes::from(zlib.finish().unwrap());

        let mut deflate_headers = HeaderMap::new();
        deflate_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("deflate"));
        assert_eq!(
            decode_content(&deflate_headers, zlib_bytes, 1024)
                .await
                .unwrap()
                .as_ref(),
            payload
        );
    }

    #[cfg(feature = "brotli")]
    #[tokio::test]
    async fn decode_content_brotli_and_size_cap() {
        use std::io::Write;

        let payload = b"hello brotli world!";
        let mut compressed = Vec::new();
        {
            let mut writer = brotli::CompressorWriter::new(&mut compressed, 4096, 4, 22);
            writer.write_all(payload).unwrap();
        }
        let br_bytes = Bytes::from(compressed);

        let mut br_headers = HeaderMap::new();
        br_headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("br"));
        assert_eq!(
            decode_content(&br_headers, br_bytes.clone(), 1024)
                .await
                .unwrap()
                .as_ref(),
            payload
        );
        assert!(matches!(
            decode_content(&br_headers, br_bytes, 4).await,
            Err(HttpError::BodyTooLarge { limit_bytes: 4 })
        ));
    }

    #[cfg(feature = "json")]
    #[test]
    fn request_json_sets_content_type_and_body() {
        #[derive(serde::Serialize)]
        struct Body {
            ok: bool,
        }

        let req = HttpRequest::json(Method::POST, "/v1/test", HeaderMap::new(), &Body { ok: true })
            .unwrap();
        assert_eq!(
            req.headers.get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(req.body.as_ref(), br#"{"ok":true}"#);
    }

    #[cfg(feature = "form")]
    #[test]
    fn request_form_urlencoded_sets_content_type_and_body() {
        #[derive(serde::Serialize)]
        struct Form {
            a: &'static str,
            b: u8,
        }

        let req = HttpRequest::form_urlencoded(
            Method::POST,
            "/v1/form",
            HeaderMap::new(),
            &Form { a: "hi", b: 2 },
        )
        .unwrap();
        assert_eq!(
            req.headers.get(header::CONTENT_TYPE).unwrap(),
            "application/x-www-form-urlencoded"
        );
        assert_eq!(req.body.as_ref(), b"a=hi&b=2");
    }
}
