use crate::{Bytes, HeaderMap, HttpClient, HttpError, Method};
#[cfg(any(feature = "json", feature = "form"))]
use crate::header;

#[cfg(any(feature = "json", feature = "json5"))]
use serde::de::DeserializeOwned;
#[cfg(any(feature = "json", feature = "form"))]
use serde::Serialize;

#[cfg(feature = "form")]
pub use serde_urlencoded;

#[cfg(feature = "json")]
fn body_snippet(body: &[u8]) -> String {
    const MAX: usize = 512;
    let s = String::from_utf8_lossy(&body[..body.len().min(MAX)]);
    s.replace('\n', "\\n")
}

/// A structured request for [`HttpClient`] send helpers.
///
/// Use:
/// - [`HttpRequest::empty`] for no-body requests
/// - `HttpRequest::json` for JSON bodies (feature: `json`)
/// - `HttpRequest::form_urlencoded` for form bodies (feature: `form`)
#[derive(Debug)]
pub struct HttpRequest<'a> {
    pub method: Method,
    /// Must start with '/' (enforced by `HttpClient::uri()`).
    pub path: &'a str,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl<'a> HttpRequest<'a> {
    /// Create a request with an empty body.
    pub fn empty(method: Method, path: &'a str, headers: HeaderMap) -> Self {
        Self {
            method,
            path,
            headers,
            body: Bytes::new(),
        }
    }

    /// Convenience constructor for a JSON request body.
    ///
    /// Requires crate feature: `json` (enabled by default).
    #[cfg(feature = "json")]
    pub fn json<T: Serialize>(
        method: Method,
        path: &'a str,
        mut headers: HeaderMap,
        value: &T,
    ) -> Result<Self, HttpError> {
        if !headers.contains_key(header::CONTENT_TYPE) {
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            );
        }
        let bytes = serde_json::to_vec(value).map_err(|e| HttpError::Json(e.to_string()))?;
        Ok(Self {
            method,
            path,
            headers,
            body: Bytes::from(bytes),
        })
    }

    /// Convenience constructor for `application/x-www-form-urlencoded`.
    ///
    /// Requires crate feature: `form` (enabled by default).
    #[cfg(feature = "form")]
    pub fn form_urlencoded<T: Serialize>(
        method: Method,
        path: &'a str,
        mut headers: HeaderMap,
        value: &T,
    ) -> Result<Self, HttpError> {
        if !headers.contains_key(header::CONTENT_TYPE) {
            headers.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/x-www-form-urlencoded"),
            );
        }
        let s =
            serde_urlencoded::to_string(value).map_err(|e| HttpError::UrlEncoded(e.to_string()))?;
        Ok(Self {
            method,
            path,
            headers,
            body: Bytes::from(s.into_bytes()),
        })
    }
}

impl HttpClient {
    /// Send a request and return:
    /// - status
    /// - headers
    /// - raw (compressed) bytes body
    pub async fn send(&self, req: HttpRequest<'_>) -> Result<(u16, HeaderMap, Bytes), HttpError> {
        self.request_bytes(req.method, req.path, req.headers, req.body)
            .await
    }

    /// Send and return decoded body bytes (`gzip`/`deflate`/`br` depending on enabled features).
    ///
    /// Decoded output is capped to the same configured max body size.
    pub async fn send_bytes_decoded(
        &self,
        req: HttpRequest<'_>,
    ) -> Result<(u16, HeaderMap, Bytes), HttpError> {
        let (status, mut headers, body) = self.send(req).await?;

        let decoded = crate::decode_content(&headers, body, self.max_body_bytes).await?;

        // If we decoded, returned body is identity-encoded.
        headers.remove(crate::header::CONTENT_ENCODING);
        headers.remove(crate::header::CONTENT_LENGTH);
        headers.remove(crate::header::TRANSFER_ENCODING);

        Ok((status, headers, decoded))
    }

    /// Send and parse JSON regardless of status code.
    ///
    /// Requires crate feature: `json` (enabled by default).
    #[cfg(feature = "json")]
    pub async fn send_json<T: DeserializeOwned>(
        &self,
        req: HttpRequest<'_>,
    ) -> Result<(u16, HeaderMap, T), HttpError> {
        let (status, headers, body) = self.send_bytes_decoded(req).await?;
        let parsed = serde_json::from_slice::<T>(&body).map_err(|e| {
            HttpError::Json(format!(
                "{e}; status={status}; body_snip={}",
                body_snippet(&body)
            ))
        })?;
        Ok((status, headers, parsed))
    }

    /// Send and parse JSON, but error on non-2xx.
    ///
    /// Requires crate feature: `json` (enabled by default).
    #[cfg(feature = "json")]
    pub async fn send_json_ok<T: DeserializeOwned>(
        &self,
        req: HttpRequest<'_>,
    ) -> Result<(HeaderMap, T), HttpError> {
        let (status, headers, body) = self.send_bytes_decoded(req).await?;
        if !(200..300).contains(&status) {
            return Err(HttpError::Status(status));
        }
        let parsed = serde_json::from_slice::<T>(&body).map_err(|e| {
            HttpError::Json(format!(
                "{e}; status={status}; body_snip={}",
                body_snippet(&body)
            ))
        })?;
        Ok((headers, parsed))
    }

    /// Send and parse JSON5 regardless of status code.
    ///
    /// Requires crate feature: `json5`.
    #[cfg(feature = "json5")]
    pub async fn send_json5<T: DeserializeOwned>(
        &self,
        req: HttpRequest<'_>,
    ) -> Result<(u16, HeaderMap, T), HttpError> {
        let (status, headers, body) = self.send_bytes_decoded(req).await?;
        let s = std::str::from_utf8(&body)
            .map_err(|e| HttpError::Decode(format!("response not utf-8: {e}; status={status}")))?;
        let parsed =
            json5::from_str::<T>(s).map_err(|e| HttpError::Json5(format!("{e}; status={status}")))?;
        Ok((status, headers, parsed))
    }

    /// Send and parse JSON5, but error on non-2xx.
    ///
    /// Requires crate feature: `json5`.
    #[cfg(feature = "json5")]
    pub async fn send_json5_ok<T: DeserializeOwned>(
        &self,
        req: HttpRequest<'_>,
    ) -> Result<(HeaderMap, T), HttpError> {
        let (status, headers, body) = self.send_bytes_decoded(req).await?;
        if !(200..300).contains(&status) {
            return Err(HttpError::Status(status));
        }
        let s = std::str::from_utf8(&body)
            .map_err(|e| HttpError::Decode(format!("response not utf-8: {e}; status={status}")))?;
        let parsed =
            json5::from_str::<T>(s).map_err(|e| HttpError::Json5(format!("{e}; status={status}")))?;
        Ok((headers, parsed))
    }
}
