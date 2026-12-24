# reqkit

[![Crates.io](https://img.shields.io/crates/v/reqkit.svg)](https://crates.io/crates/reqkit)
[![Docs.rs](https://docs.rs/reqkit/badge.svg)](https://docs.rs/reqkit)
[![License](https://img.shields.io/crates/l/reqkit.svg)](#license)

Production-focused client-side HTTP requester built on **hyper + rustls**.

`reqkit` is a small, host-scoped HTTPS client designed as a dependable building
block for API wrappers and HTTP integrations.

## Features

- **HTTPS-only client** via `rustls` (`aws_lc_rs` crypto provider) and `rustls-platform-verifier`
- **HTTP/2 preferred** with automatic HTTP/1.1 fallback
- **Connection pooling** (60s idle timeout, up to 64 idle connections per host)
- **Single IO timeout** (default 60s) covering request send, response headers, and full body download
- **Double body size caps** (default 50 MB / `HttpClient::DEFAULT_MAX_BODY_BYTES`) enforced on both the compressed download stream and the decoded output
- **Automatic content decoding** for `gzip`, `deflate`, and `br` (Brotli)
- **Sensible default headers**: adds `Accept-Encoding` for enabled compression features (`gzip, deflate` by default; `+ br` with `brotli`) and `User-Agent: reqkit/<version>` when not supplied by the caller
- **No automatic retries**: retry/backoff policy stays in your application layer
- **Lean dependency footprint**: No `thiserror` or `tokio`/`serde` proc-macros in library builds; compression and serialization helpers are feature-gated

## Installation

Add `reqkit` (and `tokio`) to your `Cargo.toml`:

```toml
[dependencies]
reqkit = "0.2.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

For a minimal core build without optional compression or serialization helpers:

```toml
[dependencies]
reqkit = { version = "0.2.0", default-features = false }
```

Or run:

```sh
cargo add reqkit tokio --features tokio/macros,tokio/rt-multi-thread
```

> **Note:** This crate uses Rust edition `2024` and requires Rust `1.85` or newer.

### Feature Flags

| Feature | Default | Description |
| :--- | :--- | :--- |
| `json` | Yes | Enables `HttpRequest::json`, `HttpClient::send_json`, and `HttpClient::send_json_ok` |
| `gzip` | Yes | Enables `gzip` and `deflate` response decoding (`flate2`) |
| `form` | No | Enables `HttpRequest::form_urlencoded` |
| `brotli` | No | Enables `br` (Brotli) response decoding (`brotli`) |
| `json5` | No | Enables `HttpClient::send_json5` and `HttpClient::send_json5_ok` |

## Quick Start

```rust
use reqkit::{HeaderMap, HttpClient, HttpError, HttpRequest, Method};

#[tokio::main]
async fn main() -> Result<(), HttpError> {
    let client = HttpClient::new_https("api.example.com")?;

    let req = HttpRequest::empty(Method::GET, "/v1/ping", HeaderMap::new());
    let (status, _headers, body) = client.send_bytes_decoded(req).await?;

    println!("status={status} len={}", body.len());
    Ok(())
}
```

## JSON & Form Requests

### Sending and decoding JSON

```rust
use reqkit::{HeaderMap, HttpClient, HttpError, HttpRequest, Method};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Serialize)]
struct CreateItem<'a> {
    name: &'a str,
}

#[derive(Deserialize)]
struct ItemResponse {
    id: String,
}

#[tokio::main]
async fn main() -> Result<(), HttpError> {
    let mut client = HttpClient::new_https("api.example.com")?;
    client.set_timeout(Duration::from_secs(15));
    client.set_max_body_bytes(8 * 1024 * 1024);

    let req = HttpRequest::json(
        Method::POST,
        "/v1/items",
        HeaderMap::new(),
        &CreateItem { name: "widget" },
    )?;

    let (_headers, item): (_, ItemResponse) = client.send_json_ok(req).await?;
    println!("created id={}", item.id);
    Ok(())
}
```

### Sending URL-encoded form data *(requires `form` feature)*

```rust
use reqkit::{HeaderMap, HttpClient, HttpError, HttpRequest, Method};
use serde::Serialize;

#[derive(Serialize)]
struct LoginForm<'a> {
    username: &'a str,
    password: &'a str,
}

#[tokio::main]
async fn main() -> Result<(), HttpError> {
    let client = HttpClient::new_https("auth.example.com")?;

    let req = HttpRequest::form_urlencoded(
        Method::POST,
        "/oauth/token",
        HeaderMap::new(),
        &LoginForm {
            username: "alice",
            password: "secret",
        },
    )?;

    let (status, _headers, _body) = client.send_bytes_decoded(req).await?;
    println!("status={status}");
    Ok(())
}
```

## API & Re-exports

- `HttpClient::new_https(host)` scopes the client to a single host and builds `https://{host}{path}` URIs. Request `path` values must start with `/`.
- `HttpClient::send` returns `(status, headers, raw_bytes)` without decompressing the body.
- `HttpClient::send_bytes_decoded` decompresses `gzip`, `deflate`, or `br` responses (bounded by `max_body_bytes`) and strips `Content-Encoding`, `Content-Length`, and `Transfer-Encoding` from the returned `HeaderMap`.
- `decode_content(&headers, body, max_out)` exposes the standalone response-body decoder.
- Common HTTP types are re-exported so callers do not need direct `hyper` or `bytes` dependencies: `Bytes`, `HeaderMap`, `HeaderName`, `HeaderValue`, `Method`, `Uri`, and `header`.

## Error Handling

All operations return `Result<_, HttpError>`:

| Variant | Meaning |
| :--- | :--- |
| `InvalidUri(String)` | Invalid host, path not starting with `/`, or request construction failure |
| `Status(u16)` | Non-2xx status code returned by `send_json_ok` or `send_json5_ok` |
| `Timeout` | Request or body download exceeded `io_timeout` |
| `BodyTooLarge { limit_bytes }` | Downloaded or decoded body exceeded `max_body_bytes` |
| `DecodeBody(String)` | Failed or unsupported `Content-Encoding` decoding |
| `Json(String)` | JSON serialization or deserialization failed (`json` feature) |
| `Json5(String)` | JSON5 parsing failed (`json5` feature) |
| `Decode(String)` | Non-UTF-8 response or typed value conversion failed (`json5` feature) |
| `UrlEncoded(String)` | Form serialization failed (`form` feature) |
| `Client(hyper_util::client::legacy::Error)` | Underlying connection or HTTP client error |
| `Hyper(hyper::Error)` | HTTP protocol error while reading response frames |
| `Io(std::io::Error)` | I/O error |
| `Tls(String)` | TLS or platform certificate verifier initialization error |

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.
