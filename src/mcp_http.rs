//! Authenticated Streamable HTTP adapter. The daemon remains a local Unix service.
use anyhow::{ensure, Context, Result};
use axum::{
    extract::{Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    Router,
};
use rmcp::transport::streamable_http_server::{
    session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
};
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    io::Read,
    net::SocketAddr,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};
use subtle::ConstantTimeEq;

pub struct Options {
    pub listen: SocketAddr,
    pub token_file: PathBuf,
    pub allowed_hosts: Vec<String>,
    pub allowed_origins: Vec<String>,
    pub allow_remote_http: bool,
}

/// What one bearer token may do. A token line without scopes keeps full access.
#[derive(Clone, PartialEq, Eq)]
struct Scopes {
    read: bool,
    submit: bool,
    cancel: bool,
    /// Run probes: a command on a host at once, outside the queue and its rules.
    probe: bool,
    /// Labels a submission may carry; "*" allows any.
    labels: Vec<String>,
}
impl Scopes {
    fn full() -> Self {
        Self {
            read: true,
            submit: true,
            cancel: true,
            probe: true,
            labels: vec!["*".into()],
        }
    }
    fn parse(raw: &str) -> Result<Self> {
        let mut s = Self {
            read: false,
            submit: false,
            cancel: false,
            probe: false,
            labels: Vec::new(),
        };
        for scope in raw.split(',').map(str::trim).filter(|x| !x.is_empty()) {
            match scope {
                "read" => s.read = true,
                "submit" => s.submit = true,
                "cancel" => s.cancel = true,
                "probe" => s.probe = true,
                _ => match scope.strip_prefix("label:") {
                    Some(label) if !label.is_empty() => s.labels.push(label.into()),
                    _ => anyhow::bail!(
                        "unknown token scope {scope:?}; use read, submit, cancel, probe or label:<name>"
                    ),
                },
            }
        }
        Ok(s)
    }
    fn may_label(&self, label: &str) -> bool {
        self.labels.iter().any(|l| l == "*" || l == label)
    }
}

/// Scope a JSON-RPC message needs: tools/call is checked per tool; everything else
/// (initialize, tools/list, notifications) needs only a valid token.
fn authorize(scopes: &Scopes, body: &[u8]) -> std::result::Result<(), String> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Ok(()); // Not JSON: rmcp rejects it.
    };
    let messages = match value {
        serde_json::Value::Array(items) => items,
        single => vec![single],
    };
    for m in messages {
        if m["method"] != "tools/call" {
            continue;
        }
        let tool = m["params"]["name"].as_str().unwrap_or("");
        let (needed, allowed) = match tool {
            "fleetq_submit" | "fleetq_check" => ("submit", scopes.submit),
            "fleetq_cancel" => ("cancel", scopes.cancel),
            "fleetq_probe" => ("probe", scopes.probe),
            "fleetq_status" | "fleetq_jobs" | "fleetq_queues" | "fleetq_logs" | "fleetq_wait"
            | "fleetq_wait_many" | "fleetq_result" | "fleetq_explain" => ("read", scopes.read),
            // Deny by default: a new tool must be classified before tokens can call it.
            _ => return Err(format!("tool {tool} is not available over HTTP")),
        };
        if !allowed {
            return Err(format!("token lacks the {needed} scope for {tool}"));
        }
        if needed == "submit" {
            for label in m["params"]["arguments"]["labels"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|l| l.as_str())
            {
                if !scopes.may_label(label) {
                    return Err(format!("token lacks scope label:{label}"));
                }
            }
        }
    }
    Ok(())
}

// Never derive Debug: credentials must not enter diagnostics.
struct Tokens(Vec<([u8; 32], Scopes)>);
impl Tokens {
    fn load(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .context("open MCP token file")?;
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file()
                && metadata.uid() == unsafe { libc::geteuid() }
                && metadata.mode() & 0o077 == 0,
            "MCP token file must be a regular owner-only file owned by this user"
        );
        let mut raw = String::new();
        file.take(16385)
            .read_to_string(&mut raw)
            .context("read MCP token file")?;
        ensure!(raw.len() <= 16384, "MCP token file exceeds 16KiB");
        Self::parse(&raw)
    }
    fn parse(raw: &str) -> Result<Self> {
        let mut keys = Vec::new();
        for line in raw.lines().filter(|s| !s.trim().is_empty()) {
            let (token, scopes) = match line.split_once(char::is_whitespace) {
                Some((token, scopes)) => (token, Scopes::parse(scopes)?),
                None => (line, Scopes::full()),
            };
            ensure!((32..=256).contains(&token.len()) && token.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-'),
                "each MCP token must be 32..256 URL-safe characters; generate random tokens, one per line, optionally followed by scopes");
            keys.push((Sha256::digest(token.as_bytes()).into(), scopes));
        }
        ensure!(
            !keys.is_empty() && keys.len() <= 64,
            "MCP token file requires 1..64 tokens"
        );
        Ok(Self(keys))
    }
    /// The scopes of the presented bearer token, or None when it is not valid.
    fn verify(&self, headers: &HeaderMap) -> Option<Scopes> {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let value = values.next()?;
        if values.next().is_some() {
            return None;
        }
        let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("Bearer") || !(32..=256).contains(&token.len()) {
            return None;
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        // Compare against every key in constant time; keep the match's scopes.
        let mut found = None;
        for (key, scopes) in &self.0 {
            if bool::from(key.ct_eq(&digest)) {
                found = Some(scopes.clone());
            }
        }
        found
    }
}

type Verifier = Arc<RwLock<Option<Tokens>>>;
#[derive(PartialEq, Eq)]
struct Origin(String, String, u16);
fn origin(raw: &str) -> Option<Origin> {
    let uri: axum::http::Uri = raw.parse().ok()?;
    let scheme = uri.scheme_str()?;
    let authority = uri.authority()?.as_str();
    let explicit_port = if authority.starts_with('[') {
        !authority.ends_with(']')
    } else {
        authority.contains(':')
    };
    if !matches!(scheme, "http" | "https")
        || uri.path() != "/"
        || uri.query().is_some()
        || authority.contains('@')
        || raw.contains('#')
        || (explicit_port && uri.port_u16().is_none())
    {
        return None;
    }
    Some(Origin(
        scheme.into(),
        uri.host()?.to_ascii_lowercase(),
        uri.port_u16()
            .unwrap_or(if scheme == "https" { 443 } else { 80 }),
    ))
}
struct Gate {
    tokens: Verifier,
    origins: Vec<Origin>,
}
async fn authenticate(State(gate): State<Arc<Gate>>, request: Request, next: Next) -> Response {
    let mut origins = request.headers().get_all(header::ORIGIN).iter();
    if let Some(value) = origins.next() {
        let parsed = value.to_str().ok().and_then(origin);
        if origins.next().is_some() || !parsed.is_some_and(|o| gate.origins.contains(&o)) {
            return (
                StatusCode::FORBIDDEN,
                [(header::CACHE_CONTROL, "no-store")],
                "Forbidden origin\n",
            )
                .into_response();
        }
    }
    let scopes = gate
        .tokens
        .read()
        .ok()
        .and_then(|keys| keys.as_ref().and_then(|k| k.verify(request.headers())));
    let mut response = if let Some(scopes) = scopes {
        let (parts, body) = request.into_parts();
        match axum::body::to_bytes(body, 1024 * 1024).await {
            Err(_) => (StatusCode::PAYLOAD_TOO_LARGE, "Request body too large\n").into_response(),
            Ok(bytes) => match authorize(&scopes, &bytes) {
                Err(why) => (StatusCode::FORBIDDEN, format!("Forbidden: {why}\n")).into_response(),
                Ok(()) => {
                    next.run(Request::from_parts(parts, axum::body::Body::from(bytes)))
                        .await
                }
            },
        }
    } else {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer realm=\"fleetq\"")],
            "Unauthorized\n",
        )
            .into_response()
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub fn run(socket: PathBuf, umask: u32, options: Options) -> Result<()> {
    ensure!(options.listen.ip().is_loopback() || options.allow_remote_http,
        "non-loopback plaintext HTTP requires --allow-remote-http; prefer loopback with SSH or an HTTPS reverse proxy");
    let tokens: Verifier = Arc::new(RwLock::new(Some(Tokens::load(&options.token_file)?)));
    for host in &options.allowed_hosts {
        ensure!(
            !host.contains('*') && host.parse::<axum::http::uri::Authority>().is_ok(),
            "invalid --allowed-host authority"
        );
    }
    for allowed_origin in &options.allowed_origins {
        let uri: axum::http::Uri = allowed_origin.parse().context("invalid --allowed-origin")?;
        ensure!(
            origin(allowed_origin).is_some()
                && matches!(uri.scheme_str(), Some("https" | "http"))
                && uri.host().is_some()
                && uri.port_u16().is_some()
                && uri.path() == "/"
                && uri.query().is_none(),
            "--allowed-origin requires scheme, host and explicit port, without path/query"
        );
    }
    let adapter = crate::mcp::Adapter::new(socket, crate::client::inherited_env()?, umask);
    // All HTTP clients share this adapter's session; it lives as long as the adapter.
    adapter.keep_session_alive();
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async move {
        let gate = Arc::new(Gate { tokens: tokens.clone(), origins: options.allowed_origins.iter().filter_map(|s| origin(s)).collect() });
        let mut config = StreamableHttpServerConfig::default().enforce_origin_validation();
        config.legacy_session_mode = false; // No bearer/session cross-client ownership ambiguity.
        config.json_response = true;
        config.allowed_origins = options.allowed_origins;
        config.allowed_hosts.extend(options.allowed_hosts);
        config.max_request_body_bytes = 1024 * 1024;
        let service = StreamableHttpService::new(move || Ok(adapter.clone()), Arc::new(LocalSessionManager::default()), config);
        let app = Router::new().route_service("/mcp", service)
            .layer(middleware::from_fn_with_state(gate, authenticate));
        let listener = tokio::net::TcpListener::bind(options.listen).await?;
        eprintln!("fleetq MCP HTTP listening on http://{}/mcp (bearer token required)", listener.local_addr()?);
        if !options.listen.ip().is_loopback() {
            eprintln!("warning: this listener uses plaintext HTTP; protect network traffic with a trusted encrypted transport");
        }
        let mut reload = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        tokio::spawn(async move {
            while reload.recv().await.is_some() {
                let replacement = match Tokens::load(&options.token_file) {
                    Ok(value) => { eprintln!("MCP bearer tokens reloaded"); Some(value) }
                    Err(e) => { eprintln!("MCP token reload failed; all new requests denied: {e:#}"); None }
                };
                if let Ok(mut keys) = tokens.write() { *keys = replacement; }
            }
        });
        tokio::select! {
            result = axum::serve(listener, app) => { result?; }
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn origin_validation_is_strict() {
        assert!(origin("https://trusted.example") == origin("https://trusted.example:443"));
        for invalid in [
            "null",
            "https://user@trusted.example",
            "https://trusted.example:bad",
            "https://trusted.example/path",
            "https://trusted.example#fragment",
        ] {
            assert!(origin(invalid).is_none(), "{invalid}");
        }
    }
    #[test]
    fn scoped_tokens_limit_tools_and_labels() {
        let reader = "r".repeat(40);
        let pusher = "p".repeat(40);
        let keys =
            Tokens::parse(&format!("{reader} read\n{pusher} read,submit,label:push\n")).unwrap();
        let scopes = |t: &str| {
            let mut h = HeaderMap::new();
            h.insert(
                header::AUTHORIZATION,
                format!("Bearer {t}").parse().unwrap(),
            );
            keys.verify(&h).unwrap()
        };
        let call = |tool: &str, labels: serde_json::Value| {
            serde_json::to_vec(
                &serde_json::json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":tool,"arguments":{"labels":labels}}}),
            )
            .unwrap()
        };
        let (r, p) = (scopes(&reader), scopes(&pusher));
        assert!(authorize(&r, &call("fleetq_status", serde_json::json!([]))).is_ok());
        assert!(authorize(&r, &call("fleetq_submit", serde_json::json!([]))).is_err());
        assert!(authorize(&r, &call("fleetq_cancel", serde_json::json!([]))).is_err());
        assert!(authorize(&r, &call("fleetq_check", serde_json::json!([]))).is_err());
        assert!(authorize(&p, &call("fleetq_check", serde_json::json!(["billed"]))).is_err());
        assert!(authorize(&p, &call("fleetq_check", serde_json::json!(["push"]))).is_ok());
        assert!(authorize(&p, &call("fleetq_future_tool", serde_json::json!([]))).is_err());
        assert!(authorize(&p, &call("fleetq_submit", serde_json::json!(["push"]))).is_ok());
        assert!(authorize(&p, &call("fleetq_submit", serde_json::json!(["billed"]))).is_err());
        assert!(authorize(&r, br#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#).is_ok());
        assert!(Tokens::parse(&format!("{reader} root")).is_err());
    }
    #[test]
    fn a_probe_needs_the_probe_scope() {
        let (full, reader, prober) = ("f".repeat(40), "r".repeat(40), "q".repeat(40));
        let keys = Tokens::parse(&format!(
            "{full}\n{reader} read,submit,label:*\n{prober} read,probe\n"
        ))
        .unwrap();
        let scopes = |t: &str| {
            let mut h = HeaderMap::new();
            h.insert(
                header::AUTHORIZATION,
                format!("Bearer {t}").parse().unwrap(),
            );
            keys.verify(&h).unwrap()
        };
        let call = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fleetq_probe","arguments":{"argv":["uptime"]}}}"#;
        assert_eq!(authorize(&scopes(&full), call), Ok(()));
        assert_eq!(authorize(&scopes(&prober), call), Ok(()));
        // Submitting jobs with any label does not reach a host directly.
        assert_eq!(
            authorize(&scopes(&reader), call),
            Err("token lacks the probe scope for fleetq_probe".into())
        );
    }
    #[test]
    fn token_validation_and_private_file() {
        let key = "a".repeat(43);
        let keys = Tokens::parse(&format!("{key}\n{}\n", "b".repeat(43))).unwrap();
        let mut headers = HeaderMap::new();
        assert!(keys.verify(&headers).is_none());
        headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {key}").parse().unwrap(),
        );
        assert!(keys.verify(&headers) == Some(Scopes::full()));
        headers.append(
            header::AUTHORIZATION,
            format!("Bearer {key}").parse().unwrap(),
        );
        assert!(keys.verify(&headers).is_none());
        for value in ["", "short", &"x ".repeat(32)] {
            assert!(Tokens::parse(value).is_err());
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tokens");
        std::fs::write(&path, key).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Tokens::load(&path).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(Tokens::load(&path).is_ok());
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(Tokens::load(&link).is_err());
    }
}
