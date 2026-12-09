use crate::model::{Envelope, JobState, Request, Response};
use anyhow::{ensure, Context as _, Result};
use std::{
    io::{BufRead, BufReader, Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

pub const RESPONSE_LIMIT: u64 = 64 * 1024 * 1024;

/// Shared wire helpers keep CLI and MCP validation/error decoding identical.
pub fn encode_request(request: Request) -> Result<Vec<u8>> {
    let mut data = serde_json::to_vec(&Envelope {
        version: 1,
        request,
    })?;
    ensure!(data.len() <= 4 * 1024 * 1024, "request exceeds 4MiB");
    data.push(b'\n');
    Ok(data)
}

#[derive(Debug)]
pub enum RpcError {
    Api(crate::model::ApiError),
    Protocol(String),
}
impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Api(e) => write!(f, "{}: {}", e.code, e.message),
            Self::Protocol(e) => f.write_str(e),
        }
    }
}
impl std::error::Error for RpcError {}

pub fn decode_response(line: &[u8]) -> std::result::Result<serde_json::Value, RpcError> {
    let protocol = |e: &str| RpcError::Protocol(e.into());
    if line.last() != Some(&b'\n') {
        return Err(protocol(
            "incomplete server response; outcome may be unknown",
        ));
    }
    let r: Response = serde_json::from_slice(line)
        .map_err(|e| protocol(&format!("invalid server response: {e}")))?;
    if r.version != 1 {
        return Err(protocol("unsupported response version"));
    }
    if !r.ok {
        return Err(match r.error {
            Some(e) => RpcError::Api(e),
            None => protocol("missing API error"),
        });
    }
    match r.data {
        Some(v) if v.is_object() => Ok(v),
        Some(_) => Err(protocol("API response data must be an object")),
        None => Err(protocol("missing API response data")),
    }
}

pub fn inherited_env() -> Result<std::collections::BTreeMap<String, String>> {
    std::env::vars_os()
        .map(|(k, v)| {
            Ok((
                k.into_string()
                    .map_err(|_| anyhow::anyhow!("non-UTF8 environment key"))?,
                v.into_string()
                    .map_err(|_| anyhow::anyhow!("non-UTF8 environment value"))?,
            ))
        })
        .collect()
}

/// Connect, waiting while the daemon's listen queue is full: macOS refuses `connect` at once
/// then (ECONNREFUSED or EAGAIN; Linux blocks). Nothing was sent, so any request may retry.
/// A missing socket fails at once; a refused one is retried for up to 60 s.
pub fn connect(socket: &Path) -> Result<UnixStream> {
    let since = std::time::Instant::now();
    let mut pause = Duration::from_millis(20);
    loop {
        match UnixStream::connect(socket) {
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::ConnectionRefused
                ) && since.elapsed() < Duration::from_secs(60) =>
            {
                std::thread::sleep(pause);
                pause = (pause * 2).min(Duration::from_secs(1));
            }
            other => {
                return other.with_context(|| {
                    format!("connect {}; start fleetq server first", socket.display())
                })
            }
        }
    }
}

pub fn rpc(socket: &Path, request: Request) -> Result<serde_json::Value> {
    rpc_within(socket, request, Duration::from_secs(30))
}
/// As `rpc`, for a request the daemon answers only after slow work on a host (archiving
/// or restoring a workspace): wait up to `patience` for the reply.
pub fn rpc_within(
    socket: &Path,
    request: Request,
    patience: Duration,
) -> Result<serde_json::Value> {
    let data = encode_request(request)?;
    let mut stream = connect(socket)?;
    stream.set_read_timeout(Some(patience))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    stream.write_all(&data)?;
    let mut line = Vec::new();
    BufReader::new(stream)
        .take(RESPONSE_LIMIT)
        .read_until(b'\n', &mut line)?;
    Ok(decode_response(&line)?)
}
/// How long a read-only call keeps retrying while the daemon is busy or restarting.
const RETRY_FOR: Duration = Duration::from_secs(300);

/// A read-only call (status, logs) that retries transport failures: a daemon that is busy,
/// restarting or upgrading does not end the caller's wait. API errors are not retried.
pub fn rpc_read(socket: &Path, request: impl Fn() -> Request) -> Result<serde_json::Value> {
    let since = std::time::Instant::now();
    loop {
        match rpc(socket, request()) {
            Err(e) if transient(&e) && since.elapsed() < RETRY_FOR => {
                std::thread::sleep(Duration::from_secs(1))
            }
            done => return done,
        }
    }
}

fn transient(e: &anyhow::Error) -> bool {
    use std::io::ErrorKind::*;
    e.chain().any(|c| {
        c.downcast_ref::<std::io::Error>().is_some_and(|io| {
            matches!(
                io.kind(),
                WouldBlock | TimedOut | ConnectionRefused | ConnectionReset | NotFound | BrokenPipe
            )
        }) || matches!(c.downcast_ref::<RpcError>(), Some(RpcError::Protocol(m)) if m.starts_with("incomplete server response"))
    })
}

pub fn wait(socket: &Path, id: &str) -> Result<serde_json::Value> {
    // The first call fails at once (a wrong socket, no daemon); later ones ride out restarts.
    let mut value = rpc(socket, Request::Status { id: id.into() })?;
    loop {
        if crate::wait_set::terminal(&value).unwrap_or(true) {
            return Ok(value);
        }
        std::thread::sleep(Duration::from_millis(250));
        value = rpc_read(socket, || Request::Status { id: id.into() })?;
    }
}
pub fn outcome_exit(value: &serde_json::Value) -> i32 {
    match value["state"].as_str().and_then(JobState::parse) {
        Some(JobState::Failed) => value["outcome"]["exit_code"]
            .as_i64()
            .map(|n| n.clamp(1, 255) as i32)
            .unwrap_or(1),
        Some(state) => state.exit_code().unwrap_or(126),
        None => 126,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    #[test]
    fn connect_waits_out_a_full_listen_queue() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sock");
        let listener = UnixListener::bind(&path).unwrap();
        // Fill the listen queue (macOS then refuses; Linux makes connect wait).
        let mut held = Vec::new();
        for _ in 0..512 {
            match UnixStream::connect(&path) {
                Ok(s) => held.push(s),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    break
                }
                Err(e) => panic!("{e}"),
            }
            if held.len() > 300 {
                break;
            }
        }
        let drain = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            for _ in 0..held.len() + 1 {
                let _ = listener.accept();
            }
        });
        assert!(connect(&path).is_ok());
        drain.join().unwrap();
    }
}
