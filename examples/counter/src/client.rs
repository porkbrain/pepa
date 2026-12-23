//! A client to try the service with, no part of it: a service copied from this
//! program leaves this file and its `add` command out.

use std::net::TcpStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pepa_example_counter::{CounterAnswer, CounterCommand, CounterDelta};
use pepa_frames::{PROTOCOL_PARAM, UnixMillis};
use pepa_primitives::{CallerId, IdempotencyKey, Timestamp};
use serde_json::{Value, json};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned, crypto};
use tungstenite::{ClientRequestBuilder, Message};
use uuid::Uuid;

use crate::conf::PROTOCOL;
use crate::{Config, Result};

/// Adds `delta` to `caller`'s total, printing every frame up to the reply, and
/// returns the answer.
pub(crate) fn add(config: &Path, caller: CallerId, delta: CounterDelta) -> Result<CounterAnswer> {
    let config = Config::read(config)?;
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(&config.certificate)?)?;
    let provider = Arc::new(crypto::aws_lc_rs::default_provider());
    let tls = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::IpAddress(config.listen.ip().into());
    let stream = StreamOwned::new(
        ClientConnection::new(Arc::new(tls), name)?,
        TcpStream::connect(config.listen)?,
    );
    let url = format!("wss://{}/?{PROTOCOL_PARAM}={PROTOCOL}", config.listen);
    let request = ClientRequestBuilder::new(url.parse()?)
        .with_header("Authorization", format!("Bearer {caller}"));
    let (mut socket, _) = tungstenite::client(request, stream)?;

    loop {
        let message = match socket.read()? {
            Message::Text(text) => text,
            Message::Close(frame) => return Err(format!("closed: {frame:?}").into()),
            _ => continue,
        };
        println!("{message}");
        let frame: Value = serde_json::from_str(&message)?;
        if let Some(welcome) = frame.get("welcome") {
            // Keyed by the service's time, as it refuses a key too old or too
            // far ahead.
            let now: UnixMillis = serde_json::from_value(welcome["now"].clone())?;
            let request = json!({
                "request": {
                    "req_id": 1,
                    "idempotency_key": new_key(now.into()),
                    "command": CounterCommand::Add(delta),
                }
            });
            socket.send(Message::text(request.to_string()))?;
        } else if let Some(reply) = frame.get("reply") {
            let answer = reply.get("ok").ok_or_else(|| format!("refused: {reply}"))?;
            let answer = serde_json::from_value(answer.clone())?;
            socket.close(None)?;
            return Ok(answer);
        }
    }
}

/// Unique across processes and repeated calls in one process; a browser or
/// network client draws these bytes from a CSPRNG.
fn new_key(now: Timestamp) -> Uuid {
    static NEXT_KEY_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = NEXT_KEY_SEQ.fetch_add(1, Ordering::Relaxed).to_be_bytes();
    let mut unique = [0; 10];
    unique[..4].copy_from_slice(&std::process::id().to_be_bytes());
    unique[4..].copy_from_slice(&seq[2..]);
    Uuid::from_bytes(IdempotencyKey::v7(now, unique).into())
}
