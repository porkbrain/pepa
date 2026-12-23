use std::path::Path;

use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{
    ClientConfig, ClientConnection, Connection, RootCertStore, ServerConnection,
};

use super::*;

/// A config of files in `dir`, which the test writes as it needs.
fn tls(dir: &Path) -> Tls {
    Tls {
        certificate: dir.join("cert.pem"),
        key: dir.join("key.pem"),
    }
}

/// A self-signed certificate and its key, both written.
fn certified(dir: &Path) -> Tls {
    let tls = tls(dir);
    let certified =
        rcgen::generate_simple_self_signed(["localhost".to_owned()]).expect("a certificate");
    std::fs::write(&tls.certificate, certified.cert.pem()).expect("write");
    std::fs::write(&tls.key, certified.signing_key.serialize_pem()).expect("write");
    tls
}

#[test]
fn a_missing_certificate_is_an_error_naming_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = tls(dir.path());
    assert!(matches!(
        tls.serve(),
        Err(TlsError::Read { path, .. }) if path == tls.certificate
    ));
}

#[test]
fn an_empty_certificate_file_holds_no_certificate() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = tls(dir.path());
    std::fs::write(&tls.certificate, "").expect("write");
    assert!(matches!(
        tls.serve(),
        Err(TlsError::NoCertificate { path }) if path == tls.certificate
    ));
}

#[test]
fn a_corrupt_certificate_pem_is_unreadable() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = certified(dir.path());
    std::fs::write(
        &tls.certificate,
        "-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n",
    )
    .expect("write");
    assert!(matches!(
        tls.serve(),
        Err(TlsError::Unreadable { path }) if path == tls.certificate
    ));
}

#[test]
fn a_missing_key_is_an_error_naming_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = certified(dir.path());
    std::fs::remove_file(&tls.key).expect("remove");
    assert!(matches!(
        tls.serve(),
        Err(TlsError::Read { path, .. }) if path == tls.key
    ));
}

#[test]
fn a_server_offers_h2_and_http1() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = certified(dir.path());
    let served = tls.serve().expect("served");
    assert_eq!(
        served.config.alpn_protocols,
        [b"h2".to_vec(), b"http/1.1".to_vec()]
    );
}

#[test]
fn a_key_of_another_certificate_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = certified(dir.path());
    let other =
        rcgen::generate_simple_self_signed(["localhost".to_owned()]).expect("a certificate");
    std::fs::write(&tls.key, other.signing_key.serialize_pem()).expect("write");
    assert!(matches!(tls.serve(), Err(TlsError::Rustls(_))));
}

#[test]
fn chain_expiry_uses_earliest_certificate_in_chain() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = tls(dir.path());

    let mut ca_params = rcgen::CertificateParams::new(["ca.local".to_owned()]).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.not_after = rcgen::date_time_ymd(2029, 1, 1);
    let ca_key = rcgen::KeyPair::generate().expect("ca key");
    let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
    let issuer = rcgen::Issuer::new(ca_params, ca_key);

    let mut leaf_params =
        rcgen::CertificateParams::new(["localhost".to_owned()]).expect("leaf params");
    leaf_params.not_after = rcgen::date_time_ymd(2031, 1, 1);
    let leaf_key = rcgen::KeyPair::generate().expect("leaf key");
    let leaf_cert = leaf_params
        .signed_by(&leaf_key, &issuer)
        .expect("leaf cert");

    let chain_pem = format!("{}{}", leaf_cert.pem(), ca_cert.pem());
    std::fs::write(&tls.certificate, chain_pem).expect("write chain");
    std::fs::write(&tls.key, leaf_key.serialize_pem()).expect("write key");

    let serving = tls.serve().expect("served");
    // 2029-01-01 is 21,550 days after 1970-01-01 (earlier than leaf's 2031-01-01).
    assert_eq!(
        serving.expires(),
        UNIX_EPOCH + Duration::from_hours(24 * 21_550)
    );
}

/// A certificate for localhost that expires at the start of `year`, and its
/// key, both written.
fn expiring(tls: &Tls, year: i32) -> CertificateDer<'static> {
    let mut params = rcgen::CertificateParams::new(["localhost".to_owned()]).expect("params");
    params.not_after = rcgen::date_time_ymd(year, 1, 1);
    let key = rcgen::KeyPair::generate().expect("a key");
    let cert = params.self_signed(&key).expect("a certificate");
    std::fs::write(&tls.certificate, cert.pem()).expect("write");
    std::fs::write(&tls.key, key.serialize_pem()).expect("write");
    cert.der().clone()
}

fn served(served: &Served) -> CertificateDer<'static> {
    served.certificate.current().key.cert[0].clone()
}

#[test]
fn a_reload_swaps_the_certificate_served_and_one_that_fails_keeps_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let tls = tls(dir.path());
    let first = expiring(&tls, 2030);
    let serving = tls.serve().expect("served");
    assert_eq!(served(&serving), first);
    let days = |days: u64| UNIX_EPOCH + Duration::from_hours(24 * days);
    // 2030-01-01 is 21,915 days after 1970-01-01, and 2031-01-01 365 more.
    assert_eq!(serving.expires(), days(21_915));

    let renewed = expiring(&tls, 2031);
    serving.reload().expect("reloaded");
    assert_eq!(served(&serving), renewed);
    assert_eq!(serving.expires(), days(21_915 + 365));

    std::fs::write(&tls.certificate, "").expect("write");
    assert!(matches!(
        serving.reload(),
        Err(TlsError::NoCertificate { .. })
    ));
    assert_eq!(served(&serving), renewed, "kept");
}

/// Hands `to` everything `from` has to send.
fn hand_over(from: &mut Connection, to: &mut Connection) {
    let mut sent = Vec::new();
    while from.wants_write() {
        from.write_tls(&mut sent).expect("written to memory");
    }
    let mut unread = sent.as_slice();
    while !unread.is_empty() {
        to.read_tls(&mut unread).expect("read from memory");
        to.process_new_packets().expect("a valid handshake");
    }
}

/// The certificate a client trusting `trusted` is sent in a new handshake.
fn sent_to_a_client(
    serving: &Served,
    trusted: &[CertificateDer<'static>],
) -> CertificateDer<'static> {
    let mut roots = RootCertStore::empty();
    for certificate in trusted {
        roots.add(certificate.clone()).expect("a root");
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::try_from("localhost").expect("a server name");
    let mut client =
        Connection::from(ClientConnection::new(Arc::new(config), name).expect("a client"));
    let mut server =
        Connection::from(ServerConnection::new(Arc::clone(&serving.config)).expect("a server"));
    while client.wants_write() || server.wants_write() {
        hand_over(&mut client, &mut server);
        hand_over(&mut server, &mut client);
    }
    assert!(!client.is_handshaking() && !server.is_handshaking());
    client.peer_certificates().expect("certificates")[0].clone()
}

#[test]
fn a_client_is_sent_the_first_certificate_and_after_a_reload_the_second() {
    let dir = tempfile::tempdir().expect("temp dir");
    let written = |tls: &Tls| CertificateDer::from_pem_file(&tls.certificate).expect("written");
    let tls = certified(dir.path());
    let first = written(&tls);
    let serving = tls.serve().expect("served");
    let second = written(&certified(dir.path()));
    assert_ne!(first, second);
    let trusted = [first.clone(), second.clone()];

    assert_eq!(sent_to_a_client(&serving, &trusted), first);
    serving.reload().expect("reloaded");
    assert_eq!(sent_to_a_client(&serving, &trusted), second);
}
