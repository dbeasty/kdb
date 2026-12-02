//! The gRPC transport against kdb-service-grpc over mutual TLS: a CA, a server certificate and a
//! client certificate generated here, the server started with --tls-client-auth, RBAC and values.
//!
//! The server is `go/bin/kdb-service-grpc` (`cd go/grpc && go build -o ../bin/kdb-service-grpc
//! ./cmd/kdb-service-grpc`), or the binary `KDB_SERVICE_GRPC_BIN` names.
#![cfg(feature = "grpc")]

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use std::sync::Arc;

use kdb_client::{BatchOptions, Client, ConnectOptions, DocWrite, Error, GrpcTls, Uuid};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
};
use tokio_rustls::rustls;

const NS: &str = "vault/items";

struct Pki {
    /// Lower-case hex SHA-256 of the client certificate's DER, and of a second one that is denied.
    client_fp: String,
    denied_cert: String,
    denied_key: String,
    denied_fp: String,
    ca_pem: String,
    server_cert: String,
    server_key: String,
    client_cert: String,
    client_key: String,
}

fn pki() -> Pki {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "kdb rust test ca");
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let server_key = KeyPair::generate().unwrap();
    let mut sp = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    sp.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server = sp.signed_by(&server_key, &issuer).unwrap();

    let client_key = KeyPair::generate().unwrap();
    let mut cp = CertificateParams::new(Vec::<String>::new()).unwrap();
    cp.distinguished_name
        .push(DnType::CommonName, "vaultwarden");
    cp.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let client = cp.signed_by(&client_key, &issuer).unwrap();

    let denied_key = KeyPair::generate().unwrap();
    let mut dp = CertificateParams::new(Vec::<String>::new()).unwrap();
    dp.distinguished_name
        .push(DnType::CommonName, "lost-laptop");
    dp.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let denied = dp.signed_by(&denied_key, &issuer).unwrap();
    let fp = |der: &[u8]| hex::encode(<sha2::Sha256 as sha2::Digest>::digest(der));

    Pki {
        client_fp: fp(client.der()),
        denied_fp: fp(denied.der()),
        denied_cert: denied.pem(),
        denied_key: denied_key.serialize_pem(),
        ca_pem: ca_cert.pem(),
        server_cert: server.pem(),
        server_key: server_key.serialize_pem(),
        client_cert: client.pem(),
        client_key: client_key.serialize_pem(),
    }
}

struct Server {
    child: Child,
    port: u16,
    /// The SQL wire listener: tcps://, since the server has a certificate.
    sql_port: u16,
    token: String,
    dir: PathBuf,
    args: Vec<String>,
}

impl Server {
    /// Kills the server and starts it again on the same data and ports.
    async fn restart(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.child = Command::new(bin())
            .args(&self.args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        wait_listening(self.port).await;
        wait_listening(self.sql_port).await;
    }
}

async fn wait_listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
    {
        assert!(
            Instant::now() < deadline,
            "kdb-service-grpc did not start on {port}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bin() -> PathBuf {
    if let Ok(p) = std::env::var("KDB_SERVICE_GRPC_BIN") {
        return PathBuf::from(p);
    }
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../go/bin/kdb-service-grpc");
    assert!(
        p.exists(),
        "no kdb-service-grpc at {}: build it (cd go/grpc && go build -o ../bin/kdb-service-grpc ./cmd/kdb-service-grpc) or set KDB_SERVICE_GRPC_BIN",
        p.display()
    );
    p
}

fn run(bin: &PathBuf, args: &[&str]) -> String {
    let out = Command::new(bin).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

async fn start(pki: &Pki) -> Server {
    let bin = bin();
    let dir = std::env::temp_dir().join(format!("kdb-rust-grpc-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = |name: &str, body: &str| {
        let p = dir.join(name);
        std::fs::write(&p, body).unwrap();
        p.to_str().unwrap().to_owned()
    };
    let (ca, cert, key) = (
        file("ca.pem", &pki.ca_pem),
        file("server.pem", &pki.server_cert),
        file("server.key", &pki.server_key),
    );
    // The client certificate names RBAC user vw, and the token must name vw too (require-match);
    // the lost laptop's certificate is denied even though the CA signed it and it is mapped.
    let cert_map = file(
        "cert-map.json",
        &format!(
            r#"{{"principals":[{{"sha256":"{}","user":"vw"}},{{"sha256":"{}","user":"vw"}}],"deny":["{}"]}}"#,
            pki.client_fp, pki.denied_fp, pki.denied_fp
        ),
    );
    let data = dir.join("data");
    let d = data.to_str().unwrap();
    run(
        &bin,
        &[
            "user",
            "role",
            "--data-dir",
            d,
            "--role",
            "vault",
            "--grants",
            "read:vault/*,write:vault/*",
        ],
    );
    run(
        &bin,
        &[
            "user",
            "create",
            "--data-dir",
            d,
            "--user",
            "vw",
            "--password",
            "vw-pw",
            "--roles",
            "vault",
        ],
    );
    let token = run(&bin, &["token", "create", "--data-dir", d, "--user", "vw"])
        .lines()
        .last()
        .unwrap()
        .trim()
        .to_owned();
    let port = free_port();
    let sql_port = free_port();
    let grpc = format!("grpcs://127.0.0.1:{port}");
    let sql = format!("tcp://127.0.0.1:{sql_port}?bind=true");
    let args: Vec<String> = [
        "--data-dir",
        d,
        "--rbac",
        "--namespace",
        NS,
        "--sql-addr",
        &sql,
        "--grpc-addr",
        &grpc,
        "--tls-cert",
        &cert,
        "--tls-key",
        &key,
        "--tls-ca",
        &ca,
        "--tls-client-auth",
        "--document-value-max-kb",
        "64",
        "--cert-auth",
        "require-match",
        "--cert-map",
        &cert_map,
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let child = Command::new(&bin)
        .args(&args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let server = Server {
        child,
        port,
        sql_port,
        token,
        dir,
        args,
    };
    wait_listening(port).await;
    wait_listening(sql_port).await;
    server
}

fn tls(pki: &Pki, with_client_cert: bool) -> GrpcTls {
    GrpcTls {
        ca_pem: pki.ca_pem.clone().into_bytes(),
        client_cert_pem: with_client_cert.then(|| pki.client_cert.clone().into_bytes()),
        client_key_pem: with_client_cert.then(|| pki.client_key.clone().into_bytes()),
        domain: Some("localhost".into()),
    }
}

fn denied_tls(pki: &Pki) -> GrpcTls {
    GrpcTls {
        ca_pem: pki.ca_pem.clone().into_bytes(),
        client_cert_pem: Some(pki.denied_cert.clone().into_bytes()),
        client_key_pem: Some(pki.denied_key.clone().into_bytes()),
        domain: Some("localhost".into()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_over_mutual_tls() {
    let pki = pki();
    let s = start(&pki).await;
    let addr = format!("grpcs://127.0.0.1:{}", s.port);

    // A client certificate the server's CA signed, and the token: in.
    let c = Client::connect_grpc(
        &addr,
        Some(tls(&pki, true)),
        ConnectOptions::with_token(&s.token),
    )
    .await
    .expect("connect");
    assert!(
        c.wire_features().iter().any(|f| f == "doc-values"),
        "{:?}",
        c.wire_features()
    );
    let id = Uuid(*uuid::Uuid::new_v4().as_bytes());
    c.put_if_absent(
        NS,
        DocWrite::new(id, r#"{"site":"x"}"#).set_value(b"s3cret".to_vec()),
    )
    .await
    .unwrap();
    let d = c.get(NS, &id).await.unwrap().unwrap();
    assert_eq!(d.value.as_ref().unwrap().expose(), b"s3cret");
    c.replace_if(
        NS,
        DocWrite::new(id, r#"{"site":"y"}"#).set_value(b"next".to_vec()),
        d.content_hash,
    )
    .await
    .unwrap();
    assert!(matches!(
        c.put_if_absent(NS, DocWrite::new(id, "{}")).await,
        Err(Error::PreconditionFailed { .. })
    ));
    let (batch, _) = c
        .get_batch(NS, &[id, Uuid::NIL], BatchOptions::default())
        .await
        .unwrap();
    assert_eq!(
        batch[0]
            .document
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap()
            .expose(),
        b"next"
    );
    assert!(batch[1].document.is_none());
    // Many requests in flight on the one stream, answered by correlation id.
    let c = std::sync::Arc::new(c);
    let mut tasks = Vec::new();
    for i in 0..16 {
        let c = c.clone();
        tasks.push(tokio::spawn(async move {
            let id = Uuid(*uuid::Uuid::new_v4().as_bytes());
            c.upsert(NS, DocWrite::new(id, format!(r#"{{"i":{i}}}"#)))
                .await
                .unwrap();
            assert_eq!(
                c.get(NS, &id).await.unwrap().unwrap().json,
                format!(r#"{{"i":{i}}}"#)
            );
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    // require-match: the certificate alone is not enough, and a denied certificate is refused
    // even with the right token.
    assert!(matches!(
        Client::connect_grpc(&addr, Some(tls(&pki, true)), ConnectOptions::default()).await,
        Err(Error::Rejected(_))
    ));
    match Client::connect_grpc(
        &addr,
        Some(denied_tls(&pki)),
        ConnectOptions::with_token(&s.token),
    )
    .await
    {
        Err(Error::Rejected(_)) => {}
        r => panic!("denied certificate: {r:?}"),
    }

    // No client certificate: the TLS handshake fails, nothing reaches KDB.
    let refused = Client::connect_grpc(
        &addr,
        Some(tls(&pki, false)),
        ConnectOptions::with_token(&s.token),
    )
    .await;
    assert!(
        refused.is_err(),
        "connected over mTLS without a client certificate"
    );
}

/// rustls for tcps:// with the client certificate (mTLS), from the same PEM as `tls`.
fn rustls_config(pki: &Pki) -> Arc<rustls::ClientConfig> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(pki.ca_pem.as_bytes()).unwrap())
        .unwrap();
    let chain = vec![CertificateDer::from_pem_slice(pki.client_cert.as_bytes()).unwrap()];
    let key = PrivateKeyDer::from_pem_slice(pki.client_key.as_bytes()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .unwrap(),
    )
}

/// The session pool over both TLS transports - tcps:// and grpcs://, each with a client
/// certificate - and a server restart under each: the clients redial with the same certificate
/// and token, and carry on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pool_and_reconnect_over_tcps_and_grpcs() {
    let pki = pki();
    let mut s = start(&pki).await;
    let opts = || ConnectOptions {
        sessions_per_namespace: Some(4),
        namespaces: vec![NS.into()],
        tls: Some(rustls_config(&pki)),
        tls_server_name: Some("localhost".into()),
        ..ConnectOptions::with_token(&s.token)
    };
    let tcps = Arc::new(
        Client::connect(&format!("tcps://127.0.0.1:{}", s.sql_port), opts())
            .await
            .expect("tcps"),
    );
    let grpcs = Arc::new(
        Client::connect_grpc(
            &format!("grpcs://127.0.0.1:{}", s.port),
            Some(GrpcTls {
                domain: Some("localhost".into()),
                ..tls(&pki, true)
            }),
            opts(),
        )
        .await
        .expect("grpcs"),
    );
    let mut written = Vec::new();
    for c in [&tcps, &grpcs] {
        written.extend(write_concurrently(c, 24).await);
        c.health_check().await.unwrap();
    }

    s.restart().await;
    for c in [&tcps, &grpcs] {
        let (batch, _) = c
            .get_batch(NS, &written, BatchOptions::default())
            .await
            .expect("read after the restart");
        assert!(batch.iter().all(|e| e.document.is_some()));
        assert_eq!(c.reconnects(), 1);
        written.extend(write_concurrently(c, 8).await);
    }
    s.restart().await;
    for c in [&tcps, &grpcs] {
        c.health_check().await.expect("health check redials");
        assert_eq!(c.reconnects(), 2);
    }
}

/// `n` upserts at once, each with a value; returns their ids once all landed.
async fn write_concurrently(c: &Arc<Client>, n: usize) -> Vec<Uuid> {
    let ids: Vec<Uuid> = (0..n)
        .map(|_| Uuid(*uuid::Uuid::new_v4().as_bytes()))
        .collect();
    let tasks: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let (c, id) = (c.clone(), *id);
            tokio::spawn(async move {
                c.upsert(
                    NS,
                    DocWrite::new(id, format!(r#"{{"i":{i}}}"#)).set_value(vec![i as u8; 64]),
                )
                .await
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap().expect("pooled write");
    }
    ids
}
