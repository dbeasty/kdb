//! The gRPC transport: `kdb.wire.v1.KdbWire/Connect` (go/grpc/proto/kdbwire/v1/kdbwire.proto), one
//! bidirectional stream per connection, each message one complete KDB wire frame.
//!
//! The stream is bridged to an in-memory byte stream, so everything above the transport - the
//! handshake, sessions, correlation ids, every operation - is the same code as over TCP.
//! One stream is one connection, as the proto says: sessions and their ordering live on it.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

use crate::pool::{Dialer, Link};
use crate::{Client, ConnectOptions, Error, Result};

/// One KDB wire frame (kdbwire.proto's `Frame`).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Frame {
    /// The whole frame, header included.
    #[prost(bytes = "vec", tag = "1")]
    pub payload: Vec<u8>,
}

/// TLS for `grpcs://`: the CA that signed the server's certificate, and for mTLS this client's
/// certificate and key (PEM). `Debug` shows neither the key nor the certificates.
#[derive(Clone, Default)]
pub struct GrpcTls {
    /// The CA bundle to verify the server's certificate against.
    pub ca_pem: Vec<u8>,
    /// This client's certificate chain, for mutual TLS.
    pub client_cert_pem: Option<Vec<u8>>,
    /// The private key of `client_cert_pem`.
    pub client_key_pem: Option<Vec<u8>>,
    /// The name to verify the server's certificate against; defaults to the address's host.
    pub domain: Option<String>,
}

impl std::fmt::Debug for GrpcTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcTls")
            .field("client_cert", &self.client_cert_pem.is_some())
            .field("domain", &self.domain)
            .finish_non_exhaustive()
    }
}

const CONNECT: &str = "/kdb.wire.v1.KdbWire/Connect";
const BRIDGE_BYTES: usize = 1 << 20;

impl Client {
    /// Dials `grpc://host:port` or `grpcs://host:port` (with `tls`) and performs the handshake
    /// over a KdbWire.Connect stream. After the stream is lost the client dials again, the same
    /// way, unless [`ConnectOptions::no_reconnect`] is set.
    pub async fn connect_grpc(
        addr: &str,
        tls: Option<GrpcTls>,
        opts: ConnectOptions,
    ) -> Result<Client> {
        let link = dial(addr, tls.clone(), &opts).await?;
        let dialer = (!opts.no_reconnect).then(|| Dialer::Grpc {
            addr: addr.to_owned(),
            tls,
            opts: opts.clone(),
        });
        Ok(Client::from_link(link, dialer, &opts))
    }
}

/// Opens a KdbWire.Connect stream and performs the handshake on it.
pub(crate) async fn dial(addr: &str, tls: Option<GrpcTls>, opts: &ConnectOptions) -> Result<Link> {
    let (secure, hostport) = if let Some(r) = addr.strip_prefix("grpcs://") {
        (true, r)
    } else if let Some(r) = addr.strip_prefix("grpc://") {
        (false, r)
    } else {
        return Err(Error::Invalid(format!(
            "gRPC address {addr:?}: want grpc:// or grpcs://"
        )));
    };
    let hostport = hostport.split(['?', '/']).next().unwrap_or_default();
    let scheme = if secure { "https" } else { "http" };
    let mut endpoint = Endpoint::from_shared(format!("{scheme}://{hostport}"))
        .map_err(|e| Error::Invalid(format!("gRPC address {addr:?}: {e}")))?;
    if secure {
        let t = tls.ok_or_else(|| Error::Invalid("grpcs:// needs GrpcTls".into()))?;
        let mut cfg = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&t.ca_pem));
        if let (Some(cert), Some(key)) = (&t.client_cert_pem, &t.client_key_pem) {
            cfg = cfg.identity(Identity::from_pem(cert, key));
        }
        let host = hostport
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(hostport);
        cfg = cfg.domain_name(
            t.domain
                .unwrap_or_else(|| host.trim_matches(['[', ']']).to_owned()),
        );
        endpoint = endpoint
            .tls_config(cfg)
            .map_err(|e| Error::Invalid(format!("gRPC TLS: {e}")))?;
    }
    let channel = endpoint
        .connect()
        .await
        .map_err(|e| Error::Protocol(format!("gRPC connect: {e}")))?;
    let stream = open_stream(channel).await?;
    crate::handshake(crate::conn::Conn::new(stream), opts).await
}

/// Opens KdbWire.Connect on `channel` and returns the client's end of a byte stream bridged to it.
///
/// It returns before the call is answered: grpc-go sends a stream's response headers with its
/// first message, which is the reply to the handshake the client has not sent yet, so waiting for
/// them here would deadlock. A call that fails ends the byte stream, which the client sees as a
/// closed connection.
async fn open_stream(channel: Channel) -> Result<tokio::io::DuplexStream> {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|e| Error::Protocol(format!("gRPC: {e}")))?;
    let (to_server, outbound) = tokio::sync::mpsc::channel::<Frame>(64);

    let (client_end, bridge_end) = tokio::io::duplex(BRIDGE_BYTES);
    let (mut bridge_read, mut bridge_write) = tokio::io::split(bridge_end);
    // Client -> server: cut the byte stream into frames, one gRPC message each.
    tokio::spawn(async move {
        loop {
            let mut prefix = [0u8; 4];
            if bridge_read.read_exact(&mut prefix).await.is_err() {
                return;
            }
            let Ok(total) = kdb_wire::codec::frame_length(&prefix) else {
                return;
            };
            let mut payload = vec![0u8; total];
            payload[..4].copy_from_slice(&prefix);
            if bridge_read.read_exact(&mut payload[4..]).await.is_err() {
                return;
            }
            if to_server.send(Frame { payload }).await.is_err() {
                return;
            }
        }
    });
    // The call, and server -> client: each message's frame, back into the byte stream.
    tokio::spawn(async move {
        let codec = tonic_prost::ProstCodec::<Frame, Frame>::default();
        let response = grpc
            .streaming(
                tonic::Request::new(ReceiverStream::new(outbound)),
                PathAndQuery::from_static(CONNECT),
                codec,
            )
            .await;
        if let Ok(response) = response {
            let mut inbound = response.into_inner();
            while let Ok(Some(frame)) = inbound.message().await {
                if bridge_write.write_all(&frame.payload).await.is_err() {
                    return;
                }
            }
        }
        let _ = bridge_write.shutdown().await;
    });
    Ok(client_end)
}
