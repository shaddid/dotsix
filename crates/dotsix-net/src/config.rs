//! Endpoint, TLS, and transport settings shared by both sides.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quinn::{Endpoint, EndpointConfig, IdleTimeout, TransportConfig, VarInt};

/// Name the server's certificate is issued for and clients verify.
pub const SERVER_NAME: &str = "dotsix";

/// UDP payload size used from the first packet and never gone below: the
/// 1,200 bytes every QUIC path must carry (RFC 9000, section 14). Larger
/// sizes are not safe to assume: VPNs and WireGuard tunnels (Tailscale
/// included) carry 1,280-byte IP packets, PPPoE and some mobile paths less
/// than 1,500. Path MTU discovery raises it where the path allows.
pub const INITIAL_MTU: u16 = 1_200;

/// Largest state message the server encodes (section 9.1): what one QUIC
/// datagram carries in [`INITIAL_MTU`] bytes of UDP payload, so every state
/// message fits every path. 1,200 less the 1-RTT packet overhead quinn
/// reserves (1 byte of flags, an 8-byte connection id, a 4-byte packet
/// number, a 16-byte tag) and the datagram frame's 9-byte bound.
pub const STATE_BUDGET: usize = 1_162;

/// Socket buffer size: Windows defaults to 64 KiB, which one second of a
/// 2,048-client server's traffic overflows many times (DR-004).
pub const SOCKET_BUFFER: usize = 8 << 20;

/// Largest lifecycle or control frame accepted.
pub const MAX_FRAME: usize = 16 << 20;

pub fn install_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// A fresh self-signed certificate for [`SERVER_NAME`] and the server
/// configuration using it. Returns the certificate (DER) clients must trust.
pub fn server_config() -> Result<(quinn::ServerConfig, Vec<u8>), crate::Error> {
    install_crypto();
    let key = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_owned()])?;
    let certificate = key.cert.der().to_vec();
    let mut tls = quinn::ServerConfig::with_single_cert(
        vec![rustls::pki_types::CertificateDer::from(certificate.clone())],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.signing_key.serialize_der()).into(),
    )?;
    tls.transport_config(transport());
    Ok((tls, certificate))
}

pub fn transport() -> Arc<TransportConfig> {
    let mut transport = TransportConfig::default();
    transport
        .initial_mtu(INITIAL_MTU)
        .min_mtu(INITIAL_MTU)
        .max_idle_timeout(Some(IdleTimeout::from(VarInt::from_u32(30_000))))
        .keep_alive_interval(Some(Duration::from_secs(5)))
        .max_concurrent_uni_streams(VarInt::from_u32(0))
        .max_concurrent_bidi_streams(VarInt::from_u32(1))
        .datagram_receive_buffer_size(Some(256 * 1024))
        .datagram_send_buffer_size(256 * 1024);
    Arc::new(transport)
}

/// An endpoint on its own socket with large buffers, and the receive buffer
/// size the system granted. Must be called inside the runtime.
pub fn endpoint(
    bind: SocketAddr,
    server: Option<quinn::ServerConfig>,
) -> std::io::Result<(Endpoint, usize)> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(bind),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_recv_buffer_size(SOCKET_BUFFER)?;
    socket.set_send_buffer_size(SOCKET_BUFFER)?;
    socket.bind(&bind.into())?;
    // Linux caps the request at net.core.rmem_max (and reports double what
    // it grants); other systems may refuse silently.
    let granted = socket.recv_buffer_size()?;
    let runtime =
        quinn::default_runtime().ok_or_else(|| std::io::Error::other("no async runtime"))?;
    let endpoint = Endpoint::new(EndpointConfig::default(), server, socket.into(), runtime)?;
    Ok((endpoint, granted))
}

pub fn runtime(threads: usize, name: &str) -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .thread_name(name)
        .enable_all()
        .build()
}
