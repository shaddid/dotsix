//! A UDP relay with loss, delay, and jitter, standing in for a lossy path and
//! for the relay network of section 18.3: it forwards encrypted datagrams it
//! cannot read, and the server sees only the relay's addresses.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use dotsix_netsim::SplitMix64;
use tokio::net::UdpSocket;

/// Path impairments applied in each direction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Impairment {
    /// Probability of dropping a datagram.
    pub loss: f64,
    /// Fixed one-way delay.
    pub delay: Duration,
    /// Extra one-way delay, uniform in `[0, jitter)`; reorders datagrams.
    pub jitter: Duration,
}

async fn forward(
    socket: Arc<UdpSocket>,
    to: Option<SocketAddr>,
    bytes: Vec<u8>,
    impairment: Impairment,
    rng: &mut SplitMix64,
) {
    if rng.chance(impairment.loss) {
        return;
    }
    let jitter = impairment.jitter.as_micros() as u64;
    let delay =
        impairment.delay + Duration::from_micros(if jitter > 0 { rng.up_to(jitter) } else { 0 });
    let send = async move {
        let _ = match to {
            Some(address) => socket.send_to(&bytes, address).await,
            None => socket.send(&bytes).await,
        };
    };
    if delay.is_zero() {
        send.await;
    } else {
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            send.await;
        });
    }
}

/// Relays between clients and `target` until the process ends. Prints
/// `RELAY <addr>` once listening.
pub fn run(target: SocketAddr, impairment: Impairment, threads: usize) -> std::io::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
        println!("RELAY {}", front.local_addr()?);
        let mut upstreams: HashMap<SocketAddr, Arc<UdpSocket>> = HashMap::new();
        let mut rng = SplitMix64::new(0x00D0_751C);
        let mut buffer = vec![0u8; 65_536];
        loop {
            let (len, client) = front.recv_from(&mut buffer).await?;
            let upstream = match upstreams.get(&client) {
                Some(upstream) => Arc::clone(upstream),
                None => {
                    let upstream = Arc::new(UdpSocket::bind("127.0.0.1:0").await?);
                    upstream.connect(target).await?;
                    upstreams.insert(client, Arc::clone(&upstream));
                    let back = Arc::clone(&upstream);
                    let front = Arc::clone(&front);
                    let seed = rng.next_u64();
                    tokio::spawn(async move {
                        let mut rng = SplitMix64::new(seed);
                        let mut buffer = vec![0u8; 65_536];
                        while let Ok(len) = back.recv(&mut buffer).await {
                            forward(
                                Arc::clone(&front),
                                Some(client),
                                buffer[..len].to_vec(),
                                impairment,
                                &mut rng,
                            )
                            .await;
                        }
                    });
                    upstream
                }
            };
            forward(upstream, None, buffer[..len].to_vec(), impairment, &mut rng).await;
        }
    })
}
