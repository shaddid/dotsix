//! The quinn-proto driver on loopback, with the async client: hello and
//! welcome, every channel in both directions, misrouted ids refused,
//! control broadcasts, and close. Endpoint 1 paces its sends, endpoint 0
//! does not.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use dotsix_net::driver::{Driver, Drivers};
use dotsix_net::{Channel, Client, ClientOptions, Event, STATE_BUDGET, ServerOptions, Sink};
use dotsix_protocol::ids::ConnectionId;

const WAIT: Duration = Duration::from_secs(10);

type Message = (ConnectionId, Channel, Vec<u8>);

fn sink() -> (Sink, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    let sink: Sink = Arc::new(move |event| {
        let _ = tx.lock().unwrap().send(event);
    });
    (sink, rx)
}

fn next_message(rx: &mpsc::Receiver<Event>) -> Message {
    loop {
        match rx.recv_timeout(WAIT).expect("an event arrives") {
            Event::Message {
                conn,
                channel,
                bytes,
            } => return (conn, channel, bytes),
            Event::Connected(_) | Event::Closed(_) => {}
        }
    }
}

/// Runs a driver on its own thread, as a pipeline I/O thread would.
struct Running {
    commands: mpsc::Sender<Message>,
    handle: thread::JoinHandle<Driver>,
}

fn run(mut driver: Driver, received: mpsc::Sender<Message>, stop: Arc<AtomicBool>) -> Running {
    let (commands, queue) = mpsc::channel::<Message>();
    let handle = thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            // Flush only after sending, as the pipeline does once a tick, so
            // control messages queued by `wait` must leave without a flush.
            let mut sent = false;
            while let Ok((conn, channel, bytes)) = queue.try_recv() {
                driver.send(conn, channel, &bytes);
                sent = true;
            }
            if sent {
                driver.flush();
            }
            driver.wait(Duration::from_millis(5), &mut |conn, channel, bytes| {
                let _ = received.send((conn, channel, bytes.to_vec()));
            });
        }
        driver
    });
    Running { commands, handle }
}

fn client(addresses: Vec<SocketAddr>, certificate: Vec<u8>) -> Client {
    Client::new(ClientOptions {
        servers: addresses,
        certificate,
        threads: 2,
        per_endpoint: 4,
        max_connecting: 4,
        bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
        timeout: WAIT,
    })
    .expect("client starts")
}

#[test]
fn driver_serves_every_channel() {
    let (server_sink, server_events) = sink();
    let bound = Drivers::bind(
        ServerOptions {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            endpoints: 2,
            threads: 0,
            capacity: 6,
            max_handshakes: 4,
            welcome: b"welcome".to_vec(),
        },
        server_sink,
    )
    .expect("drivers bind");
    let status = bound.status();
    let Drivers {
        drivers,
        controller,
        addresses,
        certificate,
        ..
    } = bound;
    let stop = Arc::new(AtomicBool::new(false));
    let (received_tx, received) = mpsc::channel::<Message>();
    let running: Vec<Running> = drivers
        .into_iter()
        .enumerate()
        .map(|(index, mut driver)| {
            if index == 1 {
                driver.set_pacing(Some(Duration::from_millis(20)));
            }
            run(driver, received_tx.clone(), Arc::clone(&stop))
        })
        .collect();

    let (client_sink, client_events) = sink();
    let mut bots = client(addresses.clone(), certificate.clone());
    let conns: Vec<ConnectionId> = (0..4).map(ConnectionId).collect();
    let links: Vec<_> = bots
        .connect(&conns, client_sink)
        .into_iter()
        .map(|result| result.expect("connects").0)
        .collect();
    for _ in 0..4 {
        let (_, channel, bytes) = next_message(&client_events);
        assert_eq!(
            (channel, bytes.as_slice()),
            (Channel::Control, &b"welcome"[..])
        );
    }
    assert!(links[0].max_state_bytes().expect("datagrams enabled") >= STATE_BUDGET);

    // Id 4 belongs on endpoint 0; offered on endpoint 1, it is refused.
    let (wrong_sink, _wrong_events) = sink();
    let mut wrong = client(
        addresses.iter().rev().copied().collect(),
        certificate.clone(),
    );
    let misrouted = wrong.connect(&[ConnectionId(4)], wrong_sink);
    let misrouted = misrouted
        .into_iter()
        .next()
        .unwrap()
        .expect("handshake completes")
        .0;
    let deadline = std::time::Instant::now() + WAIT;
    while !misrouted.is_closed() && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(misrouted.is_closed(), "a misrouted id is refused");
    assert_eq!((status.connected(), status.refused()), (4, 1));

    // Client to server: lifecycle and state reach the I/O thread, control the sink.
    assert!(links[1].send(Channel::Lifecycle, vec![1, 2, 3]));
    assert!(links[1].send(Channel::State, vec![7; STATE_BUDGET]));
    assert!(links[1].send(Channel::Control, vec![4]));
    let mut got = [
        received.recv_timeout(WAIT).expect("a message"),
        received.recv_timeout(WAIT).expect("a message"),
    ];
    got.sort_by_key(|(_, _, bytes)| bytes.len());
    assert_eq!(got[0], (ConnectionId(1), Channel::Lifecycle, vec![1, 2, 3]));
    assert_eq!(
        got[1],
        (ConnectionId(1), Channel::State, vec![7; STATE_BUDGET])
    );
    assert_eq!(
        next_message(&server_events),
        (ConnectionId(1), Channel::Control, vec![4])
    );

    // Server to client, from connection 3's I/O thread.
    let commands = &running[1].commands;
    commands
        .send((ConnectionId(3), Channel::Lifecycle, vec![5; 70_000]))
        .unwrap();
    commands
        .send((ConnectionId(3), Channel::State, vec![6; 100]))
        .unwrap();
    let mut got = [next_message(&client_events), next_message(&client_events)];
    got.sort_by_key(|(_, _, bytes)| bytes.len());
    assert_eq!(got[0], (ConnectionId(3), Channel::State, vec![6; 100]));
    assert_eq!(
        got[1],
        (ConnectionId(3), Channel::Lifecycle, vec![5; 70_000])
    );

    // Control from another thread, to everyone.
    controller.broadcast(b"settle");
    let mut settled: Vec<u32> = (0..4)
        .map(|_| {
            let (conn, channel, bytes) = next_message(&client_events);
            assert_eq!(
                (channel, bytes.as_slice()),
                (Channel::Control, &b"settle"[..])
            );
            conn.0
        })
        .collect();
    settled.sort_unstable();
    assert_eq!(settled, vec![0, 1, 2, 3]);

    stop.store(true, Ordering::Release);
    for running in running {
        let mut driver = running.handle.join().expect("driver thread");
        driver.close(WAIT);
        assert_eq!(driver.connections(), 0);
    }
    assert_eq!(status.connected(), 0);
    let stats = bots.close(WAIT);
    assert!(stats.sent_packets > 0);
    let _ = wrong.close(Duration::from_secs(1));
}
