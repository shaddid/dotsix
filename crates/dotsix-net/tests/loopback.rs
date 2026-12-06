//! One server and a few clients on loopback: hello, welcome, every channel
//! in both directions, refused ids, and close.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dotsix_net::{
    Channel, Client, ClientOptions, Event, STATE_BUDGET, Server, ServerOptions, Sink,
};
use dotsix_protocol::ids::ConnectionId;

const WAIT: Duration = Duration::from_secs(10);

fn sink() -> (Sink, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    let sink: Sink = Arc::new(move |event| {
        let _ = tx.lock().unwrap().send(event);
    });
    (sink, rx)
}

fn next_message(rx: &mpsc::Receiver<Event>) -> (ConnectionId, Channel, Vec<u8>) {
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

#[test]
fn messages_cross_on_every_channel() {
    let (server_sink, server_events) = sink();
    let server = Server::listen(
        ServerOptions {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            endpoints: 2,
            threads: 2,
            capacity: 4,
            max_handshakes: 2,
            welcome: b"welcome".to_vec(),
        },
        server_sink,
    )
    .expect("server listens");
    assert_eq!(server.addresses().len(), 2);

    let (client_sink, client_events) = sink();
    let mut client = Client::new(ClientOptions {
        servers: server.addresses().to_vec(),
        certificate: server.certificate().to_vec(),
        threads: 2,
        per_endpoint: 2,
        max_connecting: 2,
        bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
        timeout: WAIT,
    })
    .expect("client starts");
    let conns = [
        ConnectionId(0),
        ConnectionId(3),
        ConnectionId(3),
        ConnectionId(9),
    ];
    let results = client.connect(&conns, client_sink);
    // The second claim on id 3 and the out-of-range id 9 are refused after
    // the handshake, so they connect but are then closed by the server.
    let links: Vec<_> = results
        .into_iter()
        .map(|result| result.expect("handshake completes").0)
        .collect();
    for _ in 0..2 {
        let (_, channel, bytes) = next_message(&client_events);
        assert_eq!(
            (channel, bytes.as_slice()),
            (Channel::Control, &b"welcome"[..])
        );
    }
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(server.connected(), 2);
    assert_eq!(server.refused().0, 2);
    assert!(links[2].is_closed() ^ links[1].is_closed());
    assert!(links[3].is_closed());
    let live = &links[0];
    assert!(live.max_state_bytes().expect("datagrams enabled") >= STATE_BUDGET);

    // Client to server, every channel.
    assert!(live.send(Channel::Lifecycle, vec![1, 2, 3]));
    assert!(live.send(Channel::Control, vec![4]));
    assert!(live.send(Channel::State, vec![7; STATE_BUDGET]));
    let mut got = Vec::new();
    for _ in 0..3 {
        got.push(next_message(&server_events));
    }
    got.sort_by_key(|(_, _, bytes)| bytes.len());
    assert_eq!(got[0], (ConnectionId(0), Channel::Control, vec![4]));
    assert_eq!(got[1], (ConnectionId(0), Channel::Lifecycle, vec![1, 2, 3]));
    assert_eq!(got[2].1, Channel::State);

    // Server to client, by id; unknown ids are refused.
    let sender = server.sender();
    assert!(sender.send(ConnectionId(0), Channel::Lifecycle, vec![5; 70_000]));
    assert!(sender.send(ConnectionId(0), Channel::State, vec![6; 100]));
    assert!(!sender.send(ConnectionId(2), Channel::Lifecycle, vec![1]));
    let mut got = Vec::new();
    for _ in 0..2 {
        got.push(next_message(&client_events));
    }
    got.sort_by_key(|(_, _, bytes)| bytes.len());
    assert_eq!(got[0], (ConnectionId(0), Channel::State, vec![6; 100]));
    assert_eq!(
        got[1],
        (ConnectionId(0), Channel::Lifecycle, vec![5; 70_000])
    );

    let server_stats = server.close(WAIT);
    assert_eq!(server_stats.frames_received, 2);
    assert_eq!(server_stats.datagrams_received, 1);
    let client_stats = client.close(WAIT);
    assert_eq!(client_stats.datagrams_received, 1);
    assert!(client_stats.sent_packets > 0);
}
