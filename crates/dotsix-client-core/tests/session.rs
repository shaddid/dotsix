//! A session driven through encoded server messages: spawn, reduced-rate
//! state, interpolation, control, the uplink, and despawn.

use dotsix_client_core::{Event, Session, Timing};
use dotsix_protocol::ghost::GhostIndex;
use dotsix_protocol::ids::{AuthorityEpoch, EntityRef, WorldSessionEpoch};
use dotsix_protocol::msg::{
    ClientLifecycle, ClientStatePacket, ControlGrant, DespawnReason, DespawnRecord, EntityKind,
    MotionState, ServerLifecycle, SpawnRecord, StateEntry, StatePacket, SubscriptionRevision,
    WireConfig, WireMessage,
};

const DT: f64 = 1.0 / 30.0;
/// One-way delay of the simulated path.
const LATENCY: f64 = 0.05;

fn config() -> WireConfig {
    WireConfig::provisional(WorldSessionEpoch(1), 64)
}

fn entity(number: u64) -> EntityRef {
    EntityRef {
        session: WorldSessionEpoch(1),
        number,
    }
}

fn at(x: f32, vx: f32) -> MotionState {
    MotionState {
        position: [x, 0.0, 0.0],
        rotation: [0.0, 0.0, 0.0, 1.0],
        velocity: [vx, 0.0, 0.0],
    }
}

fn spawn(ghost: u16, number: u64, kind: EntityKind, motion: MotionState) -> Vec<u8> {
    ServerLifecycle::Spawn(SpawnRecord {
        ghost: GhostIndex(ghost),
        entity: entity(number),
        subscription: SubscriptionRevision(u32::from(ghost)),
        kind,
        model: 7,
        active_from: 0,
        initial: motion,
    })
    .to_bytes(&config())
    .unwrap()
}

fn state(seq: u16, tick: u16, entries: Vec<StateEntry>) -> Vec<u8> {
    StatePacket { seq, tick, entries }
        .to_bytes(&config())
        .unwrap()
}

#[test]
fn a_session_follows_the_server() {
    let mut session = Session::new(config(), Timing::provisional());
    assert_eq!(session.uplink(), None);

    // A pedestrian, 30 m/s along x, sent every 4th tick.
    let reply = session
        .on_lifecycle(&spawn(3, 30, EntityKind::Ped, at(0.0, 30.0)))
        .unwrap();
    assert_eq!(
        ClientLifecycle::from_bytes(&reply, &config()).unwrap(),
        ClientLifecycle::SpawnReady {
            ghost: GhostIndex(3),
            subscription: SubscriptionRevision(3),
        }
    );
    assert!(matches!(
        session.next_event(),
        Some(Event::Spawned {
            ghost: GhostIndex(3),
            kind: EntityKind::Ped,
            model: 7,
            ..
        })
    ));
    // Before any state: drawn where it spawned.
    let sample = session.sample(GhostIndex(3), 0.0).unwrap();
    assert_eq!(sample.motion.position, [0.0, 0.0, 0.0]);

    for (seq, tick) in (0..=40u16).step_by(4).enumerate() {
        let packet = state(
            seq as u16,
            tick,
            vec![StateEntry::full(GhostIndex(3), at(f32::from(tick), 30.0))],
        );
        session.on_state(&packet, f64::from(tick) * DT + LATENCY);
    }
    assert_eq!(session.stats().applied, 11);

    // At tick 40's arrival, the server is at tick 40. Rendering runs 100 ms
    // (3 ticks) behind, plus about 3 more for an entity sent every 4th tick.
    let now = 40.0 * DT + LATENCY;
    let server = session.clock().server_tick(now).unwrap();
    assert!((server - 40.0).abs() < 0.01, "server tick {server}");
    let sample = session.sample(GhostIndex(3), now).unwrap();
    assert!(!sample.extrapolated && !sample.stale);
    let x = sample.motion.position[0];
    assert!((33.0..=35.0).contains(&x), "drawn at {x}");
    // Smoothly later as time passes, still between states.
    let later = session.sample(GhostIndex(3), now + 2.0 * DT).unwrap();
    assert!((later.motion.position[0] - x - 2.0).abs() < 1e-3);
    assert!(!later.extrapolated);
    // With the updates stopped, it is extrapolated, then stale.
    let sample = session.sample(GhostIndex(3), now + 0.3).unwrap();
    assert!(sample.extrapolated && !sample.stale);
    let sample = session.sample(GhostIndex(3), now + 1.0).unwrap();
    assert!(sample.stale);

    // The client's own character, then control of it.
    session.on_lifecycle(&spawn(5, 50, EntityKind::Ped, at(100.0, 0.0)));
    session.next_event();
    let grant = ServerLifecycle::Control(ControlGrant {
        ghost: GhostIndex(5),
        subscription: SubscriptionRevision(5),
        epoch: AuthorityEpoch(2),
    })
    .to_bytes(&config())
    .unwrap();
    assert_eq!(session.on_lifecycle(&grant), None);
    // The spawn's rotation went through quantization; position did not.
    match session.next_event() {
        Some(Event::ControlGranted {
            ghost: GhostIndex(5),
            entity: granted,
            motion,
        }) => {
            assert_eq!(granted, entity(50));
            assert_eq!(motion.position, [100.0, 0.0, 0.0]);
        }
        other => panic!("expected control, got {other:?}"),
    }
    assert_eq!(session.sample(GhostIndex(5), now), None);
    session.set_own_motion(at(101.0, 3.0));
    let uplink = ClientStatePacket::from_bytes(&session.uplink().unwrap(), &config()).unwrap();
    assert_eq!(uplink.reports.len(), 1);
    assert_eq!(uplink.reports[0].ghost, GhostIndex(5));
    assert_eq!(uplink.reports[0].epoch, AuthorityEpoch(2));
    assert_eq!(uplink.reports[0].motion.position, [101.0, 0.0, 0.0]);
    assert_eq!(uplink.reports[0].motion.velocity, [3.0, 0.0, 0.0]);
    let acked: Vec<u16> = uplink.ack.unwrap().seqs().collect();
    assert_eq!(acked.len(), 11);

    // Despawning the own entity ends control first.
    let despawn = |subscription| {
        ServerLifecycle::Despawn(DespawnRecord {
            ghost: GhostIndex(5),
            subscription: SubscriptionRevision(subscription),
            reason: DespawnReason::StreamOut,
        })
        .to_bytes(&config())
        .unwrap()
    };
    assert_eq!(session.on_lifecycle(&despawn(4)), None);
    assert_eq!(session.stats().protocol_errors, 1);
    assert!(session.on_lifecycle(&despawn(5)).is_some());
    assert!(matches!(
        session.next_event(),
        Some(Event::ControlLost { .. })
    ));
    assert!(matches!(
        session.next_event(),
        Some(Event::Despawned { .. })
    ));
    assert_eq!(session.next_event(), None);
    assert_eq!(session.own(), None);
    assert_eq!(session.bindings().count(), 1);
}

#[test]
fn vehicles_curve_between_states() {
    let mut session = Session::new(config(), Timing::provisional());
    // A car turning a quarter circle of 10 m radius over one second,
    // sent once at each end.
    let r = 10.0f32;
    let speed = r * core::f32::consts::FRAC_PI_2;
    let start = at(0.0, speed);
    let end = MotionState {
        position: [r, r, 0.0],
        rotation: [0.0, 0.0, 0.0, 1.0],
        velocity: [0.0, speed, 0.0],
    };
    session.on_lifecycle(&spawn(1, 10, EntityKind::Vehicle, start));
    session.on_state(
        &state(0, 0, vec![StateEntry::full(GhostIndex(1), start)]),
        LATENCY,
    );
    session.on_state(
        &state(1, 30, vec![StateEntry::full(GhostIndex(1), end)]),
        1.0 + LATENCY,
    );
    // Drawn between the two states once the second arrives: on the arc,
    // where a straight line would cut the corner by more than 2 m.
    let sample = session.sample(GhostIndex(1), 1.0 + LATENCY).unwrap();
    assert!(!sample.extrapolated);
    let [x, y, _] = sample.motion.position;
    assert!(x > 1.0 && x < r - 1.0, "between the states: {x}, {y}");
    let from_center = (x * x + (y - r) * (y - r)).sqrt();
    assert!((from_center - r).abs() < 0.3, "{x}, {y}");
}
