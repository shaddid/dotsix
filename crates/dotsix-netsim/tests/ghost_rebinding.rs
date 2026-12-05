//! Plan section 6.1: a delayed state update must never be applied to an entity
//! that has since been bound to the same ghost index.
//!
//! The server reuses a single ghost index for a long series of entities while
//! state packets cross a lossy, duplicating, heavily reordering link, starting
//! just before the 16-bit sequence number wraps.

use dotsix_netsim::{LinkConfig, SimLink};
use dotsix_protocol::ghost::{GhostAllocator, GhostIndex, GhostTable};
use dotsix_protocol::ids::{EntityAllocator, EntityRef, WorldSessionEpoch};
use dotsix_protocol::seq::SeqExtender;

#[derive(Clone)]
struct StatePacket {
    seq: u16,
    index: GhostIndex,
    /// The entity the server meant; test bookkeeping only, never sent on a real wire.
    truth: EntityRef,
}

#[derive(Default)]
struct Tally {
    applied: u32,
    rejected: u32,
    misapplied: u32,
}

fn receive(
    packet: &StatePacket,
    extender: &mut SeqExtender,
    table: &GhostTable,
    tally: &mut Tally,
) {
    let resolved = extender
        .extend(packet.seq)
        .and_then(|seq| table.resolve(packet.index, seq));
    match resolved {
        Some(entity) if entity == packet.truth => tally.applied += 1,
        Some(_) => tally.misapplied += 1,
        None => tally.rejected += 1,
    }
}

#[test]
fn late_state_never_lands_on_a_rebound_ghost_index() {
    let config = LinkConfig {
        latency_ms: 40,
        jitter_ms: 120,
        loss: 0.05,
        duplicate: 0.05,
        reorder: 0.3,
        reorder_extra_ms: 250,
    };
    let mut link = SimLink::new(config, 0xC0FFEE);
    let mut entities = EntityAllocator::new(WorldSessionEpoch(1));
    // Capacity 1 forces every entity onto index 0.
    let mut server = GhostAllocator::new(1).unwrap();
    let mut client = GhostTable::new(1).unwrap();
    let mut extender = SeqExtender::new();
    let mut tally = Tally::default();

    // Start near the top of the 16-bit space so the run crosses a wrap.
    let mut next_seq: u64 = 65_000;

    for _ in 0..400 {
        let entity = entities.allocate().unwrap();
        let index = server.bind(entity).unwrap();
        // The spawn record travels on the reliable channel; modelled as
        // arriving at once, which is the hardest case for late state packets.
        client.bind(index, entity, next_seq).unwrap();

        for _ in 0..5 {
            link.send(StatePacket {
                seq: next_seq as u16,
                index,
                truth: entity,
            });
            next_seq += 1;
            for packet in link.advance(33) {
                receive(&packet, &mut extender, &client, &mut tally);
            }
        }

        // Despawn: the server stops sending state, the client unbinds and
        // acknowledges, and only then may the index be reused.
        server.begin_release(entity).unwrap();
        client.unbind(index).unwrap();
        server.release_acked(index).unwrap();
    }
    for packet in link.advance(10_000) {
        receive(&packet, &mut extender, &client, &mut tally);
    }

    assert!(next_seq > 65_536, "the run must cross the 16-bit wrap");
    assert_eq!(
        tally.misapplied, 0,
        "stale state applied to a rebound index"
    );
    assert!(
        tally.applied > 500,
        "too few packets applied: {}",
        tally.applied
    );
    assert!(
        tally.rejected > 100,
        "too few late packets to exercise the rule: {}",
        tally.rejected
    );
}
