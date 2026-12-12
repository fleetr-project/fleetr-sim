//! Example: a toy replicated counter (a grow-only CRDT) on the harness.
//!
//! Each node counts its own increments in its slot and gossips its vector
//! every few ticks; receivers merge by element-wise max. Under drops,
//! duplicates, reordering, partitions and crash-restart, every node must
//! converge to the number of accepted increments once faults stop.

use fleetr_sim::{Faults, Input, Node, NodeId, Sim, Time};

const N: usize = 3;
const GOSSIP_EVERY: Time = 3;

#[derive(Clone)]
struct Counter {
    id: NodeId,
    /// Persisted: survives crashes (models a durable write per increment).
    slots: Vec<u64>,
}

impl Counter {
    fn value(&self) -> u64 {
        self.slots.iter().sum()
    }
}

impl Node for Counter {
    type Msg = Vec<u64>;
    type Cmd = ();

    fn handle(&mut self, now: Time, input: Input<Vec<u64>, ()>) -> Vec<(NodeId, Vec<u64>)> {
        match input {
            Input::Command(()) => self.slots[self.id] += 1,
            Input::Message { msg, .. } => {
                for (mine, theirs) in self.slots.iter_mut().zip(msg) {
                    *mine = (*mine).max(theirs);
                }
            }
            Input::Tick if now.is_multiple_of(GOSSIP_EVERY) => {
                return (0..N)
                    .filter(|&p| p != self.id)
                    .map(|p| (p, self.slots.clone()))
                    .collect();
            }
            Input::Tick => {}
        }
        vec![]
    }

    fn recover(&self) -> Self {
        self.clone()
    }
}

fn run(seed: u64) -> Sim<Counter> {
    let nodes = (0..N)
        .map(|id| Counter {
            id,
            slots: vec![0; N],
        })
        .collect();
    let mut sim = Sim::new(nodes, seed, Faults::CHAOS);
    let mut accepted = 0;
    for _ in 0..300 {
        let id = sim.rng().below(N as u64) as NodeId;
        if sim.command(id, ()) {
            accepted += 1;
        }
        sim.step();
    }
    // Stop faults, bring everyone back, and let gossip settle.
    sim.faults = Faults::NONE;
    sim.heal();
    (0..N).for_each(|id| sim.restart(id));
    sim.run(20);
    for (id, node) in sim.nodes().iter().enumerate() {
        assert_eq!(node.value(), accepted, "seed {seed}: node {id} diverged");
    }
    sim
}

#[test]
fn counter_converges_under_chaos() {
    for seed in 0..200 {
        let s = run(seed).stats();
        assert!(s.dropped > 0 && s.reordered > 0, "seed {seed}: {s:?}");
    }
}

#[test]
fn counter_run_replays_by_seed() {
    assert_eq!(run(9).trace(), run(9).trace());
}
