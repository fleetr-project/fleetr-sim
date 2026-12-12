# fleetr-sim

Deterministic simulator and fault-injection harness (seeded PRNG, virtual clock, drop/delay/reorder/partition/crash).

Part of [fleetr](https://github.com/fleetr-project/fleetr). Goals, rules and the task queue live in the integration repo:
[GOAL.md](https://github.com/fleetr-project/fleetr/blob/main/GOAL.md), [RULES.md](https://github.com/fleetr-project/fleetr/blob/main/RULES.md), [Issues](https://github.com/fleetr-project/fleetr/issues).

Run the quality gate with `bash scripts/check.sh`.

## API

Implement `Node` for any sans-IO state machine and run N copies with `Sim`:

```rust
use fleetr_sim::{Faults, Input, Node, NodeId, Sim, Time};

impl Node for MyNode {
    type Msg = MyMsg;   // Clone + Debug
    type Cmd = MyCmd;   // Debug
    fn handle(&mut self, now: Time, input: Input<MyMsg, MyCmd>) -> Vec<(NodeId, MyMsg)> { /* ... */ }
    fn recover(&self) -> Self { /* fresh node from persisted state only */ }
}

let mut sim = Sim::new(nodes, seed, Faults::CHAOS);
sim.command(0, cmd);   // external input to a live node
sim.run(1000);         // advance the virtual clock
```

- `Input`: `Message { from, msg }`, `Tick` (one per virtual tick per live node), `Command(cmd)`.
- `Faults` (permille per step): `drop`, `duplicate`, `max_delay` (delivery after `1..=1+max_delay` ticks, so messages reorder), `partition` / `heal` (random two-way split), `crash` / `restart` (capped by `max_down`). `Faults::NONE` and `Faults::CHAOS` are presets; `sim.faults` can change between steps.
- Manual faults: `crash(id)` (replaces the node with `recover()`), `restart(id)`, `partition(&group)`, `heal()`.
- Determinism: all randomness comes from one seeded `Rng`; use `sim.rng()` for workload choices so they replay too. `sim.trace()` records every send, delivery, drop, duplicate, command, crash, restart and partition; the same seed and inputs give an equal trace.
- `sim.stats()` counts delivered, dropped, duplicated, reordered messages, partitions, crashes and restarts, so tests can assert faults actually happened.

Example: `tests/counter.rs` runs a replicated grow-only counter under chaos over 200 seeds and checks convergence.
