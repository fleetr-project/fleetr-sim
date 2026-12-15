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

## Invariant checks

`sim.run_checked(ticks, |sim| -> Result<(), String>)` calls the checker after every step and stops at the first `Err`. The `Violation` it returns carries the seed, the virtual time, the message and the last 30 trace events; its `Display` form is meant to be pasted into a bug report. Build the same `Sim` with that seed (and the same workload) and the failure replays exactly. A checker for end states (convergence) is just an ordinary function called after faults stop: `sim.faults = Faults::NONE; sim.heal(); /* restart everyone */ sim.run(n);`.

## Multi-role systems (controller, scheduler, agents, API store)

Audit of what the API assumes, and what that means for a system with several roles:

| Assumption | Effect on multi-role systems | Handling |
|---|---|---|
| One `Msg` and one `Cmd` type for the whole cluster | Roles have different message sets | Use one enum for messages and one wrapper type per cluster member (`enum Actor { Store(..), Controller(..), .. }` inside a `Member { id, actor }`). No API change needed. |
| Nodes are dense ids `0..n` | Roles have no names | New `Node::role()` (default `"node"`) and `Sim::ids_with_role(role)` look ids up by label; the simulator never behaves differently per role. |
| Every live node gets a `Tick` per virtual tick | Roles run at different periods | The node counts ticks itself (`now.is_multiple_of(period)`), as the reference scenario does. |
| `recover()` rebuilds from persisted state only | Roles persist different things | Each role decides: the store and the desired replica count are durable, an agent forgets what it ran. |
| Random partition and crash target any node | The API store can be crashed or cut off like any other node | Intended: it is a node. Use `Faults::max_down` to bound simultaneous crashes, or the manual `crash` / `partition` to target a role. |
| Faults are the only perturbation | Convergence needs a quiet period | `sim.faults = Faults::NONE; sim.heal(); restart all; run(n)`. |

Reference scenario: `tests/cluster.rs` models a fake API store (objects with a uid and a revision, compare-and-swap bind), a controller keeping a desired replica count, two schedulers and three agents that report Pod phase. These are small reference models, not copies of the real crates. The tests run 150 seeds under `Faults::CHAOS` with safety checked every step (no pod uid runs on two agents at once, bound nodes are agents, running implies bound), assert that faults happened, and assert convergence to the desired replica count after healing. A scheduler that binds without compare-and-swap is caught on 42 of 100 seeds (measured), and the failing seed replays to an identical `Violation`.

Not covered by the reference scenario: lease expiry versus a slow reconcile (needs a node lease object and a notion of reconcile duration; see follow-ups) and per-pod phase transitions beyond Running.

### How fleetr-ctrl, fleetr-sched and fleetr-agent adopt it

Each crate must expose its logic as a sans-IO state machine that fits `Node`: a `handle(now, input) -> Vec<(destination, message)>` step with no clock, sockets or threads, plus a `recover()` that keeps only what the real component persists. The API store actor can be the fake from `tests/cluster.rs` or a thin adapter around `fleetr-api`'s in-memory API. Each crate adds `fleetr-sim` as a dev-dependency and a chaos test over many seeds with the invariants above.

Proposed follow-up Issues (to be opened by a human or the planner; they are outside this repo):
- fleetr-ctrl: adapter running the Deployment reconciler under `Faults::CHAOS` with the store fake; invariant "no duplicate Pod creation after a partition heals".
- fleetr-sched: adapter running filter/score/CAS bind with two schedulers; invariant "no Pod is bound twice".
- fleetr-agent: adapter running the sync loop and node lease renewal; invariant "an agent never reports ready for a Pod that was deleted" and lease expiry versus slow reconcile.
