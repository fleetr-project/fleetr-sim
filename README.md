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
- `Faults` (permille per step): `drop`, `duplicate`, `max_delay` (delivery after `1..=1+max_delay` ticks, so messages reorder), `partition` / `heal` (random two-way split), `crash` / `restart` (capped by `max_down`), `torn` (a crash lands mid-persist; see below). `Faults::NONE` and `Faults::CHAOS` are presets; `sim.faults` can change between steps.
- Manual faults: `crash(id)` (replaces the node with `recover()`), `crash_torn(id)`, `restart(id)`, `partition(&group)`, `heal()`.
- Determinism: all randomness comes from one seeded `Rng`; use `sim.rng()` for workload choices so they replay too. `sim.trace()` records every send, delivery, drop, duplicate, command, crash, torn crash, restart and partition; the same seed and inputs give an equal trace.
- `sim.stats()` counts delivered, dropped, duplicated, reordered messages, partitions, crashes, torn crashes and restarts, so tests can assert faults actually happened.

## Torn writes

A clean crash stops between handled inputs, so every persist is durable. A torn-write crash lands mid-persist: only a prefix of the node's last persist batch reached disk, possibly empty, possibly with its last record truncated. Earlier batches are already durable and are never shortened (no lost fsync, no bit flips).

A node opts in with two defaulted `Node` methods:

- `last_persist_record_lens()` — byte lengths of the records in the most recent persist batch (the writes from the last handled input). Empty by default.
- `recover_torn(tear)` — rebuild from durable state plus the surviving prefix. `tear: TornWrite` says how many whole records survived (`keep_records`) and how many bytes of the next record are on disk truncated (`partial_bytes`); discarding that partial tail is the node's own framing contract. The default ignores the tear and calls `recover()`.

The simulator draws the surviving byte prefix uniformly from `0..=batch_bytes` on the seeded `Rng`, records it as `Event::TornCrash`, and counts it in `Stats::torn_crashes`. Enable it per workload with `Faults { torn: 500, ..Faults::CHAOS }` (permille of crashes that are torn) or manually with `crash_torn(id)`. Both presets keep `torn: 0`, and a disabled torn fault consumes no randomness, so existing seeded runs are byte-identical until a workload opts in.

Exact follow-up for the consumer in fleetr-raft (companion Issue to be filed there; this crate does not edit that repo): in `fleetr-raft/tests/sim.rs`, have `Host` remember the persist batch of its last `Output` (snapshot, hard state and entries, in the order `process` applies them, each with a record byte length), implement `last_persist_record_lens` from it and `recover_torn` by applying only the surviving prefix of that batch to the pre-batch `Disk` (discarding a partial tail record) before `Node::restore`; run the safety scenarios with `Faults { torn: <rate>, .. }`, assert `stats.torn_crashes > 0`, and delete the `shortcut:` comment about atomic `Output` persistence. Hypothesis: Raft safety holds under torn writes because a torn batch is a prefix of a batch the host contract already allows to be lost entirely; verify with that scenario over many seeds.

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

Reference scenario: `tests/cluster.rs` models a fake API store (objects with a uid and a revision, compare-and-swap bind, node leases with an expiry tick that agents renew), a controller keeping a desired replica count, two schedulers and three agents that report Pod phase. The controller's reconcile is slow: it reads a snapshot, then writes after a configurable number of ticks, and the write is one atomic compare-and-swap on the Pod membership revision, so a stale reconcile is dropped instead of acting on an old view. A Pod bound to a Node whose lease has expired is evicted and replaced for the same replica slot in that same write. These are small reference models, not copies of the real crates. The tests run 150 seeds under `Faults::CHAOS` with safety checked every step (no pod uid runs on two agents at once, no two live Pods share a replica slot, bound nodes are agents, running implies bound), assert that faults happened, and assert convergence to the desired replica count after healing. A scheduler that binds without compare-and-swap is caught on 42 of 100 seeds (measured), a reconcile that writes without the membership compare-and-swap is caught on 45 of 100 seeds (measured; it creates a duplicate Pod for a slot), and a counter asserts leases really expired during in-flight reconciles across the seeds (14 times over 60 seeds, measured), so the no-duplicate invariant is not vacuous. Failing seeds replay to an identical `Violation`.

Not covered by the reference scenario: per-pod phase transitions beyond Running.

### How fleetr-ctrl, fleetr-sched and fleetr-agent adopt it

Each crate must expose its logic as a sans-IO state machine that fits `Node`: a `handle(now, input) -> Vec<(destination, message)>` step with no clock, sockets or threads, plus a `recover()` that keeps only what the real component persists. The API store actor can be the fake from `tests/cluster.rs` or a thin adapter around `fleetr-api`'s in-memory API. Each crate adds `fleetr-sim` as a dev-dependency and a chaos test over many seeds with the invariants above.

Proposed follow-up Issues (to be opened by a human or the planner; they are outside this repo):
- fleetr-ctrl: adapter running the Deployment reconciler under `Faults::CHAOS` with the store fake; invariant "no duplicate Pod creation after a partition heals".
- fleetr-sched: adapter running filter/score/CAS bind with two schedulers; invariant "no Pod is bound twice".
- fleetr-agent: adapter running the sync loop and node lease renewal; invariant "an agent never reports ready for a Pod that was deleted" and lease expiry versus slow reconcile.

## Rollout-analysis false-action measurement

`tests/analysis_sweep.rs` measures the fleetr-metrics analysis evaluator
(`evaluate_error_ratio`) under synthetic traffic, the measurement
fleetr-metrics `docs/metrics.md` child issue 7 requires before a rollback
controller acts on verdicts. Per seed: ~1 request/s pushed as cumulative
counters every 15s for 45 minutes, 5% of batches dropped, 10% delayed
30-120s (arriving out of order), and a producer counter reset in 30% of
seeds. Three regimes (healthy 1.5% errors, breaching 20% errors, and a
healthy-to-breaching switch mid-window) are judged every 120s over a grid
of threshold (0.02/0.05/0.10) x window (60s/300s/900s) x min-samples
(10/100/500), all cells on the same traffic per seed. 200 seeds per
scenario, 3,200 evaluations per cell and regime; evaluations within a
seed share overlapping windows, so rates are per evaluation, not per
independent trial. Run `cargo test --test analysis_sweep -- --nocapture`
for the full table.

Headline numbers (measured on this synthetic traffic):

- Default-shaped rule (threshold 0.05, window 300s, min-samples 100):
  false-breach 0/3,200 healthy evaluations, missed breach 0/3,200
  breaching evaluations.
- A tight threshold false-breaches often at short windows and less as
  the window grows: at threshold 0.02, min-samples 10, false-breach is
  758/3,200 (23.7%) at a 60s window, 441/3,200 (13.8%) at 300s, and
  169/3,200 (5.3%) at 900s. At threshold 0.05 the 60s window still
  false-breaches 32/3,200 (1.0%).
- Min-samples above what the window can contain at this request rate
  (100 in 60s, 500 in 300s) makes every verdict insufficient-data in
  both regimes: the floor must be sized to the window and traffic, or
  the rule never fires at all.
- Switch scenario under the default-shaped rule: 0/800 false breaches
  before the switch, detection in 1,800/1,800 evaluations once the
  window is fully breaching traffic, and the first breach within one
  window (300s) of the switch in 200/200 seeds (worst lag 150s at the
  120s evaluation cadence).
- Dropped/delayed batches and counter resets mostly cost data, not
  correctness: the only insufficient-data verdicts at reachable
  min-samples are 11/3,200 (0.3%) in the 60s window, because cumulative
  counters make a dropped intermediate batch lose no requests.

Hypothesis: these rates carry over to real traffic only if real error
processes are roughly independent per request at a similar rate; bursty
or correlated errors would false-breach more at every window.
Verification method: replay the same sweep against recorded
production-shaped traffic once a metrics producer exists, and compare
the table cell by cell.

## Evacuation false-action measurement

`tests/evacuation_sweep.rs` measures `fleetr_ctrl::plan_evacuation` at
the default `EvacuateConfig`, the fault-injection measurement the
defaults in fleetr-ctrl#35 name as their verification. Seeded synthetic
Node-condition traces (500 seeds per scenario, 600 one-second ticks per
seed, `EvacuateState` threaded tick to tick) cover healthy flapping
near the threshold, a sustained disk-error failure with lease renewals
stopped, each signal alone, and coincident transient signals. Run
`cargo test --test evacuation_sweep -- --nocapture` for the table.

Headline numbers (measured on these synthetic traces):

- Healthy flapping (one noisy subsystem at a time, lease renewals
  jittered to every 5-20s against the 10s TTL): 0/500 seeds
  false-evacuated, peak score 68 against the 70 threshold, with 8,565
  of 300,000 ticks scoring 60 or more. The margin at the observed peak
  is 2 points.
- Sustained disk-error failure with lease renewals stopped: 500/500
  seeds latched, detection delay 19-23 ticks (mean 21.04) from onset,
  inside the stated 23-tick bound. Detection waits for lease delay to
  accrue (disk-error alone is 50 points, under the threshold) and for
  the persistence requirement (`persistence_ticks` default 3,
  fleetr-ctrl#74): 3 consecutive ticks at or above the threshold.
- Single signals never evacuate at the defaults: sustained disk-error
  with a fresh lease peaks at 50 (0/500 latched) and lease delay alone
  caps at 40 (0/500 latched).
- Coincident transients (disk-error and memory-pressure each true
  independently on 10% of ticks, fresh lease, no sustained failure):
  0/500 seeds false-evacuated, with 3,527 ticks scoring 80 (both
  signals true), so the zero is not vacuous. Before the persistence
  requirement (fleetr-ctrl#74) this scenario false-evacuated in
  500/500 seeds; a single coincident tick no longer latches.
- Hysteresis holds as specified: a latched Node whose score flaps
  inside the 40-69 band stays latched on every tick, and unlatches
  only below the 40 clear threshold.

Hypothesis: these rates carry over to a real cluster only if real
condition flapping matches these traces (burst lengths, duty cycles,
lease jitter, signal independence). Verification method: replay the
same sweep against recorded Node-condition and lease traces once the
server loop wires evacuation in, and compare scenario by scenario.
