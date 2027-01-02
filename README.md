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

## Cert renewal outage measurement

`tests/cert_renewal_sweep.rs` measures the real
`fleetr_agent::cert::PodCertPlanner` at its default config (renew when
one half of validity remains, fleetr-agent#79; backoff 10 s doubling
to a 300 s cap, no jitter), the fault-injection measurement behind
the hypothesis in fleetr#310 that renewing at half of validity rides
out an API outage shorter than one third of validity. One Pod leaf of
one-hour validity (renewal due at t=1800 s, expiry t=3600 s) is
driven once per simulated second through an outage window of swept
length and start offset relative to the renewal point (every 60 s
from 1200 s before to 600 s after it, 31 offsets per length; no
jitter is modelled, the dense offset sweep covers every alignment of
outage end against the backoff schedule). Requests inside the outage
fail, the first request outside it succeeds and ends the run. A run
counts as expired when the successful renewal lands at or after
expiry. Run `cargo test --test cert_renewal_sweep -- --nocapture`
for the table.

Measured (31 start offsets per row):

```text
outage_len_s  len/validity  runs  expired  expired_frac  worst_gap_s  max_attempts
           0         0.000    31        0         0.000            0             1
         300         0.083    31        0         0.000            0             6
         600         0.167    31        0         0.000            0             7
         900         0.250    31        0         0.000            0             8
        1080         0.300    31        0         0.000            0             9
        1199         0.333    31        0         0.000            0             9
        1200         0.333    31        0         0.000            0             9
        1500         0.417    31        0         0.000            0            10
        1800         0.500    31       5         0.161           10            11
```

The headline now holds with margin. Under the previous
one-third-remaining default (fleetr-sim#20) a 1199 s outage starting
at the renewal point renewed 10 s after expiry; at the
half-remaining default the same outage ends at t=2999 s and renews
at t=3010 s. The bound the sweep asserts: any outage ending at or
before t=3310 s, the last backoff attempt before expiry (attempt
schedule from the renewal point: 1800, 1810, 1830, 1870, 1950, 2110,
2410, 2710, 3010, 3310, then 3610), never lets the leaf expire --
for an outage starting at the renewal point that is 1510 s, about
0.42 of validity. Only a half-validity outage can expire the leaf,
and then by at most the pinned worst case of 10 s (1800 s from the
renewal point ends at expiry; the next attempt is t=3610 s). A
planner misconfigured to renew only at expiry is caught by the same
sweep (expired even with no outage), so the zero rows are not
vacuous.

Hypothesis: these numbers carry over to a real deployment only if
real API outages are clean windows (every request inside fails,
every request outside succeeds) and the agent shell polls the
planner at about the modelled cadence with negligible request
latency. Verification method: against a real server, kill the CSR
endpoint for a third of a short-lived leaf's validity starting at
its renewal point and check whether the Pod serves with an expired
leaf, and for how long.

## Revocation propagation measurement

`tests/revocation_sweep.rs` measures how long a revoked Pod/Service
leaf stays usable as a function of the agent's revoked-serial fetch
cadence and an API outage, against the one-hour leaf validity bound
(revocation distribution, fleetr-pki `docs/pod-mtls.md` child issue
5). The agent-side fetch planner (fleetr-agent#83) is not on
fleetr-agent main yet, so the sweep models its stated shape
directly instead of driving it: fetch every cadence interval, on
failure retry after a backoff of 10 s doubling to a 300 s cap (the
cert planner's shape), reset on success. One leaf issued at t=0
(expiry t=3600 s) is revoked at a seeded uniform offset inside its
validity, the agent's first fetch is at a seeded uniform phase, and
for a nonzero outage the window is placed so the revocation lands
at a seeded uniform point inside it -- the revocation is recorded
server-side while this agent cannot reach the API. The first
successful fetch at or after the revocation enforces it; a run
counts as after-expiry when enforcement lands at or after expiry.
500 seeds per cell, the same seeds in every cell. Run
`cargo test --test revocation_sweep -- --nocapture` for the table.

Measured (500 seeds per row):

```text
cadence_s  outage_s  runs  worst_delay_s  mean_delay_s  after_expiry  after_expiry_frac
       10         0   500              9           4.8             1              0.002
       10       600   500            618         335.5            50              0.100
       10      1200   500           1217         685.3           103              0.206
       10      1800   500           1818        1047.9           140              0.280
       30         0   500             29          15.0             3              0.006
       30       600   500            637         345.0            50              0.100
       30      1200   500           1237         694.9           103              0.206
       30      1800   500           1837        1057.7           140              0.280
       60         0   500             59          29.9             4              0.008
       60       600   500            667         360.5            51              0.102
       60      1200   500           1267         710.0           104              0.208
       60      1800   500           1867        1073.0           143              0.286
      300         0   500            299         150.0             29              0.058
      300       600   500            875         472.6            68              0.136
      300      1200   500           1471         821.8           118              0.236
      300      1800   500           2047        1184.8           159              0.318
```

The bound the sweep asserts in every cell: delay is at most
outage + max(cadence, backoff cap), because attempts are spaced at
most that far apart and the outage ends at most its length after
the revocation. With no outage that is the cadence bound (worst
delay 59 s at the 60 s cadence, mean 29.9 s, about half the
cadence); a revocation issued at least the bound before expiry is
therefore always enforced before expiry, and after-expiry runs
come only from revocations inside that last window. At the 60 s
cadence a third-of-validity outage keeps the worst sampled delay
at 1267 s against the 1500 s bound, so a revocation issued in the
first 2100 s of validity always beats expiry even then.

Cadence choice matters mainly without an outage, and at the loose
end. Under a third-of-validity outage, tightening 60 s to 10 s
buys only about 25 s of mean delay (710.0 s to 685.3 s) because
the remaining outage and the backoff schedule dominate; loosening
to 300 s costs about 112 s of mean delay under the same outage
and, with no outage, leaves a revoked leaf usable for a mean of
150 s with 5.8% of revocations outliving the leaf. The
after-expiry fraction tracks mean delay over validity (a
revocation uniformly placed in validity outlives the leaf roughly
when it lands within one delay of expiry), so no cadence makes
late-validity revocations beat expiry during a long outage; the
one-hour validity itself is the backstop there. A cadence longer
than validity is caught by the same sweep (worst no-outage delay
far over 300 s, revocations outliving the leaf with no outage), so
the small-delay rows are not vacuous.

Hypothesis: these numbers carry over to a real deployment only if
real API outages are clean windows (every fetch inside fails,
every fetch outside succeeds), request latency is negligible
against the cadence, and the landed planner keeps the modelled
cadence/backoff shape. The uniform-inside-the-outage placement is
pessimistic for revocations issued before an outage starts, which
enforce within one cadence. Verification method: when
fleetr-agent#83 lands, drive the real planner through the same
seeded cells and compare the table; against a real server, revoke
a leaf during an API outage of a third of its validity and check
the enforcement delay against the 1500 s bound.
