//! Packing headroom flap measurement for `fleetr_ctrl::plan_packing`
//! (fleetr-sim#18): the simulator verification the `PackConfig` default
//! headroom (10%) in fleetr-ctrl names as its hypothesis check. Seeded
//! synthetic clusters whose load drifts over ticks are driven through
//! the real planner at each headroom in a grid; the plan's moves are
//! applied, and a scheduler stand-in binds arriving Pods, so a flap is
//! observable two ways: a Pod packing moves and later moves again, or
//! a Node packing emptied receiving Pods again (the scheduler had to
//! wake it because no awake Node fit an arrival).
//!
//! The workload trace (Node capacities, every Pod's birth/death tick,
//! requests, move cost, and request drift) is generated per seed
//! before the run and is identical at every headroom, so headroom is
//! the only variable. Every random choice comes from a seeded
//! `fleetr_sim::Rng`, so a seed reproduces its trace exactly.
//!
//! Scheduler stand-in: an arriving Pod binds to the least-loaded
//! awake (occupied) Node that fits it within full capacity; only if
//! no awake Node fits does it wake the least-loaded empty Node. This
//! models emptied Nodes sleeping until capacity forces a wake-up.
//! Packing itself never targets an empty Node (planner rule), so a
//! wake-up is the only way an emptied Node receives Pods again.
//!
//! Measured (50 seeds, 120 ticks each; run with `-- --nocapture`
//! for the table; per run unless stated):
//!
//! ```text
//! headroom%  moves  flaps (pod-reflap + node-reopen)  emptied  blocked/tick
//!         0  93.30  42.48 (31.28 + 11.20)             13.82    6.07
//!         5  44.46  10.54 ( 6.12 +  4.42)              6.94    6.36
//!        10  25.56   3.12 ( 1.42 +  1.70)              4.00    6.55
//!        20  13.48   0.96 ( 0.46 +  0.50)              2.30    6.95
//!        30   5.20   0.16 ( 0.10 +  0.06)              1.08    7.28
//! ```
//!
//! The flap counter fires in every regime, hardest at 0% headroom
//! (42.48 flaps/run, ~3.1 flaps per Node-emptying): packing to full
//! leaves no slack, so arrivals wake emptied Nodes and later plans
//! move the same Pods again. The 10% default sits near the knee:
//! 4.00 emptyings/run at 0.78 flaps per emptying, versus 5% buying
//! 1.7x the emptyings at 1.9x the flaps per emptying, and 20%
//! halving flaps per emptying (0.42) but giving up 42% of the
//! emptyings. Recommendation: keep the 10% default; this synthetic
//! evidence does not justify changing it, and 20% is the candidate
//! if real-load data later shows flap cost dominating. Blocked
//! candidates per tick rise with headroom as expected; the count
//! includes every occupied Node a plan could not empty that tick,
//! so it is near the occupied-Node count by construction. Unbound
//! arrivals stayed near 1/run at every headroom, so saturation is
//! not driving the table. This is synthetic-load evidence, not
//! real-load proof.
//!
//! Hypothesis: these rates carry over to a real cluster only if real
//! arrival/departure/request drift looks like these traces and the
//! real scheduler spreads like the stand-in. Verification method:
//! replay the same sweep against recorded Pod lifecycle traces from a
//! real deployment once packing is wired into the server loop.

use std::collections::{BTreeMap, BTreeSet};

use fleetr_ctrl::{plan_packing, MoveCost, PackConfig, PackInput, PackNode, PackPod};
use fleetr_sim::Rng;

/// Seeds per headroom; the same seeds (and traces) at every headroom.
const SEEDS: u64 = 50;
/// Ticks per run; one tick is one packing interval.
const TICKS: u64 = 120;
/// Headroom grid, percent: 0, below/at/above the 10% default.
const HEADROOMS: [u32; 5] = [0, 5, 10, 20, 30];
/// Nodes per synthetic cluster.
const NODES: u64 = 8;

/// One Pod in the pre-generated trace. `node` is placement state,
/// mutated during a run; everything else is fixed by the trace.
#[derive(Clone, Debug)]
struct TracePod {
    name: String,
    birth: u64,
    death: u64,
    cpu: u64,
    memory: u64,
    move_cost: MoveCost,
    /// Request drift: at `tick`, cpu/memory scale to these values.
    /// At most one drift event, to keep the trace readable.
    drift: Option<(u64, u64, u64)>,
}

#[derive(Clone, Debug)]
struct Trace {
    nodes: Vec<PackNode>,
    pods: Vec<TracePod>,
}

/// Generate the workload for one seed. Initial Pods are born at tick 0
/// filling roughly 45-60% of total capacity; afterwards arrivals and
/// departures keep the load wandering around that band, so packing
/// usually has something to empty but targets are not trivially free.
fn trace(seed: u64) -> Trace {
    let mut rng = Rng::new(seed.wrapping_mul(0x9e37_79b9).wrapping_add(18));
    let nodes: Vec<PackNode> = (0..NODES)
        .map(|i| PackNode {
            name: format!("node{i}"),
            cpu_capacity: 800 + rng.below(5) * 100,
            memory_capacity: 800 + rng.below(5) * 100,
        })
        .collect();
    let total_cpu: u64 = nodes.iter().map(|n| n.cpu_capacity).sum();
    let target_cpu = total_cpu * (45 + rng.below(16)) / 100;

    let mut pods = Vec::new();
    let mut next_id = 0u64;
    let mut make_pod = |rng: &mut Rng, birth: u64| {
        let cpu = 40 + rng.below(121);
        let memory = 40 + rng.below(121);
        let move_cost = match rng.below(100) {
            0..=2 => MoveCost::Forbidden,
            3..=12 => MoveCost::High,
            _ => MoveCost::Normal,
        };
        // Lifetime 30..=90 ticks (mean 60), so departures roughly
        // balance the arrival rate below at the initial Pod count.
        let death = birth + 30 + rng.below(61);
        let drift = if rng.chance(300) && death > birth + 20 {
            let at = birth + 10 + rng.below(death - birth - 20);
            Some((
                at,
                (cpu * (60 + rng.below(81)) / 100).max(10),
                (memory * (60 + rng.below(81)) / 100).max(10),
            ))
        } else {
            None
        };
        let pod = TracePod {
            name: format!("pod{next_id}"),
            birth,
            death,
            cpu,
            memory,
            move_cost,
            drift,
        };
        next_id += 1;
        pod
    };

    let mut placed_cpu = 0u64;
    while placed_cpu < target_cpu {
        let pod = make_pod(&mut rng, 0);
        placed_cpu += pod.cpu;
        pods.push(pod);
    }
    // Arrivals: mean 0.75 per tick, roughly balancing departures
    // (~50 live Pods / mean lifetime 60 ticks), so total load
    // wanders instead of saturating or draining.
    for tick in 1..TICKS {
        let arrivals = u64::from(rng.chance(700)) + u64::from(rng.chance(50));
        for _ in 0..arrivals {
            pods.push(make_pod(&mut rng, tick));
        }
    }
    Trace { nodes, pods }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct RunStats {
    /// Packing moves applied.
    moves: u64,
    /// Moves of a Pod packing had already moved earlier in the run.
    pod_reflaps: u64,
    /// Times the scheduler woke a Node packing had emptied.
    node_reopens: u64,
    /// Node-emptying events (a Node becoming empty via a plan; the
    /// same Node can be emptied again after a reopen).
    emptied_events: u64,
    /// Blocked candidates summed over ticks.
    blocked: u64,
    /// Arrivals that fit nowhere, not even an empty Node.
    unbound: u64,
    /// Peak number of simultaneously empty Nodes after a tick.
    peak_empty: u64,
}

impl RunStats {
    fn flaps(&self) -> u64 {
        self.pod_reflaps + self.node_reopens
    }
    fn add(&mut self, other: &RunStats) {
        self.moves += other.moves;
        self.pod_reflaps += other.pod_reflaps;
        self.node_reopens += other.node_reopens;
        self.emptied_events += other.emptied_events;
        self.blocked += other.blocked;
        self.unbound += other.unbound;
        self.peak_empty = self.peak_empty.max(other.peak_empty);
    }
}

/// Current request of a trace Pod at a tick (drift applied).
fn requests(pod: &TracePod, tick: u64) -> (u64, u64) {
    match pod.drift {
        Some((at, cpu, memory)) if tick >= at => (cpu, memory),
        _ => (pod.cpu, pod.memory),
    }
}

/// Run one trace at one headroom.
fn run(trace: &Trace, headroom_percent: u32) -> RunStats {
    let mut stats = RunStats::default();
    // pod name -> node name, for live bound Pods.
    let mut placement: BTreeMap<String, String> = BTreeMap::new();
    // Pods packing has moved at least once.
    let mut moved_once: BTreeSet<String> = BTreeSet::new();
    // Nodes packing emptied that are still empty (sleeping).
    let mut emptied: BTreeSet<String> = BTreeSet::new();
    let by_name: BTreeMap<&str, &TracePod> =
        trace.pods.iter().map(|p| (p.name.as_str(), p)).collect();

    let load = |placement: &BTreeMap<String, String>, tick: u64| -> BTreeMap<&str, (u64, u64)> {
        let mut used: BTreeMap<&str, (u64, u64)> = trace
            .nodes
            .iter()
            .map(|n| (n.name.as_str(), (0, 0)))
            .collect();
        for (pod, node) in placement {
            let (cpu, memory) = requests(by_name[pod.as_str()], tick);
            let entry = used.get_mut(node.as_str()).expect("placed on a known node");
            entry.0 += cpu;
            entry.1 += memory;
        }
        used
    };

    for tick in 0..TICKS {
        // Departures.
        placement.retain(|pod, _| by_name[pod.as_str()].death > tick);
        // Used capacity per Node, maintained incrementally as
        // arrivals bind this tick (recomputed each tick so request
        // drift is picked up).
        let mut used = load(&placement, tick);
        // Arrivals bind through the scheduler stand-in. Tick 0 binds
        // the initial set across all Nodes (none is awake yet, so the
        // empty-Node path spreads them least-loaded-first).
        for pod in trace.pods.iter().filter(|p| p.birth == tick) {
            let (cpu, memory) = requests(pod, tick);
            let occupied: BTreeSet<&str> = placement.values().map(|v| v.as_str()).collect();
            let fits = |node: &PackNode| {
                let (used_cpu, used_memory) = used[node.name.as_str()];
                used_cpu + cpu <= node.cpu_capacity && used_memory + memory <= node.memory_capacity
            };
            // Least dominant-loaded first, name tie-break.
            let mut candidates: Vec<&PackNode> = trace.nodes.iter().filter(|n| fits(n)).collect();
            candidates.sort_by(|a, b| {
                let ratio = |n: &PackNode| {
                    let (used_cpu, used_memory) = used[n.name.as_str()];
                    // Dominant load in permille, integer only.
                    (used_cpu * 1000 / n.cpu_capacity).max(used_memory * 1000 / n.memory_capacity)
                };
                ratio(a).cmp(&ratio(b)).then(a.name.cmp(&b.name))
            });
            let chosen = candidates
                .iter()
                .find(|n| occupied.contains(n.name.as_str()))
                .or_else(|| candidates.first());
            match chosen {
                Some(node) => {
                    if emptied.remove(&node.name) {
                        stats.node_reopens += 1;
                    }
                    let entry = used.get_mut(node.name.as_str()).expect("known node");
                    entry.0 += cpu;
                    entry.1 += memory;
                    placement.insert(pod.name.clone(), node.name.clone());
                }
                None => stats.unbound += 1,
            }
        }

        // One packing tick; apply the plan.
        let input = PackInput {
            nodes: trace.nodes.clone(),
            pods: placement
                .iter()
                .map(|(pod, node)| {
                    let (cpu, memory) = requests(by_name[pod.as_str()], tick);
                    PackPod {
                        name: pod.clone(),
                        node: node.clone(),
                        cpu_request: cpu,
                        memory_request: memory,
                        move_cost: by_name[pod.as_str()].move_cost,
                        anti_affinity_group: None,
                    }
                })
                .collect(),
            config: PackConfig {
                headroom_percent,
                min_awake_nodes: 1,
            },
        };
        let occupied_before: BTreeSet<String> = placement.values().cloned().collect();
        let plan = plan_packing(&input);
        stats.blocked += plan.blocked_nodes.len() as u64;
        for mv in &plan.moves {
            assert_eq!(
                placement.get(&mv.pod),
                Some(&mv.from_node),
                "plan moves {0} from a Node it is not on",
                mv.pod
            );
            if !moved_once.insert(mv.pod.clone()) {
                stats.pod_reflaps += 1;
            }
            placement.insert(mv.pod.clone(), mv.to_node.clone());
            stats.moves += 1;
        }
        let occupied_after: BTreeSet<String> = placement.values().cloned().collect();
        for node in occupied_before.difference(&occupied_after) {
            stats.emptied_events += 1;
            emptied.insert(node.clone());
        }
        // A Node emptied earlier that is occupied again without the
        // scheduler path above cannot happen (packing never targets
        // empty Nodes); keep the set honest regardless.
        emptied.retain(|node| !occupied_after.contains(node));
        let empty_now = trace.nodes.len() as u64 - occupied_after.len() as u64;
        stats.peak_empty = stats.peak_empty.max(empty_now);
    }
    stats
}

fn sweep() -> Vec<(u32, RunStats)> {
    let traces: Vec<Trace> = (0..SEEDS).map(trace).collect();
    HEADROOMS
        .iter()
        .map(|&headroom| {
            let mut total = RunStats::default();
            for trace in &traces {
                total.add(&run(trace, headroom));
            }
            (headroom, total)
        })
        .collect()
}

#[test]
fn packing_headroom_sweep() {
    let table = sweep();
    println!(
        "headroom% | moves/run | flaps/run (pod-reflap + node-reopen) | emptied/run | blocked/tick | unbound/run | peak-empty"
    );
    for (headroom, s) in &table {
        let per = |v: u64| v as f64 / SEEDS as f64;
        println!(
            "{headroom:>9} | {:>9.2} | {:>9.2} ({:.2} + {:.2}) | {:>11.2} | {:>12.2} | {:>11.2} | {}",
            per(s.moves),
            per(s.flaps()),
            per(s.pod_reflaps),
            per(s.node_reopens),
            per(s.emptied_events),
            s.blocked as f64 / (SEEDS * TICKS) as f64,
            per(s.unbound),
            s.peak_empty,
        );
    }

    // Non-vacuous: packing really moves Pods and empties Nodes, and
    // the flap counter really fires somewhere in the grid.
    let at = |headroom: u32| &table.iter().find(|(h, _)| *h == headroom).unwrap().1;
    assert!(at(10).moves > 0, "no packing moves at the default headroom");
    assert!(
        at(10).emptied_events > 0,
        "packing never emptied a Node at the default headroom"
    );
    assert!(
        table.iter().any(|(_, s)| s.flaps() > 0),
        "flap counter never fired at any headroom: sweep is vacuous"
    );
    // Headroom is a real constraint: the loosest setting empties at
    // least as many Nodes as the strictest, and the strictest blocks
    // at least as many candidates as the loosest.
    assert!(
        at(0).emptied_events >= at(30).emptied_events,
        "0% headroom emptied fewer Nodes than 30%: {:?} vs {:?}",
        at(0),
        at(30)
    );
    // The measured tradeoff direction: less headroom empties more
    // Nodes and flaps more. A planner ignoring headroom would
    // produce identical rows and fail here.
    assert!(at(0).emptied_events > at(10).emptied_events);
    assert!(at(10).emptied_events > at(30).emptied_events);
    assert!(at(0).flaps() > at(10).flaps());
    assert!(at(10).flaps() > at(30).flaps());
    assert!(
        at(30).blocked >= at(0).blocked,
        "30% headroom blocked fewer candidates than 0%: {:?} vs {:?}",
        at(30),
        at(0)
    );
}

#[test]
fn packing_sweep_is_deterministic() {
    // Same seed, same trace, same stats: a seed reproduces its run.
    let first = run(&trace(7), 0);
    let second = run(&trace(7), 0);
    assert_eq!(first, second);
    assert!(first.moves > 0, "determinism seed produced no moves");
}
