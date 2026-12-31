//! Reference multi-role scenario: a fake API store, a controller, two
//! schedulers and three agents, driven through `Faults::CHAOS`.
//!
//! These are deliberately small models of the Phase 1 control loop, not copies
//! of fleetr-ctrl / fleetr-sched / fleetr-agent. They show how heterogeneous
//! actors fit the single-message-type `Node` trait (one enum per role, one
//! message enum for the whole cluster) and how invariants are checked after
//! every step.
//!
//! Pod identity is a `uid` that is never reused. Names can be recreated after a
//! scale-down, and an agent holding a stale list may still run the old
//! incarnation for a few ticks; that is not a bug, so safety is stated per uid.

use fleetr_sim::{Faults, Input, Node, NodeId, Sim, Time, Violation};
use std::collections::{BTreeMap, BTreeSet};

const STORE: NodeId = 0;
const CTRL: NodeId = 1;
const SCHED_A: NodeId = 2;
const SCHED_B: NodeId = 3;
const AGENTS: [NodeId; 3] = [4, 5, 6];

#[derive(Clone, Debug, PartialEq, Eq)]
struct Pod {
    uid: u64,
    name: String,
    /// Desired-replica slot (`p0`, `p1`, ...) this Pod fills. A replacement
    /// for an evicted Pod gets a fresh name but the same slot, so two live
    /// Pods sharing a slot is exactly a duplicate creation.
    slot: String,
    node: Option<NodeId>,
    running: bool,
    /// Per-object revision for compare-and-swap.
    rv: u64,
}

#[derive(Clone, Debug)]
enum Msg {
    List,
    Listed {
        pods: Vec<Pod>,
        /// Node lease expiry tick per agent known to the store.
        leases: Vec<(NodeId, Time)>,
        /// Revision of the Pod membership set (creates/deletes only), the
        /// compare-and-swap token for a reconcile write.
        membership_rev: u64,
        /// Store time when the snapshot was taken.
        at: Time,
    },
    /// Agents renew their node lease; the store stamps the expiry tick.
    RenewLease {
        ttl: u64,
    },
    /// One reconcile write, computed from a snapshot `reconcile_ticks`
    /// earlier and applied atomically. With `cas` set the store applies it
    /// only if membership has not changed since the snapshot; a stale
    /// reconcile is dropped and the next one retries from a fresh snapshot.
    /// `cas: false` is the deliberate bug.
    Reconcile {
        snapshot_rev: u64,
        planned_at: Time,
        creates: Vec<(String, String)>, // (slot, name)
        deletes: Vec<String>,           // Pod names
        cas: bool,
    },
    /// `rv: None` is a forced bind that skips compare-and-swap (the bug).
    Bind {
        name: String,
        node: NodeId,
        rv: Option<u64>,
    },
    Status {
        uid: u64,
    },
}

#[derive(Debug)]
enum Cmd {
    SetReplicas(usize),
}

#[derive(Clone, Default)]
struct Store {
    pods: BTreeMap<String, Pod>,
    next_uid: u64,
    next_rv: u64,
    membership_rev: u64,
    leases: BTreeMap<NodeId, Time>,
    /// When each node's lease actually lapsed (cleared on renewal).
    lapsed: BTreeMap<NodeId, Time>,
    /// Reconcile writes that arrived after a lease lapsed while the
    /// reconcile was in flight; proves the scenario exercised that race.
    expiry_during_reconcile: u64,
    stale_reconciles_rejected: u64,
}

#[derive(Clone)]
struct Controller {
    /// Persisted: the desired replica count.
    desired: usize,
    /// Test-only bug: never removes surplus pods.
    never_scales_down: bool,
    /// Ticks between reading a snapshot and writing the reconcile result,
    /// so the snapshot can be stale when the write lands.
    reconcile_ticks: u64,
    /// Test-only bug: reconcile writes skip the membership CAS check.
    without_cas: bool,
    /// Volatile: the in-flight reconcile write and its due tick.
    pending: Option<(Time, Msg)>,
}

#[derive(Clone)]
struct Scheduler {
    /// A broken scheduler binds without compare-and-swap and prefers the last
    /// agent, so two schedulers can disagree and both "win".
    broken: bool,
}

#[derive(Clone, Default)]
struct Agent {
    /// Volatile: uids this agent currently runs. Lost on crash.
    running: BTreeSet<u64>,
}

#[derive(Clone)]
enum Actor {
    Store(Store),
    Controller(Controller),
    Scheduler(Scheduler),
    Agent(Agent),
}

type Out = Vec<(NodeId, Msg)>;

impl Store {
    fn tick(&mut self, now: Time) {
        for (node, expiry) in &self.leases {
            if *expiry <= now {
                self.lapsed.entry(*node).or_insert(*expiry);
            }
        }
    }

    fn handle(&mut self, from: NodeId, msg: Msg, now: Time) -> Out {
        match msg {
            Msg::List => {
                return vec![(
                    from,
                    Msg::Listed {
                        pods: self.pods.values().cloned().collect(),
                        leases: self.leases.iter().map(|(n, e)| (*n, *e)).collect(),
                        membership_rev: self.membership_rev,
                        at: now,
                    },
                )]
            }
            Msg::RenewLease { ttl } => {
                self.leases.insert(from, now + ttl);
                self.lapsed.remove(&from);
            }
            Msg::Reconcile {
                snapshot_rev,
                planned_at,
                creates,
                deletes,
                cas,
            } => {
                if self
                    .lapsed
                    .values()
                    .any(|lapsed_at| planned_at < *lapsed_at && *lapsed_at <= now)
                {
                    self.expiry_during_reconcile += 1;
                }
                if cas && snapshot_rev != self.membership_rev {
                    self.stale_reconciles_rejected += 1;
                    return vec![];
                }
                let mut changed = false;
                for name in &deletes {
                    changed |= self.pods.remove(name).is_some();
                }
                for (slot, name) in creates {
                    if !self.pods.contains_key(&name) {
                        self.next_uid += 1;
                        let (uid, rv) = (self.next_uid, self.bump());
                        self.pods.insert(
                            name.clone(),
                            Pod {
                                uid,
                                name,
                                slot,
                                node: None,
                                running: false,
                                rv,
                            },
                        );
                        changed = true;
                    }
                }
                if changed {
                    self.membership_rev += 1;
                }
            }
            Msg::Bind { name, node, rv } => {
                let next = self.next_rv + 1;
                if let Some(p) = self.pods.get_mut(&name) {
                    let ok = match rv {
                        Some(rv) => rv == p.rv && p.node.is_none(),
                        None => true,
                    };
                    if ok {
                        p.node = Some(node);
                        p.running = false;
                        p.rv = next;
                        self.next_rv = next;
                    }
                }
            }
            Msg::Status { uid } => {
                let next = self.next_rv + 1;
                if let Some(p) = self.pods.values_mut().find(|p| p.uid == uid) {
                    if p.node == Some(from) && !p.running {
                        p.running = true;
                        p.rv = next;
                        self.next_rv = next;
                    }
                }
            }
            Msg::Listed { .. } => {}
        }
        vec![]
    }
    fn bump(&mut self) -> u64 {
        self.next_rv += 1;
        self.next_rv
    }
}

impl Controller {
    fn handle(&mut self, input: Input<Msg, Cmd>, now: Time) -> Out {
        match input {
            Input::Command(Cmd::SetReplicas(n)) => self.desired = n,
            Input::Tick => {
                if let Some((due, _)) = &self.pending {
                    if *due <= now {
                        let (_, write) = self.pending.take().unwrap();
                        return vec![(STORE, write)];
                    }
                } else if now.is_multiple_of(4) {
                    return vec![(STORE, Msg::List)];
                }
            }
            Input::Message {
                msg:
                    Msg::Listed {
                        pods,
                        leases,
                        membership_rev,
                        at,
                    },
                ..
            } => {
                if self.pending.is_some() {
                    return vec![]; // one reconcile in flight at a time
                }
                let leases: BTreeMap<NodeId, Time> = leases.into_iter().collect();
                let wanted: BTreeSet<String> = (0..self.desired).map(|i| format!("p{i}")).collect();
                let mut surviving: BTreeSet<String> = BTreeSet::new();
                let mut deletes = vec![];
                for p in &pods {
                    // A Pod bound to a Node whose lease has expired is lost:
                    // evict it and create a replacement for its slot in the
                    // same write, so the slot never has two live Pods.
                    let lost = p
                        .node
                        .is_some_and(|n| leases.get(&n).is_none_or(|expiry| *expiry <= at));
                    let surplus = !wanted.contains(&p.slot) || surviving.contains(&p.slot);
                    if lost || (surplus && !self.never_scales_down) {
                        deletes.push(p.name.clone());
                    } else {
                        surviving.insert(p.slot.clone());
                    }
                }
                // Generated names are unique per reconcile attempt, so a
                // stale write that slips past the CAS check creates a
                // second Pod for the slot instead of colliding by name.
                let creates: Vec<(String, String)> = wanted
                    .iter()
                    .filter(|slot| !surviving.contains(*slot))
                    .map(|slot| (slot.clone(), format!("{slot}@{membership_rev}-{now}")))
                    .collect();
                if creates.is_empty() && deletes.is_empty() {
                    return vec![];
                }
                self.pending = Some((
                    now + self.reconcile_ticks,
                    Msg::Reconcile {
                        snapshot_rev: membership_rev,
                        planned_at: now,
                        creates,
                        deletes,
                        cas: !self.without_cas,
                    },
                ));
            }
            _ => {}
        }
        vec![]
    }
}

impl Scheduler {
    fn handle(&mut self, input: Input<Msg, Cmd>, now: Time) -> Out {
        match input {
            Input::Tick if now.is_multiple_of(3) => return vec![(STORE, Msg::List)],
            Input::Message {
                msg: Msg::Listed {
                    pods, leases, at, ..
                },
                ..
            } => {
                // Only bind to agents whose lease is still live.
                let live: BTreeSet<NodeId> = leases
                    .iter()
                    .filter(|(_, expiry)| *expiry > at)
                    .map(|(node, _)| *node)
                    .collect();
                let mut load: BTreeMap<NodeId, usize> = AGENTS
                    .iter()
                    .filter(|a| live.contains(a))
                    .map(|&a| (a, 0))
                    .collect();
                if load.is_empty() {
                    return vec![];
                }
                for n in pods.iter().filter_map(|p| p.node) {
                    *load.entry(n).or_default() += 1;
                }
                let mut out = vec![];
                for p in pods.iter().filter(|p| p.node.is_none()) {
                    let node = if self.broken {
                        *AGENTS.last().unwrap()
                    } else {
                        // Least loaded, lowest id on ties.
                        *load.iter().min_by_key(|(id, l)| (**l, **id)).unwrap().0
                    };
                    *load.entry(node).or_default() += 1;
                    out.push((
                        STORE,
                        Msg::Bind {
                            name: p.name.clone(),
                            node,
                            rv: (!self.broken).then_some(p.rv),
                        },
                    ));
                }
                return out;
            }
            _ => {}
        }
        vec![]
    }
}

impl Agent {
    fn handle(&mut self, id: NodeId, input: Input<Msg, Cmd>, now: Time) -> Out {
        match input {
            Input::Tick if now % 3 == 1 => {
                return vec![(STORE, Msg::RenewLease { ttl: 12 }), (STORE, Msg::List)]
            }
            Input::Message {
                msg: Msg::Listed { pods, .. },
                ..
            } => {
                let mine: Vec<&Pod> = pods.iter().filter(|p| p.node == Some(id)).collect();
                // Start what is bound here, stop everything else.
                self.running = mine.iter().map(|p| p.uid).collect();
                return mine
                    .iter()
                    .map(|p| (STORE, Msg::Status { uid: p.uid }))
                    .collect();
            }
            _ => {}
        }
        vec![]
    }
}

/// One agent-side role needs its own id, so the actor carries it.
#[derive(Clone)]
struct Member {
    id: NodeId,
    actor: Actor,
}

impl Node for Member {
    type Msg = Msg;
    type Cmd = Cmd;

    fn handle(&mut self, now: Time, input: Input<Msg, Cmd>) -> Vec<(NodeId, Msg)> {
        match &mut self.actor {
            Actor::Store(s) => match input {
                Input::Message { from, msg } => s.handle(from, msg, now),
                Input::Tick => {
                    s.tick(now);
                    vec![]
                }
                _ => vec![],
            },
            Actor::Controller(c) => c.handle(input, now),
            Actor::Scheduler(s) => s.handle(input, now),
            Actor::Agent(a) => a.handle(self.id, input, now),
        }
    }

    /// The store and the desired replica count are durable; the scheduler is
    /// stateless; an agent forgets what it was running.
    fn recover(&self) -> Self {
        let actor = match &self.actor {
            Actor::Agent(_) => Actor::Agent(Agent::default()),
            Actor::Controller(c) => Actor::Controller(Controller {
                pending: None,
                ..c.clone()
            }),
            other => other.clone(),
        };
        Member { id: self.id, actor }
    }

    fn role(&self) -> &'static str {
        match self.actor {
            Actor::Store(_) => "store",
            Actor::Controller(_) => "controller",
            Actor::Scheduler(_) => "scheduler",
            Actor::Agent(_) => "agent",
        }
    }
}

/// A deliberate bug injected into one reference actor.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    None,
    SchedulerWithoutCas,
    ControllerNeverScalesDown,
    ReconcileWithoutCas,
}

fn cluster(seed: u64, bug: Bug) -> Sim<Member> {
    let m = |id, actor| Member { id, actor };
    let mut nodes = vec![
        m(STORE, Actor::Store(Store::default())),
        m(
            CTRL,
            Actor::Controller(Controller {
                desired: 0,
                never_scales_down: bug == Bug::ControllerNeverScalesDown,
                reconcile_ticks: 6,
                without_cas: bug == Bug::ReconcileWithoutCas,
                pending: None,
            }),
        ),
        m(SCHED_A, Actor::Scheduler(Scheduler { broken: false })),
        m(
            SCHED_B,
            Actor::Scheduler(Scheduler {
                broken: bug == Bug::SchedulerWithoutCas,
            }),
        ),
    ];
    nodes.extend(
        AGENTS
            .iter()
            .map(|&id| m(id, Actor::Agent(Agent::default()))),
    );
    let faults = Faults {
        max_down: 1,
        ..Faults::CHAOS
    };
    Sim::new(nodes, seed, faults)
}

fn store(sim: &Sim<Member>) -> &Store {
    match &sim.node(STORE).actor {
        Actor::Store(s) => s,
        _ => unreachable!(),
    }
}

fn running(sim: &Sim<Member>, id: NodeId) -> &BTreeSet<u64> {
    match &sim.node(id).actor {
        Actor::Agent(a) => &a.running,
        _ => unreachable!(),
    }
}

/// Safety properties that must hold after every step, faults or not.
fn safety(sim: &Sim<Member>) -> Result<(), String> {
    let agents = sim.ids_with_role("agent");
    let mut owner: BTreeMap<u64, NodeId> = BTreeMap::new();
    for &a in &agents {
        for &uid in running(sim, a) {
            if let Some(prev) = owner.insert(uid, a) {
                return Err(format!(
                    "pod uid {uid} runs on agents {prev} and {a} at once"
                ));
            }
        }
    }
    let names: BTreeSet<&String> = store(sim).pods.values().map(|p| &p.name).collect();
    if names.len() != store(sim).pods.len() {
        return Err("two live pods share a name".into());
    }
    let mut slot_owner: BTreeMap<&str, &str> = BTreeMap::new();
    for p in store(sim).pods.values() {
        if let Some(prev) = slot_owner.insert(&p.slot, &p.name) {
            return Err(format!(
                "duplicate pod for replica slot {}: {prev} and {}",
                p.slot, p.name
            ));
        }
    }
    for p in store(sim).pods.values() {
        match p.node {
            Some(n) if !agents.contains(&n) => {
                return Err(format!(
                    "pod {} is bound to {n}, which is not an agent",
                    p.name
                ))
            }
            None if p.running => return Err(format!("pod {} is running but unbound", p.name)),
            _ => {}
        }
    }
    Ok(())
}

/// What must be true once faults stop and the system had time to settle.
fn converged(sim: &Sim<Member>, desired: usize) -> Result<(), String> {
    let pods: Vec<&Pod> = store(sim).pods.values().collect();
    if pods.len() != desired {
        return Err(format!("{} pods, want {desired}", pods.len()));
    }
    for p in &pods {
        let Some(n) = p.node else {
            return Err(format!("pod {} never bound", p.name));
        };
        if !p.running || !running(sim, n).contains(&p.uid) {
            return Err(format!("pod {} bound to {n} is not running there", p.name));
        }
    }
    for &a in &AGENTS {
        let want: BTreeSet<u64> = pods
            .iter()
            .filter(|p| p.node == Some(a))
            .map(|p| p.uid)
            .collect();
        if *running(sim, a) != want {
            return Err(format!(
                "agent {a} runs {:?}, want {want:?}",
                running(sim, a)
            ));
        }
    }
    Ok(())
}

/// Runs the workload under chaos with `safety` checked every step, then heals
/// and checks convergence. Returns the sim plus the final desired count.
fn scenario(seed: u64, bug: Bug) -> Result<Sim<Member>, Violation> {
    let mut sim = cluster(seed, bug);
    let mut desired = 0;
    for _ in 0..8 {
        let n = 1 + sim.rng().below(6) as usize;
        if sim.command(CTRL, Cmd::SetReplicas(n)) {
            desired = n;
        }
        sim.run_checked(50, safety)?;
    }
    // Stop faults, bring everything back, and let the system settle.
    sim.faults = Faults::NONE;
    sim.heal();
    (0..sim.nodes().len()).for_each(|id| sim.restart(id));
    if !sim.command(CTRL, Cmd::SetReplicas(desired)) {
        unreachable!("controller was restarted");
    }
    sim.run_checked(150, safety)?;
    converged(&sim, desired).map_err(|message| Violation {
        seed,
        at: sim.now(),
        message: format!("did not converge: {message}"),
        trace_tail: sim.trace()[sim.trace().len().saturating_sub(Violation::TAIL)..].to_vec(),
    })?;
    Ok(sim)
}

#[test]
fn control_loop_is_safe_and_converges_under_chaos() {
    let mut total = fleetr_sim::Stats::default();
    for seed in 0..150 {
        let sim = scenario(seed, Bug::None).unwrap_or_else(|v| panic!("{v}"));
        let s = sim.stats();
        assert!(s.delivered > 0 && s.dropped > 0, "seed {seed}: {s:?}");
        total.duplicated += s.duplicated;
        total.reordered += s.reordered;
        total.partitions += s.partitions;
        total.crashes += s.crashes;
    }
    assert!(
        total.duplicated > 0 && total.reordered > 0 && total.partitions > 0 && total.crashes > 0,
        "chaos must exercise every fault across the seeds: {total:?}"
    );
}

#[test]
fn a_scheduler_without_compare_and_swap_is_caught_and_replays() {
    let failing: Vec<(u64, Violation)> = (0..100)
        .filter_map(|seed| {
            scenario(seed, Bug::SchedulerWithoutCas)
                .err()
                .map(|v| (seed, v))
        })
        .collect();
    assert!(
        !failing.is_empty(),
        "the invariant checker missed a scheduler that binds without CAS in 100 seeds"
    );
    let (seed, v) = &failing[0];
    assert_eq!(v.seed, *seed);
    assert!(v.message.contains("at once"), "{v}");
    // Replay: the same seed gives the identical violation, trace included.
    assert_eq!(
        scenario(*seed, Bug::SchedulerWithoutCas)
            .err()
            .expect("must fail again"),
        *v
    );
    // And the same seed with a correct scheduler is clean.
    assert!(scenario(*seed, Bug::None).is_ok());
}

#[test]
fn scenario_replays_by_seed() {
    let a = scenario(3, Bug::None).unwrap();
    let b = scenario(3, Bug::None).unwrap();
    assert_eq!(a.trace(), b.trace());
}

/// Without scale-down the safety checks stay quiet: only the convergence check
/// can catch this bug, so this test pins that checker.
#[test]
fn a_controller_that_never_scales_down_fails_convergence_and_replays() {
    let bug = Bug::ControllerNeverScalesDown;
    let failing: Vec<(u64, Violation)> = (0..100)
        .filter_map(|seed| scenario(seed, bug).err().map(|v| (seed, v)))
        .collect();
    assert!(
        !failing.is_empty(),
        "convergence check missed the bug in 100 seeds"
    );
    for (seed, v) in &failing {
        assert_eq!(v.seed, *seed);
        assert!(v.message.starts_with("did not converge"), "{v}");
    }
    let (seed, v) = &failing[0];
    assert_eq!(scenario(*seed, bug).err().as_ref(), Some(v));
    assert!(scenario(*seed, Bug::None).is_ok());
}

/// Lease expiry during a slow reconcile: the write computed from the stale
/// snapshot must not create a duplicate Pod for a replica slot (the slot
/// invariant in `safety`, checked every step), and the counters prove the
/// race and the CAS rejection actually happened across the seeds.
#[test]
fn lease_expiry_during_slow_reconcile_creates_no_duplicate() {
    let (mut expiry, mut stale) = (0, 0);
    for seed in 0..60 {
        let sim = scenario(seed, Bug::None).unwrap_or_else(|v| panic!("{v}"));
        expiry += store(&sim).expiry_during_reconcile;
        stale += store(&sim).stale_reconciles_rejected;
    }
    assert!(
        expiry > 0,
        "no lease expired during an in-flight reconcile in 60 seeds"
    );
    assert!(
        stale > 0,
        "no stale reconcile write was rejected by the CAS check in 60 seeds"
    );
}

/// The same scenario with the reconcile CAS check removed: a stale write
/// landing after a newer reconcile (or after a lease healed and the slot was
/// refilled) creates a second Pod for the slot, and the invariant catches it.
#[test]
fn a_reconcile_without_cas_is_caught_and_replays() {
    let bug = Bug::ReconcileWithoutCas;
    let failing: Vec<(u64, Violation)> = (0..100)
        .filter_map(|seed| scenario(seed, bug).err().map(|v| (seed, v)))
        .collect();
    eprintln!(
        "reconcile-without-cas caught on {}/100 seeds",
        failing.len()
    );
    assert!(
        !failing.is_empty(),
        "the invariant checker missed a reconcile without CAS in 100 seeds"
    );
    let (seed, v) = &failing[0];
    assert_eq!(v.seed, *seed);
    assert!(v.message.contains("duplicate pod for replica slot"), "{v}");
    assert_eq!(scenario(*seed, bug).err().as_ref(), Some(v));
    assert!(scenario(*seed, Bug::None).is_ok());
}
