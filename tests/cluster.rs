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
    node: Option<NodeId>,
    running: bool,
    /// Per-object revision for compare-and-swap.
    rv: u64,
}

#[derive(Clone, Debug)]
enum Msg {
    List,
    Listed(Vec<Pod>),
    Create(String),
    Delete(String),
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
}

#[derive(Clone)]
struct Controller {
    /// Persisted: the desired replica count.
    desired: usize,
    /// Test-only bug: never removes surplus pods.
    never_scales_down: bool,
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
    fn handle(&mut self, from: NodeId, msg: Msg) -> Out {
        match msg {
            Msg::List => return vec![(from, Msg::Listed(self.pods.values().cloned().collect()))],
            Msg::Create(name) => {
                if !self.pods.contains_key(&name) {
                    self.next_uid += 1;
                    let (uid, rv) = (self.next_uid, self.bump());
                    let pod = Pod {
                        uid,
                        name: name.clone(),
                        node: None,
                        running: false,
                        rv,
                    };
                    self.pods.insert(name, pod);
                }
            }
            Msg::Delete(name) => {
                self.pods.remove(&name);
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
            Msg::Listed(_) => {}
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
            Input::Tick if now.is_multiple_of(4) => return vec![(STORE, Msg::List)],
            Input::Message {
                msg: Msg::Listed(pods),
                ..
            } => {
                let have: BTreeSet<&str> = pods.iter().map(|p| p.name.as_str()).collect();
                if pods.len() < self.desired {
                    return (0..)
                        .map(|i| format!("p{i}"))
                        .filter(|n| !have.contains(n.as_str()))
                        .take(self.desired - pods.len())
                        .map(|n| (STORE, Msg::Create(n)))
                        .collect();
                }
                // Scale down: remove the highest names first.
                let extra = if self.never_scales_down {
                    0
                } else {
                    pods.len() - self.desired
                };
                let mut names: Vec<&String> = pods.iter().map(|p| &p.name).collect();
                names.sort();
                return names
                    .into_iter()
                    .rev()
                    .take(extra)
                    .map(|n| (STORE, Msg::Delete(n.clone())))
                    .collect();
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
                msg: Msg::Listed(pods),
                ..
            } => {
                let mut load: BTreeMap<NodeId, usize> = AGENTS.iter().map(|&a| (a, 0)).collect();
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
                    *load.get_mut(&node).unwrap() += 1;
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
            Input::Tick if now % 3 == 1 => return vec![(STORE, Msg::List)],
            Input::Message {
                msg: Msg::Listed(pods),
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
                Input::Message { from, msg } => s.handle(from, msg),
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
