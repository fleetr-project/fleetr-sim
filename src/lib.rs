//! Deterministic simulator and fault-injection harness.
//!
//! Any sans-IO state machine that implements [`Node`] can be run as an
//! N-node cluster on a virtual clock. Every random choice (message delay,
//! drop, duplicate, partition, crash, restart, torn write) comes from one
//! seeded [`Rng`], so a seed reproduces a run exactly, and the recorded
//! [`trace`] of one run equals the trace of any rerun with the same seed
//! and inputs.
//!
//! [`trace`]: Sim::trace

use std::collections::BTreeSet;
use std::fmt::Debug;

/// Index of a node in the cluster, `0..n`.
pub type NodeId = usize;
/// Virtual time in ticks.
pub type Time = u64;

/// SplitMix64: tiny, seedable and good enough for fault injection.
#[derive(Clone, Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// Uniform in `0..n`; `n` must be non-zero.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
    /// True with probability `permille / 1000`.
    pub fn chance(&mut self, permille: u32) -> bool {
        self.below(1000) < permille as u64
    }
}

/// One input to a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input<M, C> {
    /// A message from another node.
    Message { from: NodeId, msg: M },
    /// One tick of the virtual clock passed.
    Tick,
    /// An external command (a client request, an admin action).
    Command(C),
}

/// A sans-IO state machine the simulator can drive.
pub trait Node {
    type Msg: Clone + Debug;
    type Cmd: Debug;

    /// Handles one input at virtual time `now` and returns messages to send
    /// as `(destination, message)` pairs.
    fn handle(&mut self, now: Time, input: Input<Self::Msg, Self::Cmd>)
        -> Vec<(NodeId, Self::Msg)>;

    /// Builds a fresh node from only what this one persisted. Called when the
    /// node crashes; the returned node takes over at restart, so volatile
    /// state is lost.
    fn recover(&self) -> Self;

    /// Byte lengths of the records in the most recent persist batch: the
    /// writes from the last handled input that a crash could still tear.
    /// Records persisted by earlier inputs are durable and must not be
    /// listed, so a torn write can only shorten this batch, never lose an
    /// earlier fsync. Empty (the default) means the node models no
    /// in-flight persist, and a torn crash then behaves like a clean one.
    fn last_persist_record_lens(&self) -> Vec<usize> {
        Vec::new()
    }

    /// Builds a fresh node after a crash that landed mid-persist: only a
    /// prefix of the batch named by [`Node::last_persist_record_lens`]
    /// reached disk, as described by `tear` (see [`TornWrite`]). The
    /// partial tail record, if any, is on disk truncated; whether recovery
    /// discards it (the usual checksum/length framing) is the node's own
    /// contract, exactly as on a real disk. The default ignores the tear
    /// and recovers cleanly, so existing nodes keep their behavior until
    /// they opt in.
    fn recover_torn(&self, _tear: TornWrite) -> Self
    where
        Self: Sized,
    {
        self.recover()
    }

    /// A label for the role this node plays, for multi-role clusters (for
    /// example `"store"`, `"controller"`, `"scheduler"`, `"agent"`). It is
    /// only used to look nodes up with [`Sim::ids_with_role`]; the simulator
    /// never behaves differently per role.
    fn role(&self) -> &'static str {
        "node"
    }
}

/// How much of a persist batch survived a torn write: the first
/// `keep_records` records of the batch are whole on disk, followed by
/// `partial_bytes` bytes of the next record (zero when the tear landed
/// exactly on a record boundary or the whole batch survived). Everything
/// after that never reached disk. The surviving bytes are therefore always
/// a prefix of the attempted batch, possibly empty, possibly with its last
/// record truncated; earlier, already-durable records are untouched.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TornWrite {
    /// Whole records of the batch that reached disk.
    pub keep_records: usize,
    /// Bytes of the next record that reached disk, truncated mid-record.
    pub partial_bytes: usize,
}

impl TornWrite {
    /// The tear that keeps a `bytes`-long prefix of a batch whose records
    /// have lengths `record_lens`. `bytes` past the end of the batch clamps
    /// to the whole batch surviving.
    pub fn from_byte_prefix(record_lens: &[usize], bytes: usize) -> Self {
        let mut rest = bytes;
        for (i, &len) in record_lens.iter().enumerate() {
            if rest < len {
                return TornWrite {
                    keep_records: i,
                    partial_bytes: rest,
                };
            }
            rest -= len;
        }
        TornWrite {
            keep_records: record_lens.len(),
            partial_bytes: 0,
        }
    }

    /// Bytes of the batch that reached disk, given its record lengths.
    pub fn surviving_bytes(&self, record_lens: &[usize]) -> usize {
        record_lens[..self.keep_records.min(record_lens.len())]
            .iter()
            .sum::<usize>()
            + self.partial_bytes
    }
}

/// Per-step fault probabilities in permille, plus the delay bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Faults {
    /// A sent message is lost.
    pub drop: u32,
    /// A sent message is delivered twice (with independent delays).
    pub duplicate: u32,
    /// Messages arrive `1..=1 + max_delay` ticks after sending; different
    /// delays reorder them.
    pub max_delay: u64,
    /// A random two-way partition starts (if none is active).
    pub partition: u32,
    /// The active partition heals.
    pub heal: u32,
    /// A random live node crashes (only while fewer than `max_down` are down).
    pub crash: u32,
    /// A crash is a torn write: it lands mid-persist, so only a prefix of
    /// the node's last persist batch survives (see [`TornWrite`] and
    /// [`Node::recover_torn`]). Zero (both presets) disables torn writes
    /// entirely and consumes no randomness, so a run with `torn: 0` is
    /// byte-identical to one from before torn writes existed; a workload
    /// enables them explicitly, e.g. `Faults { torn: 500, ..Faults::CHAOS }`,
    /// once its nodes implement `recover_torn`.
    pub torn: u32,
    /// A random crashed node restarts.
    pub restart: u32,
    /// Cap on simultaneously crashed nodes, e.g. a minority.
    pub max_down: usize,
}

impl Faults {
    pub const NONE: Faults = Faults {
        drop: 0,
        duplicate: 0,
        max_delay: 0,
        partition: 0,
        heal: 0,
        crash: 0,
        torn: 0,
        restart: 0,
        max_down: 0,
    };
    pub const CHAOS: Faults = Faults {
        drop: 100,
        duplicate: 50,
        max_delay: 4,
        partition: 20,
        heal: 100,
        crash: 10,
        torn: 0,
        restart: 100,
        max_down: 1,
    };
}

/// One recorded event. Messages are recorded by their `Debug` form so traces
/// of any node type compare with `==`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Send {
        from: NodeId,
        to: NodeId,
        msg: String,
        at: Time,
    },
    Deliver {
        from: NodeId,
        to: NodeId,
        msg: String,
    },
    Drop {
        from: NodeId,
        to: NodeId,
        msg: String,
    },
    Duplicate {
        from: NodeId,
        to: NodeId,
        msg: String,
    },
    Command {
        node: NodeId,
        cmd: String,
    },
    Crash(NodeId),
    /// A crash that landed mid-persist; `tear` is the surviving prefix of
    /// the node's last persist batch.
    TornCrash {
        node: NodeId,
        tear: TornWrite,
    },
    Restart(NodeId),
    Partition(Vec<NodeId>),
    Heal,
}

/// Counts of what a run exercised, to guard against vacuous passes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub delivered: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub reordered: u64,
    pub partitions: u64,
    pub crashes: u64,
    /// Crashes that were torn writes (a subset of `crashes`).
    pub torn_crashes: u64,
    pub restarts: u64,
}

/// An invariant failure found by [`Sim::run_checked`]. Its `Display` form has
/// everything needed to replay the run: the seed, the virtual time and the
/// last events before the failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub seed: u64,
    pub at: Time,
    pub message: String,
    /// The last [`Violation::TAIL`] trace events up to the failure.
    pub trace_tail: Vec<(Time, Event)>,
}

impl Violation {
    /// How many trailing trace events a violation carries.
    pub const TAIL: usize = 30;
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "invariant violated at t={} (replay with seed {}): {}",
            self.at, self.seed, self.message
        )?;
        writeln!(f, "last {} events:", self.trace_tail.len())?;
        for (t, e) in &self.trace_tail {
            writeln!(f, "  t={t} {e:?}")?;
        }
        Ok(())
    }
}

struct InFlight<M> {
    at: Time,
    seq: u64,
    from: NodeId,
    to: NodeId,
    msg: M,
}

/// An N-node cluster on a virtual clock behind a faulty network.
pub struct Sim<N: Node> {
    nodes: Vec<N>,
    up: Vec<bool>,
    /// Partition side per node; messages cross only between equal sides.
    side: Vec<bool>,
    now: Time,
    seed: u64,
    seq: u64,
    /// Highest seq delivered so far, to count reorderings.
    last_seq: u64,
    net: Vec<InFlight<N::Msg>>,
    rng: Rng,
    /// Fault probabilities used by [`Sim::step`]; change them between steps.
    pub faults: Faults,
    trace: Vec<(Time, Event)>,
    stats: Stats,
}

impl<N: Node> Sim<N> {
    pub fn new(nodes: Vec<N>, seed: u64, faults: Faults) -> Self {
        let n = nodes.len();
        Sim {
            nodes,
            up: vec![true; n],
            side: vec![false; n],
            now: 0,
            seed,
            seq: 0,
            last_seq: 0,
            net: Vec::new(),
            rng: Rng::new(seed),
            faults,
            trace: Vec::new(),
            stats: Stats::default(),
        }
    }

    /// The seed this run was created with.
    pub fn seed(&self) -> u64 {
        self.seed
    }
    /// Ids of the nodes whose [`Node::role`] equals `role`, in id order.
    pub fn ids_with_role(&self, role: &str) -> Vec<NodeId> {
        (0..self.nodes.len())
            .filter(|&i| self.nodes[i].role() == role)
            .collect()
    }
    pub fn now(&self) -> Time {
        self.now
    }
    pub fn node(&self, id: NodeId) -> &N {
        &self.nodes[id]
    }
    pub fn nodes(&self) -> &[N] {
        &self.nodes
    }
    pub fn is_up(&self, id: NodeId) -> bool {
        self.up[id]
    }
    pub fn trace(&self) -> &[(Time, Event)] {
        &self.trace
    }
    pub fn stats(&self) -> Stats {
        self.stats
    }
    /// The run's random source, for workload choices that must replay too.
    pub fn rng(&mut self) -> &mut Rng {
        &mut self.rng
    }
    /// Messages sent but not yet delivered or dropped.
    pub fn in_flight(&self) -> usize {
        self.net.len()
    }

    /// Delivers an external command to a live node now. Returns false (and
    /// does nothing) if the node is down.
    pub fn command(&mut self, id: NodeId, cmd: N::Cmd) -> bool {
        if !self.up[id] {
            return false;
        }
        self.record(Event::Command {
            node: id,
            cmd: format!("{cmd:?}"),
        });
        let out = self.nodes[id].handle(self.now, Input::Command(cmd));
        self.send(id, out);
        true
    }

    /// Clean crash: the node is replaced by [`Node::recover`], as if it
    /// stopped between handled inputs with every persist durable.
    pub fn crash(&mut self, id: NodeId) {
        if self.up[id] {
            self.up[id] = false;
            self.nodes[id] = self.nodes[id].recover();
            self.stats.crashes += 1;
            self.record(Event::Crash(id));
        }
    }
    /// Torn-write crash: the crash lands mid-persist, so the node is
    /// replaced by [`Node::recover_torn`] with a tear drawn from the seeded
    /// [`Rng`] — a byte prefix of its last persist batch, uniform over
    /// `0..=batch_bytes`, so the same seed tears at the same point. The
    /// tear is recorded as [`Event::TornCrash`] and counted in
    /// [`Stats::torn_crashes`] (and in `crashes`).
    pub fn crash_torn(&mut self, id: NodeId) {
        if !self.up[id] {
            return;
        }
        let lens = self.nodes[id].last_persist_record_lens();
        let total: usize = lens.iter().sum();
        let bytes = self.rng.below(total as u64 + 1) as usize;
        let tear = TornWrite::from_byte_prefix(&lens, bytes);
        self.up[id] = false;
        self.nodes[id] = self.nodes[id].recover_torn(tear);
        self.stats.crashes += 1;
        self.stats.torn_crashes += 1;
        self.record(Event::TornCrash { node: id, tear });
    }
    pub fn restart(&mut self, id: NodeId) {
        if !self.up[id] {
            self.up[id] = true;
            self.stats.restarts += 1;
            self.record(Event::Restart(id));
        }
    }
    /// Splits the cluster: `group` on one side, everyone else on the other.
    pub fn partition(&mut self, group: &[NodeId]) {
        let group: BTreeSet<NodeId> = group.iter().copied().collect();
        for (i, s) in self.side.iter_mut().enumerate() {
            *s = group.contains(&i);
        }
        self.stats.partitions += 1;
        self.record(Event::Partition(group.into_iter().collect()));
    }
    pub fn heal(&mut self) {
        self.side.iter_mut().for_each(|s| *s = false);
        self.record(Event::Heal);
    }
    fn partitioned(&self) -> bool {
        self.side.iter().any(|&s| s)
    }

    /// Advances the clock by one tick: random faults, then delivery of every
    /// message due by now (in send order among equal due times), then a
    /// [`Input::Tick`] to every live node.
    pub fn step(&mut self) {
        self.now += 1;
        let f = self.faults;
        let n = self.nodes.len() as u64;
        if self.partitioned() {
            if self.rng.chance(f.heal) {
                self.heal();
            }
        } else if self.rng.chance(f.partition) {
            let group: Vec<NodeId> = (0..self.nodes.len())
                .filter(|_| self.rng.chance(500))
                .collect();
            if !group.is_empty() && group.len() < self.nodes.len() {
                self.partition(&group);
            }
        }
        let down = self.up.iter().filter(|u| !**u).count();
        if down < f.max_down && self.rng.chance(f.crash) {
            let id = self.rng.below(n) as NodeId;
            // With torn writes disabled this draws nothing, keeping the
            // run byte-identical to a clean-crash-only harness.
            if f.torn > 0 && self.rng.chance(f.torn) {
                self.crash_torn(id);
            } else {
                self.crash(id);
            }
        }
        if down > 0 && self.rng.chance(f.restart) {
            let id = self.rng.below(n) as NodeId;
            self.restart(id);
        }

        let mut due: Vec<InFlight<N::Msg>> = Vec::new();
        let mut i = 0;
        while i < self.net.len() {
            if self.net[i].at <= self.now {
                due.push(self.net.swap_remove(i));
            } else {
                i += 1;
            }
        }
        due.sort_by_key(|m| (m.at, m.seq));
        for m in due {
            let msg = format!("{:?}", m.msg);
            if !self.up[m.to] || self.side[m.from] != self.side[m.to] {
                self.stats.dropped += 1;
                self.record(Event::Drop {
                    from: m.from,
                    to: m.to,
                    msg,
                });
                continue;
            }
            if m.seq < self.last_seq {
                self.stats.reordered += 1;
            }
            self.last_seq = self.last_seq.max(m.seq);
            self.stats.delivered += 1;
            self.record(Event::Deliver {
                from: m.from,
                to: m.to,
                msg,
            });
            let out = self.nodes[m.to].handle(
                self.now,
                Input::Message {
                    from: m.from,
                    msg: m.msg,
                },
            );
            self.send(m.to, out);
        }

        for id in 0..self.nodes.len() {
            if self.up[id] {
                let out = self.nodes[id].handle(self.now, Input::Tick);
                self.send(id, out);
            }
        }
    }

    /// Runs `ticks` steps.
    pub fn run(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.step();
        }
    }

    /// Runs up to `ticks` steps and calls `check` after every step. The first
    /// `Err` stops the run and becomes a [`Violation`] carrying the seed, the
    /// time and the trace tail, so the failure replays from the seed alone.
    pub fn run_checked<F>(&mut self, ticks: u64, mut check: F) -> Result<(), Violation>
    where
        F: FnMut(&Sim<N>) -> Result<(), String>,
    {
        for _ in 0..ticks {
            self.step();
            if let Err(message) = check(self) {
                let from = self.trace.len().saturating_sub(Violation::TAIL);
                return Err(Violation {
                    seed: self.seed,
                    at: self.now,
                    message,
                    trace_tail: self.trace[from..].to_vec(),
                });
            }
        }
        Ok(())
    }

    fn send(&mut self, from: NodeId, out: Vec<(NodeId, N::Msg)>) {
        for (to, msg) in out {
            assert!(
                to < self.nodes.len(),
                "node {from} sent to unknown node {to}"
            );
            let copies = if self.rng.chance(self.faults.drop) {
                self.stats.dropped += 1;
                self.record(Event::Drop {
                    from,
                    to,
                    msg: format!("{msg:?}"),
                });
                0
            } else if self.rng.chance(self.faults.duplicate) {
                self.stats.duplicated += 1;
                self.record(Event::Duplicate {
                    from,
                    to,
                    msg: format!("{msg:?}"),
                });
                2
            } else {
                1
            };
            for _ in 0..copies {
                let at = self.now + 1 + self.rng.below(self.faults.max_delay + 1);
                self.seq += 1;
                self.record(Event::Send {
                    from,
                    to,
                    msg: format!("{msg:?}"),
                    at,
                });
                self.net.push(InFlight {
                    at,
                    seq: self.seq,
                    from,
                    to,
                    msg: msg.clone(),
                });
            }
        }
    }

    fn record(&mut self, e: Event) {
        self.trace.push((self.now, e));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Echoes every message back once; counts what it saw.
    #[derive(Clone, Default)]
    struct Echo {
        got: u32,
        ticks: u32,
    }

    impl Node for Echo {
        type Msg = u32;
        type Cmd = (NodeId, u32);
        fn handle(&mut self, _now: Time, input: Input<u32, (NodeId, u32)>) -> Vec<(NodeId, u32)> {
            match input {
                Input::Command((to, v)) => vec![(to, v)],
                Input::Message { .. } => {
                    self.got += 1;
                    vec![]
                }
                Input::Tick => {
                    self.ticks += 1;
                    vec![]
                }
            }
        }
        fn recover(&self) -> Self {
            Echo::default()
        }
    }

    fn sim(faults: Faults, seed: u64) -> Sim<Echo> {
        Sim::new(vec![Echo::default(); 3], seed, faults)
    }

    #[test]
    fn delivers_after_one_tick_without_faults() {
        let mut s = sim(Faults::NONE, 1);
        s.command(0, (1, 7));
        assert_eq!(s.node(1).got, 0);
        s.step();
        assert_eq!(s.node(1).got, 1);
        assert_eq!(s.in_flight(), 0);
    }

    #[test]
    fn drop_all_delivers_nothing() {
        let mut s = sim(
            Faults {
                drop: 1000,
                ..Faults::NONE
            },
            1,
        );
        for v in 0..10 {
            s.command(0, (1, v));
        }
        s.run(5);
        assert_eq!(s.node(1).got, 0);
        assert_eq!(s.stats().dropped, 10);
    }

    #[test]
    fn duplicate_all_delivers_twice() {
        let mut s = sim(
            Faults {
                duplicate: 1000,
                ..Faults::NONE
            },
            1,
        );
        s.command(0, (1, 1));
        s.step();
        assert_eq!(s.node(1).got, 2);
    }

    #[test]
    fn delay_reorders_and_respects_bound() {
        let mut s = sim(
            Faults {
                max_delay: 5,
                ..Faults::NONE
            },
            3,
        );
        for v in 0..50 {
            s.command(0, (1, v));
        }
        s.run(5);
        assert!(s.in_flight() > 0, "some message must still be delayed");
        s.step();
        assert_eq!(
            s.node(1).got,
            50,
            "all delivered within 1 + max_delay ticks"
        );
        assert!(s.stats().reordered > 0);
    }

    #[test]
    fn partition_blocks_and_heal_restores() {
        let mut s = sim(Faults::NONE, 1);
        s.partition(&[0]);
        s.command(0, (1, 1));
        s.command(1, (2, 1));
        s.step();
        assert_eq!((s.node(1).got, s.node(2).got), (0, 1));
        s.heal();
        s.command(0, (1, 1));
        s.step();
        assert_eq!(s.node(1).got, 1);
    }

    #[test]
    fn crash_loses_volatile_state_and_stops_ticks() {
        let mut s = sim(Faults::NONE, 1);
        s.run(3);
        s.crash(2);
        assert_eq!(s.node(2).ticks, 0, "recover() replaced the node");
        assert!(!s.command(2, (0, 1)));
        s.command(0, (2, 1));
        s.run(3);
        assert_eq!((s.node(2).got, s.node(2).ticks), (0, 0));
        s.restart(2);
        s.step();
        assert_eq!(s.node(2).ticks, 1);
    }

    #[test]
    fn run_checked_reports_first_failure_with_seed_and_tail() {
        let mut s = sim(Faults::CHAOS, 11);
        let r = s.run_checked(100, |s| {
            if s.now() == 7 {
                Err("boom".to_string())
            } else {
                Ok(())
            }
        });
        let v = r.unwrap_err();
        assert_eq!((v.seed, v.at, v.message.as_str()), (11, 7, "boom"));
        assert_eq!(s.now(), 7, "the run stops at the failing step");
        assert!(v.trace_tail.len() <= Violation::TAIL);
        let text = v.to_string();
        assert!(text.contains("seed 11") && text.contains("boom"), "{text}");
        assert!(sim(Faults::NONE, 1).run_checked(5, |_| Ok(())).is_ok());
    }

    #[test]
    fn violation_replays_from_the_seed() {
        let go = |seed| {
            let mut s = sim(Faults::CHAOS, seed);
            s.run_checked(300, |s| {
                if s.stats().crashes >= 1 {
                    Err("a crash".to_string())
                } else {
                    Ok(())
                }
            })
        };
        let (seed, a) = (0..50)
            .find_map(|seed| go(seed).err().map(|v| (seed, v)))
            .expect("some seed crashes a node within 300 ticks");
        assert_eq!(a.seed, seed);
        assert_eq!(Some(a), go(seed).err());
    }

    #[test]
    fn roles_are_looked_up_by_label() {
        struct Tagged(&'static str);
        impl Node for Tagged {
            type Msg = ();
            type Cmd = ();
            fn handle(&mut self, _: Time, _: Input<(), ()>) -> Vec<(NodeId, ())> {
                vec![]
            }
            fn recover(&self) -> Self {
                Tagged(self.0)
            }
            fn role(&self) -> &'static str {
                self.0
            }
        }
        let s = Sim::new(vec![Tagged("a"), Tagged("b"), Tagged("a")], 1, Faults::NONE);
        assert_eq!(s.ids_with_role("a"), vec![0, 2]);
        assert_eq!(s.ids_with_role("b"), vec![1]);
        assert!(s.ids_with_role("c").is_empty());
        assert_eq!(sim(Faults::NONE, 1).ids_with_role("node"), vec![0, 1, 2]);
    }

    #[test]
    fn same_seed_same_trace_other_seed_differs() {
        let run = |seed| {
            let mut s = sim(
                Faults {
                    max_down: 2,
                    ..Faults::CHAOS
                },
                seed,
            );
            for t in 0..200u32 {
                let from = s.rng().below(3) as NodeId;
                s.command(from, ((from + 1) % 3, t));
                s.step();
            }
            s.trace().to_vec()
        };
        assert_eq!(run(42), run(42));
        assert_ne!(run(42), run(43));
    }

    #[test]
    fn chaos_exercises_every_fault() {
        let mut s = sim(Faults::CHAOS, 7);
        for t in 0..2000u32 {
            s.command((t % 3) as NodeId, (((t + 1) % 3) as NodeId, t));
            s.step();
        }
        let st = s.stats();
        assert!(
            st.delivered > 0
                && st.dropped > 0
                && st.duplicated > 0
                && st.reordered > 0
                && st.partitions > 0
                && st.crashes > 0
                && st.restarts > 0,
            "{st:?}"
        );
        assert!(
            s.up.iter().filter(|u| !**u).count() <= 1,
            "max_down respected"
        );
    }

    /// The crash cap must hold after every step, and the test must actually
    /// reach it so that it cannot pass vacuously.
    #[test]
    fn max_down_holds_every_step() {
        let max_down = 2;
        let mut reached = false;
        for seed in 0..8u64 {
            let mut s = Sim::new(
                vec![Echo::default(); 5],
                seed,
                Faults {
                    crash: 500,
                    restart: 50,
                    max_down,
                    ..Faults::NONE
                },
            );
            for _ in 0..300 {
                s.step();
                let down = (0..5).filter(|&i| !s.is_up(i)).count();
                assert!(down <= max_down, "seed {seed}: {down} nodes down");
                reached |= down == max_down;
            }
        }
        assert!(reached, "the cap was never reached");
    }

    /// Persists each command as a batch of three 4-byte records
    /// `[v, v + 1000, v + 2000]`. The previous batch becomes durable when
    /// the next command arrives; only the latest batch can tear. Recovery
    /// discards a truncated tail record, as length/checksum framing would.
    #[derive(Clone, Default)]
    struct Ledger {
        durable: Vec<u32>,
        batch: Vec<u32>,
    }

    impl Ledger {
        fn log(&self) -> Vec<u32> {
            self.durable.iter().chain(&self.batch).copied().collect()
        }
    }

    impl Node for Ledger {
        type Msg = ();
        type Cmd = u32;
        fn handle(&mut self, _now: Time, input: Input<(), u32>) -> Vec<(NodeId, ())> {
            if let Input::Command(v) = input {
                self.durable.append(&mut self.batch);
                self.batch = vec![v, v + 1000, v + 2000];
            }
            vec![]
        }
        fn recover(&self) -> Self {
            Ledger {
                durable: self.log(),
                batch: Vec::new(),
            }
        }
        fn last_persist_record_lens(&self) -> Vec<usize> {
            vec![4; self.batch.len()]
        }
        fn recover_torn(&self, tear: TornWrite) -> Self {
            assert!(tear.keep_records <= self.batch.len(), "tear past batch");
            assert!(
                tear.partial_bytes < 4
                    || (tear.keep_records == self.batch.len() && tear.partial_bytes == 0),
                "partial record must be truncated, got {tear:?}"
            );
            let mut durable = self.durable.clone();
            durable.extend_from_slice(&self.batch[..tear.keep_records]);
            Ledger {
                durable,
                batch: Vec::new(),
            }
        }
    }

    #[test]
    fn torn_write_from_byte_prefix_boundaries() {
        let lens = [4, 4, 4];
        let cases = [
            (
                0,
                TornWrite {
                    keep_records: 0,
                    partial_bytes: 0,
                },
            ),
            (
                3,
                TornWrite {
                    keep_records: 0,
                    partial_bytes: 3,
                },
            ),
            (
                4,
                TornWrite {
                    keep_records: 1,
                    partial_bytes: 0,
                },
            ),
            (
                5,
                TornWrite {
                    keep_records: 1,
                    partial_bytes: 1,
                },
            ),
            (
                11,
                TornWrite {
                    keep_records: 2,
                    partial_bytes: 3,
                },
            ),
            (
                12,
                TornWrite {
                    keep_records: 3,
                    partial_bytes: 0,
                },
            ),
            (
                99,
                TornWrite {
                    keep_records: 3,
                    partial_bytes: 0,
                },
            ),
        ];
        for (bytes, want) in cases {
            let tear = TornWrite::from_byte_prefix(&lens, bytes);
            assert_eq!(tear, want, "bytes={bytes}");
            assert_eq!(tear.surviving_bytes(&lens), bytes.min(12));
        }
        assert_eq!(TornWrite::from_byte_prefix(&[], 7), TornWrite::default());
    }

    /// Over many seeds a torn crash keeps a prefix of the last batch
    /// (empty and whole included, tail record sometimes truncated) and
    /// never touches the durable batch before it.
    #[test]
    fn torn_crash_keeps_only_a_prefix_of_the_last_batch() {
        let mut keeps = BTreeSet::new();
        let mut saw_partial = false;
        for seed in 0..200u64 {
            let mut s = Sim::new(vec![Ledger::default()], seed, Faults::NONE);
            s.command(0, 1);
            s.command(0, 7);
            s.crash_torn(0);
            let log = s.node(0).log();
            assert_eq!(
                &log[..3],
                [1, 1001, 2001],
                "seed {seed}: durable prefix lost"
            );
            let tail = &log[3..];
            assert_eq!(
                tail,
                &[7, 1007, 2007][..tail.len()],
                "seed {seed}: not a prefix"
            );
            assert_eq!((s.stats().crashes, s.stats().torn_crashes), (1, 1));
            match s.trace().last() {
                Some((_, Event::TornCrash { node: 0, tear })) => {
                    assert_eq!(tear.keep_records, tail.len(), "seed {seed}");
                    keeps.insert(tear.keep_records);
                    saw_partial |= tear.partial_bytes > 0;
                }
                other => panic!("seed {seed}: last event {other:?}"),
            }
        }
        assert_eq!(
            keeps,
            BTreeSet::from([0, 1, 2, 3]),
            "every prefix length occurs"
        );
        assert!(saw_partial, "some tear truncates the tail record");
    }

    /// At a 100% torn rate under chaos, every node's log stays a sequence
    /// of per-batch prefixes, all crashes are torn, and the same seed
    /// reproduces the same tear points (equal traces).
    #[test]
    fn torn_chaos_is_prefix_only_and_replays_by_seed() {
        let run = |seed| {
            let mut s = Sim::new(
                vec![Ledger::default(); 3],
                seed,
                Faults {
                    crash: 300,
                    torn: 1000,
                    restart: 300,
                    max_down: 2,
                    ..Faults::CHAOS
                },
            );
            for t in 0..300u32 {
                s.command((t % 3) as NodeId, t);
                s.step();
                for node in s.nodes() {
                    // Group by batch base: offsets must be 0,1,.. in order
                    // (a prefix) and bases strictly increase.
                    let mut prev: Option<(u32, u32)> = None;
                    for x in node.log() {
                        let (base, off) = (x % 1000, x / 1000);
                        match prev {
                            Some((b, o)) if b == base => {
                                assert_eq!(off, o + 1, "seed {seed}: gap inside a batch")
                            }
                            Some((b, _)) => {
                                assert!(base > b && off == 0, "seed {seed}: batch out of order")
                            }
                            None => assert_eq!(off, 0, "seed {seed}: first record not a head"),
                        }
                        prev = Some((base, off));
                    }
                }
            }
            s
        };
        let a = run(9);
        assert!(a.stats().crashes > 0, "crashes happened: {:?}", a.stats());
        assert_eq!(
            a.stats().torn_crashes,
            a.stats().crashes,
            "every crash torn"
        );
        assert_eq!(a.trace(), run(9).trace(), "same seed, same tear points");
        assert_ne!(a.trace(), run(10).trace());
    }

    /// A node that does not opt in recovers from a torn crash exactly as
    /// from a clean one; the tear is still recorded and counted.
    #[test]
    fn torn_crash_without_opt_in_recovers_cleanly() {
        let mut s = sim(Faults::NONE, 1);
        s.run(3);
        s.crash_torn(2);
        assert_eq!(s.node(2).ticks, 0);
        assert_eq!((s.stats().crashes, s.stats().torn_crashes), (1, 1));
        assert!(matches!(
            s.trace().last(),
            Some((_, Event::TornCrash { node: 2, tear })) if *tear == TornWrite::default()
        ));
    }

    /// With torn writes disabled (both presets), a fixed seed produces the
    /// exact trace recorded before torn writes existed: length, FNV-1a
    /// hash of its Debug form, and stats all pinned.
    #[test]
    fn torn_disabled_trace_is_byte_identical_to_before() {
        let mut s = sim(
            Faults {
                max_down: 2,
                ..Faults::CHAOS
            },
            42,
        );
        assert_eq!(s.faults.torn, 0);
        for t in 0..200u32 {
            let from = s.rng().below(3) as NodeId;
            s.command(from, ((from + 1) % 3, t));
            s.step();
        }
        let dbg = format!("{:?}", s.trace());
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for b in dbg.bytes() {
            hash ^= b as u64;
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        assert_eq!(s.trace().len(), 405);
        assert_eq!(hash, 0xcab8_66d6_efc3_2fcd);
        let st = s.stats();
        assert_eq!(
            (
                st.delivered,
                st.dropped,
                st.duplicated,
                st.reordered,
                st.crashes,
                st.restarts
            ),
            (43, 90, 7, 10, 3, 2)
        );
        assert_eq!(st.torn_crashes, 0);
    }
}
