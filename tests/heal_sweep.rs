//! Fault-injection sweep for the Raft self-healing monitor
//! (`fleetr_raft::heal`, fleetr-sim#6): the verification method named for
//! the `HealConfig` default thresholds, which are a hypothesis until
//! measured. A scripted host feeds one `Observation` per tick and applies
//! each emitted action immediately through `Membership::apply`, the same
//! `ConfChange` the server loop will propose. Every random choice comes
//! from a seeded `fleetr_sim::Rng`, so a seed reproduces its run exactly.
//!
//! Assertions encode safety properties (no false demotion of a healthy
//! cluster, at most one healing action in flight, quorum never lost,
//! promotion only after resync plus cooldown), not the exact threshold
//! values; the printed summary is the measurement a human judges the
//! defaults by. Run with `-- --nocapture` to see it.

use std::collections::BTreeSet;

use fleetr_raft::heal::{HealAction, HealConfig, HealthMonitor, MemberHealth, Observation};
use fleetr_raft::{Membership, NodeId};
use fleetr_sim::Rng;

const COMMIT: u64 = 100;
const SEEDS: u64 = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Summary {
    seeds: u64,
    demotions: u64,
    promotions: u64,
    max_detection_delay: u64,
}

impl Summary {
    fn record(&mut self, run: &Run) {
        self.seeds += 1;
        self.demotions += run.demotions;
        self.promotions += run.promotions;
        self.max_detection_delay = self.max_detection_delay.max(run.max_detection_delay);
    }
    fn line(&self, name: &str) -> String {
        format!(
            "{name}: seeds={} demotions={} promotions={} max_detection_delay={}",
            self.seeds, self.demotions, self.promotions, self.max_detection_delay
        )
    }
}

#[derive(Debug, Default)]
struct Run {
    demotions: u64,
    promotions: u64,
    max_detection_delay: u64,
    /// (tick, action) in emission order.
    actions: Vec<(u64, HealAction)>,
}

/// Scripted host: owns the membership, applies actions the tick after
/// they are emitted (a proposal round-trip), and checks the invariants
/// that must hold on every tick of every scenario.
struct Host {
    monitor: HealthMonitor,
    membership: Membership,
    leader: NodeId,
    pending: Option<HealAction>,
    run: Run,
    /// First tick each member was observed failing in its current
    /// consecutive-failure stretch, for detection-delay measurement.
    failing_since: std::collections::BTreeMap<NodeId, u64>,
    /// Scenario (a) disables this: two members transiently failing on
    /// the same tick lose the healthy majority regardless of the
    /// monitor; its safety claim is zero demotions instead.
    check_quorum: bool,
}

impl Host {
    fn new(voters: &[NodeId]) -> Host {
        Host {
            // The defaults under test, not a tuned config.
            monitor: HealthMonitor::new(HealConfig::default()),
            membership: Membership {
                voters: voters.iter().copied().collect(),
                learners: BTreeSet::new(),
                new_voters: None,
            },
            leader: voters[0],
            pending: None,
            run: Run::default(),
            failing_since: Default::default(),
            check_quorum: true,
        }
    }

    fn tick(&mut self, now: u64, members: Vec<MemberHealth>) {
        if let Some(action) = self.pending.take() {
            self.membership = self
                .membership
                .apply(action.conf_change())
                .expect("emitted action must apply to the membership it was decided on");
        }
        for m in &members {
            if is_failing(m) {
                self.failing_since.entry(m.id).or_insert(now);
            } else {
                self.failing_since.remove(&m.id);
            }
        }
        // Quorum invariant: healthy voters are a majority of the voter
        // set on every tick (checked before the monitor acts, so a
        // demotion that would break it is caught the next tick at the
        // latest, and the demote_is_safe rule should prevent it at all).
        let healthy_voters = self
            .membership
            .voters
            .iter()
            .filter(|id| members.iter().any(|m| m.id == **id && !is_failing(m)))
            .count();
        assert!(
            !self.check_quorum || healthy_voters * 2 > self.membership.voters.len(),
            "tick {now}: healthy voters {healthy_voters} not a majority of {:?}",
            self.membership.voters
        );
        let obs = Observation {
            now,
            leader: self.leader,
            leader_commit: COMMIT,
            membership: self.membership.clone(),
            members,
        };
        if let Some(action) = self.monitor.observe(&obs) {
            // At most one healing action in flight: a second demotion
            // may only be emitted after the previous healing member was
            // promoted back (the monitor exposes the one in flight).
            match action {
                HealAction::Demote(id) => {
                    self.run.demotions += 1;
                    let since = self.failing_since.get(&id).copied().unwrap_or(now);
                    self.run.max_detection_delay = self.run.max_detection_delay.max(now - since);
                    assert_eq!(self.monitor.healing(), Some(id));
                }
                HealAction::Promote(_) => self.run.promotions += 1,
            }
            self.run.actions.push((now, action));
            self.pending = Some(action);
        }
    }
}

/// Mirrors `MemberHealth::failing` under the default config; duplicated
/// because that predicate is private to fleetr-raft.
fn is_failing(m: &MemberHealth) -> bool {
    let cfg = HealConfig::default();
    m.disk_error
        || m.snapshot_inconsistent
        || m.missed_heartbeats >= cfg.missed_heartbeat_limit
        || m.latency_ticks.is_some_and(|l| l > cfg.max_latency_ticks)
}

fn healthy(id: NodeId, latency: u64) -> MemberHealth {
    MemberHealth {
        id,
        latency_ticks: Some(latency),
        missed_heartbeats: 0,
        disk_error: false,
        snapshot_inconsistent: false,
        match_index: COMMIT,
    }
}

/// One failing signal, chosen by `kind`: 0 disk error, 1 slow response,
/// 2 missed heartbeats, 3 snapshot inconsistency.
fn failing(id: NodeId, kind: u64) -> MemberHealth {
    let mut m = healthy(id, 1);
    match kind % 4 {
        0 => m.disk_error = true,
        1 => m.latency_ticks = Some(HealConfig::default().max_latency_ticks + 5),
        2 => m.missed_heartbeats = 3,
        _ => m.snapshot_inconsistent = true,
    }
    m
}

/// (a) Healthy cluster, long run, with transient failure bursts shorter
/// than the threshold: zero demotions is the safety assertion.
fn scenario_healthy(seed: u64) -> Run {
    let mut rng = Rng::new(seed);
    let mut host = Host::new(&[1, 2, 3]);
    host.check_quorum = false;
    let threshold = HealConfig::default().failure_threshold;
    let mut burst_left = [0u32; 4];
    // A burst is always followed by a healthy tick, so consecutive
    // failures never reach the threshold by construction.
    let mut must_be_healthy = [false; 4];
    for now in 0..2_000 {
        let members = (1..=3)
            .map(|id| {
                if burst_left[id as usize] > 0 {
                    burst_left[id as usize] -= 1;
                    if burst_left[id as usize] == 0 {
                        must_be_healthy[id as usize] = true;
                    }
                    failing(id, rng.below(4))
                } else if must_be_healthy[id as usize] {
                    must_be_healthy[id as usize] = false;
                    healthy(id, 1)
                } else if id != 1 && rng.chance(10) {
                    // Start a burst of 1..threshold failing ticks.
                    burst_left[id as usize] = (rng.below((threshold - 1) as u64)) as u32;
                    if burst_left[id as usize] == 0 {
                        must_be_healthy[id as usize] = true;
                    }
                    failing(id, rng.below(4))
                } else {
                    healthy(id, 1 + rng.below(3))
                }
            })
            .collect();
        host.tick(now, members);
    }
    assert_eq!(host.run.demotions, 0, "seed {seed}: false demotion");
    host.run
}

/// (b) One voter persistently failing from tick 10: exactly one demote,
/// detection delay measured from the first failing observation.
fn scenario_persistent(seed: u64) -> Run {
    let mut rng = Rng::new(seed);
    let kind = rng.below(4);
    let mut host = Host::new(&[1, 2, 3]);
    for now in 0..200 {
        let third = if now >= 10 {
            failing(3, kind)
        } else {
            healthy(3, 1)
        };
        host.tick(now, vec![healthy(1, 1), healthy(2, 1), third]);
    }
    assert_eq!(host.run.demotions, 1, "seed {seed}");
    assert_eq!(host.run.promotions, 0, "seed {seed}: still failing");
    host.run
}

/// (c) Flapping member alternating failing/healthy around the threshold:
/// bursts of exactly `threshold - 1` failures never demote; bursts of
/// `threshold` demote once per heal cycle. Count is reported.
fn scenario_flapping(seed: u64) -> Run {
    let threshold = HealConfig::default().failure_threshold as u64;
    let cooldown = HealConfig::default().cooldown_ticks;
    let mut host = Host::new(&[1, 2, 3]);
    // Phase 1 (sub-threshold flap): no demotion allowed.
    let period = threshold; // threshold-1 failing, then 1 healthy
    for now in 0..500 {
        let third = if now % period == period - 1 {
            healthy(3, 1)
        } else {
            failing(3, seed)
        };
        host.tick(now, vec![healthy(1, 1), healthy(2, 1), third]);
    }
    assert_eq!(host.run.demotions, 0, "seed {seed}: sub-threshold flap");
    // Phase 2 (at-threshold bursts, healthy long enough to resync and
    // promote between them): demote/promote cycles, reported.
    let cycle = threshold + cooldown + 5;
    for i in 0..500 {
        let now = 500 + i;
        let third = if i % cycle < threshold {
            failing(3, seed)
        } else {
            healthy(3, 1)
        };
        host.tick(now, vec![healthy(1, 1), healthy(2, 1), third]);
    }
    assert!(host.run.demotions >= 1, "seed {seed}");
    assert!(
        host.run.promotions >= 1,
        "seed {seed}: healed member promoted between bursts"
    );
    host.run
}

/// (d) Two simultaneous failures in a 5-voter cluster: never more than
/// one healing action in flight (Host asserts per emission, and the
/// second member is only demoted after the first is promoted), quorum
/// preserved on every tick (Host asserts).
fn scenario_two_failures(seed: u64) -> Run {
    let mut host = Host::new(&[1, 2, 3, 4, 5]);
    for now in 0..300 {
        // Member 4 fails from tick 10 and recovers at 100; member 5
        // fails from tick 10 and never recovers.
        let four = if (10..100).contains(&now) {
            failing(4, seed)
        } else {
            healthy(4, 1)
        };
        let five = if now >= 10 {
            failing(5, seed + 1)
        } else {
            healthy(5, 1)
        };
        host.tick(
            now,
            vec![healthy(1, 1), healthy(2, 1), healthy(3, 1), four, five],
        );
    }
    // One demotion while both fail, the second only after member 4 was
    // promoted back: demote, promote, demote in that order.
    let kinds: Vec<&str> = host
        .run
        .actions
        .iter()
        .map(|(_, a)| match a {
            HealAction::Demote(_) => "demote",
            HealAction::Promote(_) => "promote",
        })
        .collect();
    assert_eq!(kinds, ["demote", "promote", "demote"], "seed {seed}");
    host.run
}

/// (e) Healed learner: promotion only after it is caught up
/// (match_index >= leader commit) continuously for the cooldown.
fn scenario_resync(seed: u64) -> Run {
    let cooldown = HealConfig::default().cooldown_ticks;
    let mut host = Host::new(&[1, 2, 3]);
    let caught_up_from = 60;
    for now in 0..200 {
        let third = if now < 20 {
            failing(3, seed) // demoted early
        } else if now < caught_up_from {
            // Healthy but lagging behind the leader commit.
            MemberHealth {
                match_index: COMMIT - 50,
                ..healthy(3, 1)
            }
        } else {
            healthy(3, 1)
        };
        host.tick(now, vec![healthy(1, 1), healthy(2, 1), third]);
    }
    assert_eq!(host.run.demotions, 1, "seed {seed}");
    assert_eq!(host.run.promotions, 1, "seed {seed}");
    let promote_tick = host
        .run
        .actions
        .iter()
        .find(|(_, a)| matches!(a, HealAction::Promote(_)))
        .map(|(t, _)| *t)
        .unwrap();
    assert!(
        promote_tick >= caught_up_from + cooldown,
        "seed {seed}: promoted at {promote_tick}, before resync+cooldown"
    );
    host.run
}

type Scenario = fn(u64) -> Run;

fn sweep() -> String {
    let scenarios: [(&str, Scenario); 5] = [
        ("a healthy", scenario_healthy),
        ("b persistent-failure", scenario_persistent),
        ("c flapping", scenario_flapping),
        ("d two-failures", scenario_two_failures),
        ("e resync", scenario_resync),
    ];
    let mut lines = vec![format!(
        "heal sweep (HealConfig::default: threshold={} cooldown={} min_voters={} max_latency={} missed_hb_limit={})",
        HealConfig::default().failure_threshold,
        HealConfig::default().cooldown_ticks,
        HealConfig::default().min_voters,
        HealConfig::default().max_latency_ticks,
        HealConfig::default().missed_heartbeat_limit,
    )];
    for (name, scenario) in scenarios {
        let mut summary = Summary::default();
        for seed in 0..SEEDS {
            summary.record(&scenario(seed));
        }
        lines.push(summary.line(name));
    }
    lines.join("\n")
}

#[test]
fn heal_sweep_safety_and_summary() {
    let summary = sweep();
    println!("{summary}");
    // The safety assertions live in the scenarios; pin the headline
    // measurements so a threshold or monitor change shows up here.
    assert!(
        summary.contains("a healthy: seeds=32 demotions=0 promotions=0"),
        "{summary}"
    );
    assert!(
        summary.contains("b persistent-failure: seeds=32 demotions=32 promotions=0"),
        "{summary}"
    );
    assert!(
        summary.contains("d two-failures: seeds=32 demotions=64 promotions=32"),
        "{summary}"
    );
    assert!(
        summary.contains("e resync: seeds=32 demotions=32 promotions=32"),
        "{summary}"
    );
}

#[test]
fn heal_sweep_is_deterministic() {
    assert_eq!(sweep(), sweep());
}
