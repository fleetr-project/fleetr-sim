//! False-evacuation and detection-delay measurement for
//! `fleetr_ctrl::plan_evacuation` (fleetr-sim#14): the fault-injection
//! measurement the `EvacuateConfig` defaults in fleetr-ctrl#35 name as
//! their verification (GOAL.md automation criteria: detection delay and
//! false-action rate measured, not asserted). Seeded synthetic
//! Node-condition traces are driven through the real planner at the
//! default config, one 1s tick at a time, threading `EvacuateState`
//! exactly as a caller would. Every random choice comes from a seeded
//! `fleetr_sim::Rng`, so a seed reproduces its trace exactly.
//!
//! Scenarios (500 seeds each, 600 ticks per seed unless stated):
//!
//! - Healthy flapping near the threshold: one noisy subsystem at a
//!   time (disk-error or memory-pressure condition flapping on/off in
//!   bursts) plus lease renewals jittered to every 5..=20s against the
//!   10s TTL, so the lease component flaps too. The score peaks at
//!   50 + 18 = 68, just under the 70 evacuate threshold.
//! - Sustained disk-error failure: disk-error latches on at a seeded
//!   onset tick and lease renewals stop (the Node is really failing),
//!   so detection waits for the lease-delay component to grow.
//! - Sustained disk-error only, lease kept fresh: isolates what one
//!   signal alone can do (50 points, never enough by itself).
//! - Lease-delay only: renewals stop, no condition signals; the lease
//!   component caps at 40, under both thresholds' start side.
//! - Coincident transients (stress probe beyond the healthy trace):
//!   disk-error and memory-pressure each appear independently on 10%
//!   of ticks with a fresh lease, so both signals are true on ~1% of
//!   ticks with no sustained failure behind them.
//!
//! Measured at the default config (500 seeds/scenario; run with
//! `-- --nocapture` for the table):
//!
//! - Healthy flapping: 0/500 seeds false-evacuated (0 transitions),
//!   peak score 68, with 8,565 of 300,000 ticks scoring >= 60, so the
//!   margin to the 70 threshold is 2 points at the observed peak.
//! - Sustained disk-error + lease stop: 500/500 seeds latched,
//!   detection delay 19..=23 ticks (mean 21.04), inside the stated
//!   23-tick bound; no seed latched before onset. The delay includes
//!   the persistence requirement (`persistence_ticks` default 3,
//!   fleetr-project/fleetr-ctrl#74): the score must stay at or above
//!   the threshold for 3 consecutive ticks, adding 2 ticks over the
//!   pre-persistence measurement (17..=21, mean 19.04).
//! - Sustained disk-error only (fresh lease): 0/500 latched, peak 50.
//!   Lease-delay only: 0/500 latched, peak 40 (the cap). A single
//!   signal alone never evacuates at the defaults.
//! - Coincident transients: 0/500 seeds false-evacuated (0 latch
//!   transitions), with 3,527 ticks scoring >= 60 (both signals true,
//!   80 points) so the zero is not vacuous. Before the persistence
//!   requirement this scenario false-evacuated in 500/500 seeds; a
//!   single coincident tick no longer latches, and three consecutive
//!   coincident ticks never occurred in these traces. How often real
//!   disk-error and memory-pressure conditions coincide transiently
//!   for 3+ consecutive ticks remains a hypothesis (above).
//!
//! Hypothesis: these rates carry over to a real cluster only if real
//! condition flapping looks like these traces (burst lengths, duty
//! cycles, lease jitter, signal independence). Verification method:
//! replay the same sweep against recorded Node-condition and lease
//! traces from a real deployment once the server loop wires evacuation
//! in, and compare scenario by scenario.

use fleetr_ctrl::{
    plan_evacuation, risk_score, EvacuateConfig, EvacuateInput, EvacuateState, NodeRiskInput,
    PodPlacement,
};
use fleetr_sim::Rng;

/// Seeds per scenario.
const SEEDS: u64 = 500;
/// Ticks per trace; one tick is one second of planner time.
const TICKS: u64 = 600;
/// Stated detection bound for the sustained disk-error failure, in
/// ticks from onset (inclusive) to the first latched tick. Worst case
/// by construction: the lease was renewed on the onset tick, so the
/// score needs the 10s TTL plus 10s overdue (20 lease points on top of
/// the 50 disk points) before it reaches 70, plus
/// `persistence_ticks - 1` (2 at the default) further ticks at or
/// above the threshold before the latch engages.
const DETECTION_BOUND_TICKS: u64 = 23;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Scenario {
    /// Seeds in which the subject Node latched at least once.
    latched_seeds: u64,
    /// False->true latch transitions across all seeds.
    latch_transitions: u64,
    /// Total ticks spent latched across all seeds.
    latched_ticks: u64,
    /// Highest risk score observed on any tick of any seed.
    peak_score: u32,
    /// Ticks with score >= 60: exposure near the 70 threshold, so a
    /// zero false-evacuation count is not vacuous.
    near_threshold_ticks: u64,
    /// Ticks each condition signal was true, so a harness bug that
    /// never raises a signal fails loudly.
    disk_ticks: u64,
    memory_ticks: u64,
    /// Detection delay (onset tick to first latched tick, inclusive)
    /// over seeds that latched; zero when none did.
    delay_min: u64,
    delay_max: u64,
    delay_sum: u64,
    /// Seeds that latched before the failure onset: must stay zero in
    /// the sustained-failure scenario.
    latched_before_onset: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Sweep {
    healthy_flapping: Scenario,
    sustained_disk_and_lease_stop: Scenario,
    sustained_disk_only: Scenario,
    lease_delay_only: Scenario,
    coincident_transients: Scenario,
}

fn subject(
    disk_error: bool,
    memory_pressure: bool,
    lease_last_renewed_ms: Option<u64>,
) -> NodeRiskInput {
    NodeRiskInput {
        name: "n1".to_string(),
        disk_error,
        memory_pressure,
        lease_last_renewed_ms,
    }
}

/// Drive one trace of subject-Node inputs (one per tick, tick = 1s)
/// through the planner at the default config, with a healthy second
/// Node holding the other Ready replica so moves are plannable.
/// `onset` is the failure onset tick for delay accounting, if any.
fn run_trace(trace: &[NodeRiskInput], onset: Option<u64>, out: &mut Scenario) {
    let config = EvacuateConfig::default();
    let pods = vec![
        PodPlacement {
            name: "web-0".to_string(),
            node: "n1".to_string(),
            owner_deployment: Some("web".to_string()),
            ready: true,
        },
        PodPlacement {
            name: "web-1".to_string(),
            node: "n2".to_string(),
            owner_deployment: Some("web".to_string()),
            ready: true,
        },
    ];
    let mut state = EvacuateState::default();
    let mut was_latched = false;
    let mut first_latch: Option<u64> = None;
    for (tick, node) in trace.iter().enumerate() {
        let tick = tick as u64;
        let now_ms = tick * 1000;
        let score = risk_score(node, &config, now_ms);
        out.peak_score = out.peak_score.max(score);
        if score >= 60 {
            out.near_threshold_ticks += 1;
        }
        if node.disk_error {
            out.disk_ticks += 1;
        }
        if node.memory_pressure {
            out.memory_ticks += 1;
        }
        let healthy = NodeRiskInput {
            name: "n2".to_string(),
            disk_error: false,
            memory_pressure: false,
            lease_last_renewed_ms: Some(now_ms),
        };
        let plan = plan_evacuation(
            &EvacuateInput {
                nodes: vec![node.clone(), healthy],
                pods: pods.clone(),
                state,
                now_ms,
            },
            &config,
        );
        state = plan.next_state;
        let latched = state.latched.contains("n1");
        if latched {
            out.latched_ticks += 1;
            if !was_latched {
                out.latch_transitions += 1;
            }
            if first_latch.is_none() {
                first_latch = Some(tick);
            }
        }
        was_latched = latched;
    }
    if let Some(first) = first_latch {
        out.latched_seeds += 1;
        if let Some(onset) = onset {
            if first < onset {
                out.latched_before_onset += 1;
            } else {
                let delay = first - onset + 1;
                out.delay_min = if out.delay_min == 0 {
                    delay
                } else {
                    out.delay_min.min(delay)
                };
                out.delay_max = out.delay_max.max(delay);
                out.delay_sum += delay;
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Noise {
    Quiet,
    Disk,
    Memory,
}

/// Healthy flapping: one noisy subsystem at a time in bursts, lease
/// renewals every 5..=20s against the 10s TTL.
fn healthy_flapping_trace(rng: &mut Rng) -> Vec<NodeRiskInput> {
    let mut noise = Noise::Quiet;
    let mut renewed_tick = 0u64;
    let mut next_renewal = 5 + rng.below(16);
    (0..TICKS)
        .map(|tick| {
            if tick >= next_renewal {
                renewed_tick = tick;
                next_renewal = tick + 5 + rng.below(16);
            }
            noise = match noise {
                Noise::Quiet => {
                    let draw = rng.below(1000);
                    if draw < 300 {
                        Noise::Disk
                    } else if draw < 500 {
                        Noise::Memory
                    } else {
                        Noise::Quiet
                    }
                }
                Noise::Disk if rng.chance(450) => Noise::Quiet,
                Noise::Memory if rng.chance(450) => Noise::Quiet,
                other => other,
            };
            subject(
                noise == Noise::Disk,
                noise == Noise::Memory,
                Some(renewed_tick * 1000),
            )
        })
        .collect()
}

/// Sustained failure from a seeded onset. `lease_stops` freezes the
/// lease at its last pre-onset renewal; otherwise renewals continue
/// every 5s. `disk`/`memory` select the sustained condition signals.
fn sustained_trace(
    rng: &mut Rng,
    disk: bool,
    memory: bool,
    lease_stops: bool,
) -> (Vec<NodeRiskInput>, u64) {
    let onset = 50 + rng.below(100);
    let frozen_renewal = onset - onset % 5;
    let trace = (0..TICKS)
        .map(|tick| {
            let failing = tick >= onset;
            let renewed_tick = if lease_stops && failing {
                frozen_renewal
            } else {
                tick - tick % 5
            };
            subject(
                failing && disk,
                failing && memory,
                Some(renewed_tick * 1000),
            )
        })
        .collect();
    (trace, onset)
}

/// Coincident transients: each signal independently true on 10% of
/// ticks, lease always fresh.
fn coincident_trace(rng: &mut Rng) -> Vec<NodeRiskInput> {
    (0..TICKS)
        .map(|tick| {
            subject(
                rng.chance(100),
                rng.chance(100),
                Some((tick - tick % 5) * 1000),
            )
        })
        .collect()
}

fn run_sweep(seeds: u64) -> Sweep {
    let mut sweep = Sweep::default();
    for seed in 0..seeds {
        let base = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let trace = healthy_flapping_trace(&mut Rng::new(base ^ 0x11));
        run_trace(&trace, None, &mut sweep.healthy_flapping);

        let (trace, onset) = sustained_trace(&mut Rng::new(base ^ 0x22), true, false, true);
        run_trace(
            &trace,
            Some(onset),
            &mut sweep.sustained_disk_and_lease_stop,
        );

        let (trace, onset) = sustained_trace(&mut Rng::new(base ^ 0x33), true, false, false);
        run_trace(&trace, Some(onset), &mut sweep.sustained_disk_only);

        let (trace, onset) = sustained_trace(&mut Rng::new(base ^ 0x44), false, false, true);
        run_trace(&trace, Some(onset), &mut sweep.lease_delay_only);

        let trace = coincident_trace(&mut Rng::new(base ^ 0x55));
        run_trace(&trace, None, &mut sweep.coincident_transients);
    }
    sweep
}

fn print_table(sweep: &Sweep) {
    println!(
        "evacuation sweep: {SEEDS} seeds/scenario, {TICKS} ticks (1s) per seed, default EvacuateConfig"
    );
    for (name, s) in [
        ("healthy flapping", &sweep.healthy_flapping),
        (
            "sustained disk+lease-stop",
            &sweep.sustained_disk_and_lease_stop,
        ),
        ("sustained disk only", &sweep.sustained_disk_only),
        ("lease-delay only", &sweep.lease_delay_only),
        ("coincident transients", &sweep.coincident_transients),
    ] {
        println!(
            "{name:>28}: latched {}/{SEEDS} seeds, {} transitions, {} latched ticks, \
             peak score {}, {} ticks >=60, disk {} ticks, memory {} ticks, \
             delay min {} max {} mean {:.2}",
            s.latched_seeds,
            s.latch_transitions,
            s.latched_ticks,
            s.peak_score,
            s.near_threshold_ticks,
            s.disk_ticks,
            s.memory_ticks,
            s.delay_min,
            s.delay_max,
            if s.latched_seeds == 0 {
                0.0
            } else {
                s.delay_sum as f64 / s.latched_seeds as f64
            },
        );
    }
}

#[test]
fn evacuation_sweep_bounds() {
    let sweep = run_sweep(SEEDS);
    print_table(&sweep);

    // Healthy flapping: zero false evacuations at the default config,
    // with real near-threshold exposure so the zero is not vacuous.
    // The peak score reaches into the 60s (disk 50 + lease-delay up to
    // 18) but never the 70 threshold; a threshold or weight change
    // that lets one noisy subsystem plus lease jitter evacuate a
    // healthy Node fails here.
    let healthy = &sweep.healthy_flapping;
    assert!(healthy.disk_ticks > 0, "harness never raised disk-error");
    assert!(
        healthy.memory_ticks > 0,
        "harness never raised memory-pressure"
    );
    assert!(
        healthy.peak_score >= 62,
        "healthy trace never approached the threshold: peak {}",
        healthy.peak_score
    );
    assert!(
        healthy.near_threshold_ticks > 0,
        "no near-threshold exposure in healthy trace"
    );
    assert_eq!(
        healthy.latched_seeds, 0,
        "false evacuations under healthy flapping: {} seeds latched",
        healthy.latched_seeds
    );
    assert_eq!(healthy.latch_transitions, 0);

    // Sustained disk-error failure with lease renewals stopped: every
    // seed latches, none before onset, all within the stated bound.
    // The delay is bounded below too: disk points alone (50) cannot
    // latch, so detection provably waits for lease delay to accrue.
    let sustained = &sweep.sustained_disk_and_lease_stop;
    assert_eq!(sustained.latched_before_onset, 0);
    assert_eq!(
        sustained.latched_seeds,
        SEEDS,
        "sustained failure missed in {} seeds",
        SEEDS - sustained.latched_seeds
    );
    assert!(
        sustained.delay_max <= DETECTION_BOUND_TICKS,
        "detection delay {} ticks exceeds bound {DETECTION_BOUND_TICKS}",
        sustained.delay_max
    );
    assert!(
        sustained.delay_min > 1,
        "latched on the onset tick: disk alone must not be enough"
    );

    // One sustained signal with a fresh lease, and lease delay alone,
    // never evacuate: both peak below the threshold by design. These
    // pin the weights so a retune that makes a single signal evacuate
    // is a deliberate, visible change.
    let disk_only = &sweep.sustained_disk_only;
    assert_eq!(disk_only.peak_score, 50);
    assert_eq!(disk_only.latched_seeds, 0);
    let lease_only = &sweep.lease_delay_only;
    assert_eq!(lease_only.peak_score, 40, "lease cap never reached");
    assert_eq!(lease_only.latched_seeds, 0);

    // Coincident transients: the persistence requirement
    // (persistence_ticks default 3, fleetr-ctrl#74) means a single
    // tick where both transient signals coincide (80 points) no
    // longer latches an evacuation of a Node with no sustained
    // failure. Measured 0/500 seeds latched with thousands of
    // coincident ticks, so the zero is not vacuous; a regression to
    // single-tick latching (persistence effectively 1) fails here.
    let coincident = &sweep.coincident_transients;
    assert!(coincident.disk_ticks > 0 && coincident.memory_ticks > 0);
    assert!(
        coincident.near_threshold_ticks > 0,
        "no coincident ticks: the zero latch count would be vacuous"
    );
    assert_eq!(coincident.peak_score, 80);
    assert_eq!(
        coincident.latched_seeds, 0,
        "coincident transients latched in {}/{SEEDS} seeds",
        coincident.latched_seeds
    );
    assert_eq!(coincident.latch_transitions, 0);
}

#[test]
fn evacuation_sweep_is_deterministic() {
    assert_eq!(run_sweep(25), run_sweep(25));
}

/// One planner tick for the hysteresis sequence, returning the next
/// state and whether n1 is latched.
fn hysteresis_tick(
    state: EvacuateState,
    node: NodeRiskInput,
    now_ms: u64,
) -> (EvacuateState, bool) {
    let plan = plan_evacuation(
        &EvacuateInput {
            nodes: vec![node],
            pods: Vec::new(),
            state,
            now_ms,
        },
        &EvacuateConfig::default(),
    );
    let latched = plan.next_state.latched.contains("n1");
    (plan.next_state, latched)
}

#[test]
fn hysteresis_band_holds_until_below_clear_threshold() {
    // Latch at 80 (disk + memory) under the persistence rule
    // (persistence_ticks default 3): the first two over-threshold
    // ticks do not latch, the third does. Then walk the score down
    // through the band: 50 (disk only) and exactly 40 (lease cap, no
    // signals) stay latched; 38 (lease 19s overdue, no signals)
    // unlatches.
    let (state, latched) =
        hysteresis_tick(EvacuateState::default(), subject(true, true, Some(0)), 0);
    assert!(!latched, "one 80-point tick must not latch (persistence)");
    let (state, latched) = hysteresis_tick(state, subject(true, true, Some(0)), 0);
    assert!(!latched, "two 80-point ticks must not latch (persistence)");
    let (state, latched) = hysteresis_tick(state, subject(true, true, Some(0)), 0);
    assert!(latched, "three consecutive 80-point ticks must latch");
    let (state, latched) = hysteresis_tick(state, subject(true, false, Some(1000)), 1000);
    assert!(latched, "50 points inside the band must stay latched");
    let (state, latched) = hysteresis_tick(state, subject(false, false, None), 2000);
    assert!(
        latched,
        "exactly the clear threshold (40) must stay latched"
    );
    let (state, latched) = hysteresis_tick(state, subject(false, false, Some(0)), 29_000);
    assert!(!latched, "38 points below the clear threshold must unlatch");
    // And without the latch memory, band scores do not start an
    // evacuation: 50 and 40 from a clean state stay unlatched.
    let (_, latched) = hysteresis_tick(state.clone(), subject(true, false, Some(30_000)), 30_000);
    assert!(!latched, "50 points must not start an evacuation");
    let (_, latched) = hysteresis_tick(state, subject(false, false, None), 31_000);
    assert!(!latched, "40 points must not start an evacuation");
}

#[test]
fn latched_node_never_alternates_while_score_flaps_in_band() {
    // After latching, flap the score randomly inside the hysteresis
    // band (40..=68) for 200 ticks per seed: the latch must hold on
    // every tick (no evacuate/cancel alternation), then clear once
    // the score drops below the band.
    for seed in 0..50u64 {
        let mut rng = Rng::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x66);
        // Establish the latch under the persistence rule: three
        // consecutive 80-point ticks (persistence_ticks default 3).
        let (state, latched) =
            hysteresis_tick(EvacuateState::default(), subject(true, true, Some(0)), 0);
        assert!(!latched);
        let (state, latched) = hysteresis_tick(state, subject(true, true, Some(0)), 0);
        assert!(!latched);
        let (mut state, latched) = hysteresis_tick(state, subject(true, true, Some(0)), 0);
        assert!(latched);
        for tick in 1..=200u64 {
            let now_ms = (tick + 100) * 1000;
            // Band scores: 40 (no lease record), 48 (memory + 9s
            // overdue lease), 50 (disk), 68 (disk + 9s overdue lease).
            let node = match rng.below(4) {
                0 => subject(false, false, None),
                1 => subject(false, true, Some(now_ms - 19_000)),
                2 => subject(true, false, Some(now_ms)),
                _ => subject(true, false, Some(now_ms - 19_000)),
            };
            let score = risk_score(&node, &EvacuateConfig::default(), now_ms);
            assert!((40..70).contains(&score), "band score {score} out of band");
            let (next, latched) = hysteresis_tick(state, node, now_ms);
            state = next;
            assert!(
                latched,
                "seed {seed} tick {tick}: unlatched inside the band"
            );
        }
        let (_, latched) = hysteresis_tick(state, subject(false, false, Some(301_000)), 301_000);
        assert!(!latched, "seed {seed}: healthy score must clear the latch");
    }
}
