//! Revocation propagation sweep (fleetr-sim#24): how long a revoked
//! Pod/Service leaf stays usable as a function of the agent's
//! revoked-serial fetch cadence and an API outage, against the
//! one-hour leaf validity bound (revocation distribution, fleetr-pki
//! `docs/pod-mtls.md` child issue 5; server side fleetr#320 and
//! fleetr-api#167).
//!
//! Driven, not modelled: the agent-side fetch planner
//! (fleetr-agent#83, on fleetr-agent main) is driven directly
//! through every cell, with the cadence swept through
//! `RevocationPlannerConfig` and the landed backoff defaults
//! (10 s doubling to a 300 s cap, reset on success) kept. A fetch
//! enforces the revocation exactly when the planner condemns the
//! held leaf, so the numbers measure the shipped planner, not a
//! restatement of its shape.
//!
//! One leaf issued at t=0 with one-hour validity (expiry t=3600 s)
//! is revoked at a seeded uniform offset inside its validity. The
//! agent's first fetch is at a seeded uniform phase inside the
//! first cadence interval. For a nonzero outage length the outage
//! window is placed so the revocation lands at a seeded uniform
//! point inside it: the revocation is recorded server-side while
//! this agent cannot reach the API, which is the case where
//! propagation delay is decided by the outage, not the cadence.
//! Fetches inside the outage fail; the first successful fetch at or
//! after the revocation enforces it and ends the run. A run counts
//! as after-expiry when enforcement lands at or after expiry, i.e.
//! revocation never beat expiry. No request latency is modelled.
//!
//! Measured numbers are recorded in the README ("Revocation
//! propagation measurement"); run with `-- --nocapture` for the
//! full table.

use fleetr_agent::cert::PodKey;
use fleetr_agent::{HeldLeaf, HeldLeafKey, RevocationPlanner, RevocationPlannerConfig};
use fleetr_sim::Rng;
use std::collections::BTreeSet;

/// Leaf validity: one hour.
const VALIDITY_S: u64 = 3600;
/// Fetch cadences swept, seconds.
const CADENCES_S: [u64; 4] = [10, 30, 60, 300];
/// Outage lengths swept, seconds: none, a sixth, a third, and a
/// half of validity.
const OUTAGES_S: [u64; 4] = [0, 600, 1200, 1800];
/// Seeds per cell; the same seeds at every cadence and outage.
const SEEDS: u64 = 500;
/// Retry delay cap of the landed planner defaults, seconds; the
/// bound assertions use it, the planner itself owns the schedule.
const BACKOFF_CAP_S: u64 = 300;
/// Serial of the one held leaf; the fetched set names it once the
/// revocation time has passed.
const LEAF_SERIAL: u128 = 1;

#[derive(Debug, Clone, Copy)]
struct Outcome {
    revoked_at_s: u64,
    enforced_at_s: u64,
}

impl Outcome {
    fn delay_s(&self) -> u64 {
        self.enforced_at_s - self.revoked_at_s
    }
    fn after_expiry(&self) -> bool {
        self.enforced_at_s >= VALIDITY_S
    }
}

/// Simulate one agent by driving the real planner. Fetches start
/// at `phase_s` (the planner's first fetch is due immediately, so
/// the phase is when this agent starts), repeat every `cadence_s`
/// after a success, and retry with the planner's doubling backoff
/// (capped) after a failure inside `[outage_start_s,
/// outage_start_s + outage_len_s)`. The outage start is signed: a
/// window that began before the leaf was issued (`outage_start_s`
/// negative) ends at `outage_start_s + outage_len_s`, not a full
/// length after issuance. Returns when a successful fetch condemns
/// the held leaf, i.e. first succeeds at or after `revoked_at_s`.
fn run(
    cadence_s: u64,
    phase_s: u64,
    revoked_at_s: u64,
    outage_start_s: i64,
    outage_len_s: u64,
) -> Outcome {
    let outage_end_s = outage_start_s + outage_len_s as i64;
    let held = [HeldLeaf {
        key: HeldLeafKey::Pod(PodKey {
            pod: "pod".into(),
            uid: "uid-pod".into(),
        }),
        serial: LEAF_SERIAL,
    }];
    let mut planner = RevocationPlanner::new(RevocationPlannerConfig {
        cadence_ms: cadence_s * 1000,
        ..RevocationPlannerConfig::default()
    });
    let mut now_s = phase_s;
    loop {
        // Attempts are spaced at most max(cadence, cap) apart and
        // the outage is finite, so this terminates; the bound turns
        // a modelling bug into a panic instead of a hang.
        assert!(
            now_s <= revoked_at_s + outage_len_s + cadence_s + BACKOFF_CAP_S,
            "no enforcement by bound (cadence {cadence_s}, revoke {revoked_at_s}, outage {outage_start_s}+{outage_len_s})"
        );
        assert!(
            planner.plan(now_s * 1000),
            "planner did not ask for the fetch at {now_s} s"
        );
        if (now_s as i64) >= outage_start_s && (now_s as i64) < outage_end_s {
            planner.record_failure(now_s * 1000);
        } else {
            let revoked = if now_s >= revoked_at_s {
                BTreeSet::from([LEAF_SERIAL])
            } else {
                BTreeSet::new()
            };
            if !planner
                .record_success(now_s * 1000, &held, &revoked)
                .is_empty()
            {
                return Outcome {
                    revoked_at_s,
                    enforced_at_s: now_s,
                };
            }
        }
        now_s = planner.next_fetch_at_ms().expect("outcome recorded") / 1000;
    }
}

/// One seeded run in a cell. Draw order is fixed so a seed means the
/// same revocation offset at every cadence and outage length.
fn seeded_run(seed: u64, cadence_s: u64, outage_len_s: u64) -> Outcome {
    let mut rng = Rng::new(seed.wrapping_mul(0x9e37_79b9).wrapping_add(24));
    let revoked_at_s = rng.below(VALIDITY_S);
    let phase_s = rng.below(cadence_s);
    // Revocation lands uniformly inside the outage window; the
    // window may start before the leaf was issued, which only means
    // the agent was already in backoff when the leaf appeared. The
    // start stays signed: clamping it to 0 would extend the outage
    // end by the clamped amount and inflate every mean.
    let into_outage_s = if outage_len_s == 0 {
        0
    } else {
        rng.below(outage_len_s)
    };
    let outage_start_s = revoked_at_s as i64 - into_outage_s as i64;
    run(
        cadence_s,
        phase_s,
        revoked_at_s,
        outage_start_s,
        outage_len_s,
    )
}

#[derive(Debug)]
struct Cell {
    cadence_s: u64,
    outage_len_s: u64,
    worst_delay_s: u64,
    mean_delay_s: f64,
    after_expiry: usize,
}

fn cell(cadence_s: u64, outage_len_s: u64) -> (Cell, Vec<Outcome>) {
    let outcomes: Vec<Outcome> = (0..SEEDS)
        .map(|seed| seeded_run(seed, cadence_s, outage_len_s))
        .collect();
    let cell = Cell {
        cadence_s,
        outage_len_s,
        worst_delay_s: outcomes.iter().map(|o| o.delay_s()).max().unwrap(),
        mean_delay_s: outcomes.iter().map(|o| o.delay_s()).sum::<u64>() as f64 / SEEDS as f64,
        after_expiry: outcomes.iter().filter(|o| o.after_expiry()).count(),
    };
    (cell, outcomes)
}

#[test]
fn revocation_propagation_sweep() {
    println!(
        "cadence_s  outage_s  runs  worst_delay_s  mean_delay_s  after_expiry  after_expiry_frac"
    );
    let mut cells = Vec::new();
    for cadence_s in CADENCES_S {
        for outage_len_s in OUTAGES_S {
            let (cell, outcomes) = cell(cadence_s, outage_len_s);
            println!(
                "{:>9}  {:>8}  {:>4}  {:>13}  {:>12.1}  {:>12}  {:>17.3}",
                cell.cadence_s,
                cell.outage_len_s,
                SEEDS,
                cell.worst_delay_s,
                cell.mean_delay_s,
                cell.after_expiry,
                cell.after_expiry as f64 / SEEDS as f64,
            );
            // The bound every cell must satisfy, whatever the
            // cadence: attempts are spaced at most max(cadence,
            // backoff cap) apart, the outage ends at most
            // outage_len after the revocation, so the first
            // successful fetch at or after the revocation lands
            // within outage_len + max(cadence, cap) of it. With no
            // outage this is the cadence bound: delay <= cadence.
            let bound_s = outage_len_s + cadence_s.max(BACKOFF_CAP_S);
            for outcome in &outcomes {
                assert!(
                    outcome.delay_s() <= bound_s,
                    "cadence {cadence_s} outage {outage_len_s}: delay {} over bound {bound_s}",
                    outcome.delay_s()
                );
                // Enforcement therefore beats expiry whenever the
                // revocation is issued at least the bound before
                // expiry; after-expiry runs can only come from
                // revocations inside that last window.
                if outcome.revoked_at_s + bound_s < VALIDITY_S {
                    assert!(
                        !outcome.after_expiry(),
                        "cadence {cadence_s} outage {outage_len_s}: revoked at {} \
                         but enforced at {}",
                        outcome.revoked_at_s,
                        outcome.enforced_at_s
                    );
                }
            }
            cells.push(cell);
        }
    }

    // Headline at the planner's default 60 s cadence: with no outage
    // the worst delay is the cadence itself, and even a
    // third-of-validity outage keeps the worst delay inside
    // outage + backoff cap (1500 s), so a revocation issued in the
    // first 2100 s of validity is always enforced before expiry.
    let headline = cells
        .iter()
        .find(|c| c.cadence_s == 60 && c.outage_len_s == 0)
        .unwrap();
    assert!(headline.worst_delay_s <= 60);
    let third = cells
        .iter()
        .find(|c| c.cadence_s == 60 && c.outage_len_s == 1200)
        .unwrap();
    assert!(third.worst_delay_s <= 1500);
    // The after-expiry rows are not vacuous: a half-validity outage
    // really does let some revocations outlive the leaf, at every
    // cadence, so the zeroes in the no-outage rows mean something.
    for cadence_s in CADENCES_S {
        let half = cells
            .iter()
            .find(|c| c.cadence_s == cadence_s && c.outage_len_s == 1800)
            .unwrap();
        assert!(
            half.after_expiry > 0,
            "cadence {cadence_s} half-validity outage never outlived the leaf"
        );
    }
}

#[test]
fn pinned_fetch_schedule_cases() {
    // No outage: fetches at 0, 60, 120, ...; a revocation at 61 s
    // is enforced by the 120 s fetch.
    let outcome = run(60, 0, 61, 0, 0);
    assert_eq!(outcome.enforced_at_s, 120);
    assert_eq!(outcome.delay_s(), 59);
    // A fetch exactly at the revocation enforces it with no delay.
    assert_eq!(run(60, 0, 120, 0, 0).delay_s(), 0);
    // Outage [60, 1260) with revocation at its start: attempts at
    // 60, 70, 90, 130, 210, 370, 670, 970 all fail inside the
    // outage and 1270 is the first success, a 1210 s delay --
    // inside the outage + cap bound of 1500 s, and the backoff
    // schedule, not the cadence, decides it.
    let outcome = run(60, 0, 60, 60, 1200);
    assert_eq!(outcome.enforced_at_s, 1270);
    assert_eq!(outcome.delay_s(), 1210);
    // A fetch exactly at the outage end succeeds: outage [0, 70)
    // fails attempts at 0, 10, 30 and the 70 s attempt enforces a
    // revocation issued at 0.
    assert_eq!(run(60, 0, 0, 0, 70).enforced_at_s, 70);
    // Cadence spacing resumes after the outage: attempts at 0, 10,
    // 30 fail inside [0, 70), 70 succeeds, and fetches continue at
    // 130, 190, ..., so a revocation at 131 s is enforced at 190 s,
    // one cadence after the previous fetch, not one backoff cap
    // later.
    let outcome = run(60, 0, 131, 0, 70);
    assert_eq!(outcome.enforced_at_s, 190);
    // Outage started before the leaf was issued: revocation at
    // 100 s, 500 s into a 1200 s outage, so the window is
    // [-400, 800), not [0, 1200). Attempts at 0, 10, 30, 70, 150,
    // 310, 610 fail inside it and 910 is the first success. The
    // clamped placement ([0, 1200)) would enforce at 1210 s, so
    // this case fails on a saturating-subtraction placement.
    let outcome = run(60, 0, 100, 100 - 500, 1200);
    assert_eq!(outcome.enforced_at_s, 910);
    assert_eq!(outcome.delay_s(), 810);
}

#[test]
fn sweep_catches_cadence_longer_than_validity() {
    // A misconfigured cadence longer than the leaf validity must
    // fail the headline bound the real cadences satisfy (no-outage
    // worst delay within the largest swept cadence, 300 s) and let
    // revocations outlive the leaf with no outage at all, proving
    // the sweep can catch a wrong cadence default.
    let (mutant, _) = cell(7200, 0);
    assert!(
        mutant.worst_delay_s > 300,
        "mutant worst delay {}",
        mutant.worst_delay_s
    );
    assert!(mutant.after_expiry > 0);
    let (real, _) = cell(300, 0);
    assert!(real.worst_delay_s <= 300);
}
