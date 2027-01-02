//! Cert-renewal outage sweep for `fleetr_agent::cert::PodCertPlanner`
//! (fleetr-sim#20, updated for the half-remaining default in
//! fleetr-sim#22): the fault-injection measurement behind the planner's
//! hypothesis that renewing a leaf at half of its validity, with the
//! default exponential backoff (10 s doubling to a 300 s cap), rides out
//! an API outage shorter than one third of validity without the leaf
//! expiring (fleetr#310, fleetr-agent#79).
//!
//! Model: one Pod leaf of one-hour validity issued at t=0, so renewal is
//! due at t=1800 s and expiry is t=3600 s. The real planner (default
//! config) is driven once per simulated second; a request inside the
//! outage window `[start, start + length)` fails and is reported with
//! `record_failure`, a request outside it succeeds, delivers a fresh
//! leaf, and ends the run (one renewal cycle is the unit under test).
//! No jitter is modelled: the planner's backoff has none, and instead
//! the outage start offset relative to the renewal point is swept
//! densely (every 60 s from 1200 s before to 600 s after it), so every
//! alignment of outage end against the backoff schedule is covered.
//! A run counts as expired when the successful renewal lands at or
//! after expiry; the gap is how long no valid leaf was delivered past
//! expiry (0 when renewal lands exactly at expiry).
//!
//! Measured numbers are recorded in the README ("Cert renewal outage
//! measurement"); run with `-- --nocapture` for the full table.

use fleetr_agent::cert::{LeafValidity, PodCertConfig, PodCertInput, PodCertPlanner, PodKey};

/// Leaf validity: one hour, the shortest lifetime the planner's
/// hypothesis claims to cover.
const VALIDITY_S: u64 = 3600;
/// Renewal point at the default fraction: half through validity
/// (one half remaining, fleetr-agent#79).
const RENEWAL_S: u64 = VALIDITY_S / 2;
/// Outage lengths swept, seconds: 0, fractions of validity up to just
/// under one third (1199 s), exactly one third, and over one third.
const LENGTHS_S: [u64; 9] = [0, 300, 600, 900, 1080, 1199, 1200, 1500, 1800];
/// Outage start offsets relative to the renewal point, seconds.
const OFFSETS_S: [i64; 31] = {
    let mut offsets = [0i64; 31];
    let mut i = 0;
    while i < 31 {
        offsets[i] = -1200 + 60 * i as i64;
        i += 1;
    }
    offsets
};
/// Give up this long after expiry; every swept outage ends well before
/// it, so a run that reaches the horizon is a modelling bug.
const HORIZON_S: u64 = VALIDITY_S + 7200;

#[derive(Debug, Clone, Copy)]
struct Outcome {
    /// When the successful renewal was delivered, seconds.
    renewed_at_s: u64,
    /// Requests attempted, failures plus the final success.
    attempts: u64,
}

impl Outcome {
    fn expired(&self) -> bool {
        self.renewed_at_s >= VALIDITY_S
    }
    fn gap_s(&self) -> u64 {
        self.renewed_at_s.saturating_sub(VALIDITY_S)
    }
}

/// Drive the real planner through one outage. `cfg` is the default
/// config for the sweep itself and a misconfigured one for the mutant
/// check.
fn run(cfg: PodCertConfig, outage_start_s: u64, outage_len_s: u64) -> Outcome {
    let key = PodKey {
        pod: "pod".into(),
        uid: "uid-pod".into(),
    };
    let mut planner = PodCertPlanner::new(cfg);
    let mut attempts = 0;
    for now_s in 0..=HORIZON_S {
        let input = PodCertInput {
            key: key.clone(),
            leaf: Some(LeafValidity {
                issued_at_ms: 0,
                expires_at_ms: VALIDITY_S * 1000,
            }),
        };
        if planner.plan(now_s * 1000, &[input]).contains(&key) {
            attempts += 1;
            if now_s >= outage_start_s && now_s < outage_start_s + outage_len_s {
                planner.record_failure(&key, now_s * 1000);
            } else {
                planner.record_success(&key);
                return Outcome {
                    renewed_at_s: now_s,
                    attempts,
                };
            }
        }
    }
    panic!(
        "no successful renewal by horizon {HORIZON_S}s (outage {outage_start_s}+{outage_len_s})"
    );
}

fn start_s(offset_s: i64) -> u64 {
    (RENEWAL_S as i64 + offset_s) as u64
}

#[test]
fn cert_renewal_outage_sweep() {
    println!("outage_len_s  len/validity  runs  expired  expired_frac  worst_gap_s  max_attempts");
    let mut rows = Vec::new();
    for len_s in LENGTHS_S {
        let outcomes: Vec<Outcome> = OFFSETS_S
            .iter()
            .map(|&off| run(PodCertConfig::default(), start_s(off), len_s))
            .collect();
        let expired = outcomes.iter().filter(|o| o.expired()).count();
        let worst_gap = outcomes.iter().map(|o| o.gap_s()).max().unwrap();
        let max_attempts = outcomes.iter().map(|o| o.attempts).max().unwrap();
        println!(
            "{len_s:>12}  {:>12.3}  {:>4}  {expired:>7}  {:>12.3}  {worst_gap:>11}  {max_attempts:>12}",
            len_s as f64 / VALIDITY_S as f64,
            outcomes.len(),
            expired as f64 / outcomes.len() as f64,
        );
        rows.push((len_s, expired, worst_gap));
    }

    // The bound the sweep asserts. An outage that ends at or before
    // the last backoff attempt before expiry (t=3310 s: the attempt
    // schedule from the renewal point is 1800, 1810, 1830, 1870, 1950,
    // 2110, 2410, 2710, 3010, 3310, then 3610 past expiry) never lets
    // the leaf expire, whatever its start offset: either renewal
    // already succeeded before the outage, or that attempt lands after
    // the outage ends and before expiry. In length terms, for an
    // outage starting at the renewal point that is 1510 s, about 0.42
    // of validity -- comfortably over the one third the hypothesis
    // states, which the old one-third-remaining default refuted
    // (fleetr-sim#20: a 1199 s outage from t=2400 s renewed 10 s after
    // expiry). The pinned cases below keep both numbers honest.
    for &len_s in &LENGTHS_S {
        for &off in &OFFSETS_S {
            let end_s = start_s(off) + len_s;
            if end_s <= 3310 {
                let outcome = run(PodCertConfig::default(), start_s(off), len_s);
                assert!(
                    !outcome.expired(),
                    "outage {len_s}s at offset {off}s ends {end_s}s but renewed at {}s",
                    outcome.renewed_at_s
                );
            }
        }
    }
    // Every swept length up to 1500 s (about 0.42 of validity) never
    // expires at any start offset; only the half-validity outage
    // does, and only when it starts late enough to cover the last
    // pre-expiry attempt.
    for (len_s, expired, _) in &rows {
        if *len_s <= 1500 {
            assert_eq!(*expired, 0, "outage {len_s}s expired in some offset");
        }
    }
    // The old counterexample now rides out: a 1199 s outage (just
    // under one third of validity) starting exactly at the renewal
    // point ends at t=2999 s and the next backoff attempt renews at
    // t=3010 s, well inside validity.
    let just_under_third = run(PodCertConfig::default(), RENEWAL_S, 1199);
    assert_eq!(just_under_third.renewed_at_s, 3010);
    assert_eq!(just_under_third.gap_s(), 0);
    // Exactly one third from the renewal point ends at t=3000 s; the
    // same attempt renews it.
    let exactly_third = run(PodCertConfig::default(), RENEWAL_S, 1200);
    assert_eq!(exactly_third.renewed_at_s, 3010);
    assert_eq!(exactly_third.gap_s(), 0);
    // Pinned worst case: a half-validity outage from the renewal
    // point ends exactly at expiry and the capped backoff does not
    // retry until t=3610 s, so the leaf is expired for 10 s.
    // Shortening the cap or renewing earlier would change this
    // number; if it changes, update the README table and this
    // assertion together.
    let half = run(PodCertConfig::default(), RENEWAL_S, 1800);
    assert_eq!(half.renewed_at_s, 3610);
    assert_eq!(half.gap_s(), 10);
}

#[test]
fn sweep_catches_renewal_at_expiry_mutant() {
    // A planner misconfigured to renew only at expiry (remaining
    // fraction 0) must show up as expired even with no outage and
    // with a short outage the real planner rides out, proving the
    // sweep can catch a wrong renewal point.
    let mutant = PodCertConfig {
        renew_remaining_num: 0,
        ..PodCertConfig::default()
    };
    let no_outage = run(mutant, RENEWAL_S, 0);
    assert!(
        no_outage.expired(),
        "mutant renewed at {}",
        no_outage.renewed_at_s
    );
    assert_eq!(no_outage.renewed_at_s, VALIDITY_S);

    let short_outage = run(mutant, RENEWAL_S, 300);
    assert!(short_outage.expired());
    // The real planner renews inside validity for the same outage.
    let real = run(PodCertConfig::default(), RENEWAL_S, 300);
    assert!(!real.expired());
    assert_eq!(real.renewed_at_s, 2110);
}
