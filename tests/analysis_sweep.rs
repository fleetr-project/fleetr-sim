//! False-action measurement for the rollout-analysis evaluator
//! (`fleetr_metrics::evaluate_error_ratio`, fleetr-sim#12): the
//! simulator measurement fleetr-metrics `docs/metrics.md` child issue 7
//! requires before any controller acts on verdicts. Synthetic request
//! traffic in a healthy regime (1.5% errors), a breaching regime (20%
//! errors), and a healthy-to-breaching switch mid-window is pushed as
//! cumulative-counter batches every 15s, with fault injection (dropped
//! batches, delayed batches arriving out of order, producer counter
//! resets), and fed through the real evaluator over a grid of
//! (threshold, window, min-samples) rules. Every random choice comes
//! from a seeded `fleetr_sim::Rng`, so a seed reproduces its traffic
//! exactly and all grid cells judge the same traffic (paired
//! comparison).
//!
//! Assertions encode the qualitative ordering a wrong evaluator or a
//! wrong harness would break, not the exact rates; the printed table
//! is the measurement. Rates are per evaluation (every 120s), and
//! evaluations within one seed share overlapping windows, so they are
//! correlated samples, not independent trials. Run with
//! `-- --nocapture` to see the table.

use fleetr_metrics::{
    evaluate_error_ratio, AnalysisRule, Config, Kind, Sample, SeriesKey, Store, Verdict,
};
use fleetr_sim::Rng;

/// Seeds per scenario. 200 seeds x 16 evaluations = 3,200 verdicts per
/// grid cell and regime.
const SEEDS: u64 = 200;
/// Producer push interval, matching the nominal 15s in
/// fleetr-metrics `docs/metrics.md`.
const BATCH_MS: i64 = 15_000;
/// Traffic timeline length: 45 minutes of batches.
const BATCHES: i64 = 180;
/// First evaluation: one longest window (900s) of traffic exists.
const FIRST_EVAL_MS: i64 = 900_000;
const EVAL_STEP_MS: i64 = 120_000;
/// Healthy regime error probability, below every grid threshold.
const HEALTHY_ERROR_PERMILLE: u32 = 15;
/// Breaching regime error probability, above every grid threshold.
const BREACH_ERROR_PERMILLE: u32 = 200;
/// Switch scenario: healthy before this, breaching from here on.
const SWITCH_MS: i64 = 1_350_000;
/// Fault injection per batch.
const DROP_PERMILLE: u32 = 50;
const DELAY_PERMILLE: u32 = 100;
/// Share of seeds whose producer restarts once mid-run (both counters
/// reset to zero together, as one producer process would).
const RESET_PERMILLE: u32 = 300;

const THRESHOLDS: [f64; 3] = [0.02, 0.05, 0.10];
const WINDOWS_MS: [i64; 3] = [60_000, 300_000, 900_000];
const MIN_SAMPLES: [u64; 3] = [10, 100, 500];
/// The default-shaped rule the headline numbers quote: 5% errors over
/// 5 minutes with at least 100 requests.
const DEFAULT_CELL: (usize, usize, usize) = (1, 1, 1);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Cell {
    healthy_evals: u64,
    /// Breach verdicts in the healthy regime: a rollback of a good
    /// rollout.
    false_breach: u64,
    healthy_insufficient: u64,
    breach_evals: u64,
    /// Healthy verdicts in the breaching regime.
    missed_breach: u64,
    breach_insufficient: u64,
}

impl Cell {
    fn detected(&self) -> u64 {
        self.breach_evals - self.missed_breach - self.breach_insufficient
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Sweep {
    cells: [[[Cell; 3]; 3]; 3],
    /// Generated traffic totals per regime, so a harness bug that
    /// swapped the regimes fails loudly instead of measuring nonsense.
    healthy_requests: u64,
    healthy_errors: u64,
    breach_requests: u64,
    breach_errors: u64,
    /// Faults actually injected across all scenarios.
    dropped_batches: u64,
    delayed_batches: u64,
    resets: u64,
    /// Switch scenario under the default-shaped rule.
    switch_seeds: u64,
    switch_false_breach_before: u64,
    switch_evals_before: u64,
    switch_detected_after_full_window: u64,
    switch_evals_after_full_window: u64,
    /// Seeds whose first post-switch breach arrived within one window
    /// (300s) of the switch, and the worst lag seen.
    switch_detected_within_window: u64,
    switch_max_lag_ms: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Regime {
    Healthy,
    Breaching,
    Switch,
}

fn key(name: &str) -> SeriesKey {
    SeriesKey::new(name, vec![("deployment".to_string(), "web".to_string())]).unwrap()
}

/// One producer batch: cumulative counter values at `timestamp_ms`,
/// delivered (unless dropped) at `arrival_ms`.
struct Batch {
    arrival_ms: i64,
    timestamp_ms: i64,
    total: f64,
    errors: f64,
}

/// Generate one seed's traffic and delivery schedule. Returns the
/// batches that arrive, sorted by arrival, plus generated totals and
/// fault counts.
fn generate(seed: u64, regime: Regime, sweep: &mut Sweep) -> Vec<Batch> {
    let salt = match regime {
        Regime::Healthy => 0x11,
        Regime::Breaching => 0x22,
        Regime::Switch => 0x33,
    };
    let mut rng = Rng::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ salt);
    let reset_batch = if rng.chance(RESET_PERMILLE) {
        // Somewhere in the evaluated span, not at the very edges.
        Some(20 + rng.below(140) as i64)
    } else {
        None
    };
    if reset_batch.is_some() {
        sweep.resets += 1;
    }
    let mut batches = Vec::new();
    let (mut cum_total, mut cum_errors) = (0u64, 0u64);
    for batch in 0..=BATCHES {
        let timestamp_ms = batch * BATCH_MS;
        if batch > 0 {
            if reset_batch == Some(batch) {
                cum_total = 0;
                cum_errors = 0;
            }
            // ~1 request/s: 10..=20 requests per 15s batch.
            let requests = 10 + rng.below(11);
            let error_permille = match regime {
                Regime::Healthy => HEALTHY_ERROR_PERMILLE,
                Regime::Breaching => BREACH_ERROR_PERMILLE,
                Regime::Switch => {
                    if timestamp_ms <= SWITCH_MS {
                        HEALTHY_ERROR_PERMILLE
                    } else {
                        BREACH_ERROR_PERMILLE
                    }
                }
            };
            let mut errors = 0u64;
            for _ in 0..requests {
                if rng.chance(error_permille) {
                    errors += 1;
                }
            }
            cum_total += requests;
            cum_errors += errors;
            match regime {
                Regime::Healthy => {
                    sweep.healthy_requests += requests;
                    sweep.healthy_errors += errors;
                }
                Regime::Breaching => {
                    sweep.breach_requests += requests;
                    sweep.breach_errors += errors;
                }
                Regime::Switch => {}
            }
        }
        // Fault injection on delivery. The baseline batch (t=0) is
        // delivered cleanly so every window has a starting point.
        let mut arrival_ms = timestamp_ms;
        if batch > 0 {
            if rng.chance(DROP_PERMILLE) {
                sweep.dropped_batches += 1;
                continue;
            }
            if rng.chance(DELAY_PERMILLE) {
                sweep.delayed_batches += 1;
                arrival_ms += (2 + rng.below(7) as i64) * BATCH_MS;
            }
        }
        batches.push(Batch {
            arrival_ms,
            timestamp_ms,
            total: cum_total as f64,
            errors: cum_errors as f64,
        });
    }
    batches.sort_by_key(|b| (b.arrival_ms, b.timestamp_ms));
    batches
}

/// Run one seed of one scenario: ingest batches as they arrive and
/// evaluate the whole grid (or, for the switch, the default cell) at
/// each evaluation time.
fn run_seed(seed: u64, regime: Regime, sweep: &mut Sweep) {
    let batches = generate(seed, regime, sweep);
    let errors_key = key("http_request_errors_total");
    let total_key = key("http_requests_total");
    let mut store = Store::new(Config::default());
    let mut delivered = 0usize;
    let mut first_breach_after_switch: Option<i64> = None;
    let mut eval_ms = FIRST_EVAL_MS;
    while eval_ms <= BATCHES * BATCH_MS {
        while delivered < batches.len() && batches[delivered].arrival_ms <= eval_ms {
            let batch = &batches[delivered];
            for (key, value) in [(&total_key, batch.total), (&errors_key, batch.errors)] {
                store
                    .ingest(Sample {
                        key: key.clone(),
                        kind: Kind::Counter,
                        timestamp_ms: batch.timestamp_ms,
                        value,
                    })
                    .unwrap();
            }
            delivered += 1;
        }
        match regime {
            Regime::Switch => {
                let (ti, wi, mi) = DEFAULT_CELL;
                let rule = AnalysisRule {
                    threshold: THRESHOLDS[ti],
                    window_ms: WINDOWS_MS[wi],
                    min_samples: MIN_SAMPLES[mi],
                };
                let verdict = evaluate_error_ratio(&store, &errors_key, &total_key, &rule, eval_ms);
                if eval_ms <= SWITCH_MS {
                    sweep.switch_evals_before += 1;
                    if matches!(verdict, Verdict::Breach { .. }) {
                        sweep.switch_false_breach_before += 1;
                    }
                } else {
                    if first_breach_after_switch.is_none()
                        && matches!(verdict, Verdict::Breach { .. })
                    {
                        first_breach_after_switch = Some(eval_ms);
                    }
                    // Once the whole window is breaching traffic, the
                    // verdict must be a detection, not dilution.
                    if eval_ms >= SWITCH_MS + WINDOWS_MS[wi] {
                        sweep.switch_evals_after_full_window += 1;
                        if matches!(verdict, Verdict::Breach { .. }) {
                            sweep.switch_detected_after_full_window += 1;
                        }
                    }
                }
            }
            Regime::Healthy | Regime::Breaching => {
                for (ti, &threshold) in THRESHOLDS.iter().enumerate() {
                    for (wi, &window_ms) in WINDOWS_MS.iter().enumerate() {
                        for (mi, &min_samples) in MIN_SAMPLES.iter().enumerate() {
                            let rule = AnalysisRule {
                                threshold,
                                window_ms,
                                min_samples,
                            };
                            let verdict = evaluate_error_ratio(
                                &store,
                                &errors_key,
                                &total_key,
                                &rule,
                                eval_ms,
                            );
                            let cell = &mut sweep.cells[ti][wi][mi];
                            match (regime, verdict) {
                                (Regime::Healthy, Verdict::Breach { .. }) => {
                                    cell.healthy_evals += 1;
                                    cell.false_breach += 1;
                                }
                                (Regime::Healthy, Verdict::InsufficientData { .. }) => {
                                    cell.healthy_evals += 1;
                                    cell.healthy_insufficient += 1;
                                }
                                (Regime::Healthy, Verdict::Healthy { .. }) => {
                                    cell.healthy_evals += 1;
                                }
                                (Regime::Breaching, Verdict::Healthy { .. }) => {
                                    cell.breach_evals += 1;
                                    cell.missed_breach += 1;
                                }
                                (Regime::Breaching, Verdict::InsufficientData { .. }) => {
                                    cell.breach_evals += 1;
                                    cell.breach_insufficient += 1;
                                }
                                (Regime::Breaching, Verdict::Breach { .. }) => {
                                    cell.breach_evals += 1;
                                }
                                (Regime::Switch, _) => unreachable!(),
                            }
                        }
                    }
                }
            }
        }
        eval_ms += EVAL_STEP_MS;
    }
    if regime == Regime::Switch {
        sweep.switch_seeds += 1;
        if let Some(first) = first_breach_after_switch {
            let lag = first - SWITCH_MS;
            sweep.switch_max_lag_ms = sweep.switch_max_lag_ms.max(lag);
            if lag <= WINDOWS_MS[DEFAULT_CELL.1] {
                sweep.switch_detected_within_window += 1;
            }
        }
    }
}

fn run_sweep(seeds: u64) -> Sweep {
    let mut sweep = Sweep::default();
    for seed in 0..seeds {
        run_seed(seed, Regime::Healthy, &mut sweep);
        run_seed(seed, Regime::Breaching, &mut sweep);
        run_seed(seed, Regime::Switch, &mut sweep);
    }
    sweep
}

fn rate(n: u64, d: u64) -> f64 {
    if d == 0 {
        0.0
    } else {
        n as f64 / d as f64
    }
}

fn print_table(sweep: &Sweep) {
    println!(
        "analysis sweep: {SEEDS} seeds/scenario, healthy {} permille errors, breaching {} \
         permille errors, ~1 req/s, batches every {}s, drop {} permille, delay {} permille, \
         resets {}",
        HEALTHY_ERROR_PERMILLE,
        BREACH_ERROR_PERMILLE,
        BATCH_MS / 1000,
        DROP_PERMILLE,
        DELAY_PERMILLE,
        sweep.resets,
    );
    println!(
        "generated: healthy {}/{} errors, breaching {}/{} errors; dropped {} batches, delayed {}",
        sweep.healthy_errors,
        sweep.healthy_requests,
        sweep.breach_errors,
        sweep.breach_requests,
        sweep.dropped_batches,
        sweep.delayed_batches,
    );
    println!(
        "{:>9} {:>7} {:>6} | {:>22} | {:>22}",
        "threshold", "window", "min", "healthy regime", "breaching regime"
    );
    for (ti, &threshold) in THRESHOLDS.iter().enumerate() {
        for (wi, &window_ms) in WINDOWS_MS.iter().enumerate() {
            for (mi, &min_samples) in MIN_SAMPLES.iter().enumerate() {
                let cell = &sweep.cells[ti][wi][mi];
                println!(
                    "{:>9.2} {:>6}s {:>6} | false {:>5}/{:<5} {:>5.2}% ins {:>5.1}% | \
                     missed {:>5}/{:<5} {:>5.2}% ins {:>5.1}%",
                    threshold,
                    window_ms / 1000,
                    min_samples,
                    cell.false_breach,
                    cell.healthy_evals,
                    100.0 * rate(cell.false_breach, cell.healthy_evals),
                    100.0 * rate(cell.healthy_insufficient, cell.healthy_evals),
                    cell.missed_breach + cell.breach_insufficient,
                    cell.breach_evals,
                    100.0
                        * rate(
                            cell.missed_breach + cell.breach_insufficient,
                            cell.breach_evals
                        ),
                    100.0 * rate(cell.breach_insufficient, cell.breach_evals),
                );
            }
        }
    }
    println!(
        "switch (default rule): false breach before {}/{}, detected after full window {}/{}, \
         first breach within one window in {}/{} seeds, max lag {}s",
        sweep.switch_false_breach_before,
        sweep.switch_evals_before,
        sweep.switch_detected_after_full_window,
        sweep.switch_evals_after_full_window,
        sweep.switch_detected_within_window,
        sweep.switch_seeds,
        sweep.switch_max_lag_ms / 1000,
    );
}

#[test]
fn analysis_sweep_ordering_and_rates() {
    let sweep = run_sweep(SEEDS);
    print_table(&sweep);

    // The harness generated the regimes it claims: ~1.5% and ~20% errors.
    let healthy_ratio = rate(sweep.healthy_errors, sweep.healthy_requests);
    let breach_ratio = rate(sweep.breach_errors, sweep.breach_requests);
    assert!(
        (0.01..0.02).contains(&healthy_ratio),
        "healthy regime ratio {healthy_ratio}"
    );
    assert!(
        (0.15..0.25).contains(&breach_ratio),
        "breaching regime ratio {breach_ratio}"
    );
    // Fault injection actually happened.
    assert!(sweep.dropped_batches > 0, "no dropped batches");
    assert!(sweep.delayed_batches > 0, "no delayed batches");
    assert!(sweep.resets > 0, "no counter resets");

    // Raising min-samples never creates a breach: on identical traffic
    // it can only turn verdicts into insufficient-data. This holds
    // exactly, cell by cell, for any correct evaluator.
    for ti in 0..THRESHOLDS.len() {
        for wi in 0..WINDOWS_MS.len() {
            for mi in 1..MIN_SAMPLES.len() {
                let lower = &sweep.cells[ti][wi][mi - 1];
                let higher = &sweep.cells[ti][wi][mi];
                assert!(
                    higher.false_breach <= lower.false_breach,
                    "min-samples {} -> {} increased false breaches at threshold {} window {}s: \
                     {} -> {}",
                    MIN_SAMPLES[mi - 1],
                    MIN_SAMPLES[mi],
                    THRESHOLDS[ti],
                    WINDOWS_MS[wi] / 1000,
                    lower.false_breach,
                    higher.false_breach,
                );
                assert!(
                    higher.detected() <= lower.detected(),
                    "min-samples {} -> {} increased detections at threshold {} window {}s",
                    MIN_SAMPLES[mi - 1],
                    MIN_SAMPLES[mi],
                    THRESHOLDS[ti],
                    WINDOWS_MS[wi] / 1000,
                );
            }
        }
    }

    // A longer window does not increase false rollbacks on the same
    // seeds, at a min-samples the shortest window can actually reach
    // (with min=100 the 60s window is always insufficient-data, so the
    // comparison there measures the sample floor, not the window).
    // The healthy ratio sits below every threshold, so more samples
    // per verdict can only shrink the false-breach tail.
    for ti in 0..THRESHOLDS.len() {
        for wi in 1..WINDOWS_MS.len() {
            let shorter = &sweep.cells[ti][wi - 1][0];
            let longer = &sweep.cells[ti][wi][0];
            assert!(
                longer.false_breach <= shorter.false_breach,
                "window {}s -> {}s increased false breaches at threshold {}: {} -> {}",
                WINDOWS_MS[wi - 1] / 1000,
                WINDOWS_MS[wi] / 1000,
                THRESHOLDS[ti],
                shorter.false_breach,
                longer.false_breach,
            );
        }
    }
    // The measurement has signal: the tightest threshold over the
    // shortest window does false-breach sometimes, so the ordering
    // above is not vacuously comparing zeros.
    assert!(
        sweep.cells[0][0][0].false_breach > sweep.cells[0][2][0].false_breach,
        "expected short-window false breaches at threshold 0.02, got {} vs {}",
        sweep.cells[0][0][0].false_breach,
        sweep.cells[0][2][0].false_breach,
    );

    // The min-samples floor binds where it should: 500 samples cannot
    // fit in a 60s window at ~1 req/s, so every verdict there is
    // insufficient-data in both regimes; and a 900s window at min=10
    // always has enough data despite drops, delays, and resets.
    let starved = &sweep.cells[1][0][2];
    assert_eq!(starved.healthy_insufficient, starved.healthy_evals);
    assert_eq!(starved.breach_insufficient, starved.breach_evals);
    let fed = &sweep.cells[1][2][0];
    assert_eq!(fed.healthy_insufficient, 0);
    assert_eq!(fed.breach_insufficient, 0);

    // Default-shaped rule: detects the breaching regime in the large
    // majority of evaluations and rarely false-breaches.
    let (ti, wi, mi) = DEFAULT_CELL;
    let default = &sweep.cells[ti][wi][mi];
    assert!(
        rate(default.detected(), default.breach_evals) >= 0.95,
        "default rule detected only {}/{} breaching evaluations",
        default.detected(),
        default.breach_evals,
    );
    assert!(
        rate(default.false_breach, default.healthy_evals) <= 0.01,
        "default rule false-breached {}/{} healthy evaluations",
        default.false_breach,
        default.healthy_evals,
    );

    // Switch: once the window is fully breaching traffic the default
    // rule detects it, and the first breach lands within one window
    // of the switch in the large majority of seeds.
    assert!(
        rate(
            sweep.switch_detected_after_full_window,
            sweep.switch_evals_after_full_window
        ) >= 0.95,
        "switch detection after full window {}/{}",
        sweep.switch_detected_after_full_window,
        sweep.switch_evals_after_full_window,
    );
    assert!(
        rate(sweep.switch_detected_within_window, sweep.switch_seeds) >= 0.95,
        "switch detected within one window in {}/{} seeds",
        sweep.switch_detected_within_window,
        sweep.switch_seeds,
    );
}

#[test]
fn analysis_sweep_is_deterministic() {
    // Fewer seeds than the measurement: determinism is a property of
    // the harness, not of the seed count, and this keeps check.sh fast.
    assert_eq!(run_sweep(25), run_sweep(25));
}
