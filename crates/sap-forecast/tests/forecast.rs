use sap_core::ids::{AccountId, NodeId};
use sap_core::quota::{ObservationSource, QuotaObservation, QuotaWindow, WindowKind};
use sap_forecast::backtest::{self, Data, Method};
use sap_forecast::history::AccountHistory;
use sap_forecast::{Forecaster, Params, PoolModel, PoolParams, Usage, UsageGrid, from_hours};

const T0: f64 = 490_000.0; // hours since the epoch, on a UTC midnight

fn window(kind: WindowKind, used: f64, at: f64, reset_at: f64) -> QuotaWindow {
    let window_minutes = match kind {
        WindowKind::FiveHour => Some(300),
        _ => Some(10080),
    };
    QuotaWindow {
        kind,
        used_percent: used,
        reset_at: Some(from_hours(reset_at)),
        window_minutes,
        observed_at: from_hours(at),
        source: ObservationSource::Passive,
    }
}

fn observation(windows: Vec<QuotaWindow>) -> QuotaObservation {
    QuotaObservation {
        account: AccountId("claude:test".into()),
        node: NodeId("n".into()),
        seq: 0,
        windows,
        absent: Vec::new(),
        plan: None,
        allowed: None,
    }
}

/// A weekly window rising `per_hour` points every hour for `hours`.
fn steady(per_hour: f64, hours: usize, weekly_reset: f64) -> AccountHistory {
    let observations: Vec<_> = (0..=hours)
        .map(|h| {
            observation(vec![window(
                WindowKind::Weekly,
                per_hour * h as f64,
                T0 + h as f64,
                weekly_reset,
            )])
        })
        .collect();
    AccountHistory::from_observations(&observations)
}

#[test]
fn reading_jitter_is_not_counted_as_a_reset() {
    // Probe and passive readings of the same moment often differ by a point.
    let readings = [50.0, 49.0, 50.0, 49.0, 51.0];
    let observations: Vec<_> = readings
        .iter()
        .enumerate()
        .map(|(i, &u)| observation(vec![window(WindowKind::Weekly, u, T0 + i as f64 * 0.1, T0 + 100.0)]))
        .collect();
    let history = AccountHistory::from_observations(&observations);
    let used: f64 = history.windows[0]
        .hourly_consumption(T0 + 1.0, 4)
        .into_iter()
        .flatten()
        .sum();
    assert_eq!(used, 1.0);
}

#[test]
fn steady_use_is_projected_through_the_reset() {
    let history = steady(1.0, 48, T0 + 60.0);
    let now = T0 + 48.0;
    let forecaster = Forecaster::fit(std::slice::from_ref(&history), now, Params::default());
    let path = &forecaster.forecast(&history, now, 24.0)[0];
    let at = |h: f64| backtest::value_at(&path.points, now + h);
    assert!((at(10.0) - 58.0).abs() < 0.5, "got {}", at(10.0));
    // The window resets at T0 + 60 and starts over from zero.
    assert!(at(12.5) < 1.0, "got {}", at(12.5));
    assert!((at(20.0) - 8.0).abs() < 0.5, "got {}", at(20.0));
    assert_eq!(path.exhausted_at, None);
}

#[test]
fn a_full_window_stops_the_others() {
    // Five-hour window at 100% for two more hours; weekly rising one point an hour.
    let observations: Vec<_> = (0..=24)
        .map(|h| {
            let t = T0 + h as f64;
            let five = if h == 24 { 100.0 } else { (h % 5) as f64 * 20.0 };
            observation(vec![
                window(WindowKind::Weekly, h as f64, t, T0 + 200.0),
                window(
                    WindowKind::FiveHour,
                    five,
                    t,
                    if h == 24 {
                        t + 2.0
                    } else {
                        T0 + ((h / 5 + 1) * 5) as f64
                    },
                ),
            ])
        })
        .collect();
    let history = AccountHistory::from_observations(&observations);
    let now = T0 + 24.0;
    let forecaster = Forecaster::fit(std::slice::from_ref(&history), now, Params::default());
    let paths = forecaster.forecast(&history, now, 6.0);
    let weekly = paths.iter().find(|p| p.kind == WindowKind::Weekly).unwrap();
    assert_eq!(backtest::value_at(&weekly.points, now + 1.5), 24.0);
    assert!(backtest::value_at(&weekly.points, now + 4.0) > 24.0);
}

#[test]
fn model_beats_persistence_on_steady_use() {
    let data = Data {
        accounts: vec![steady(0.5, 72, T0 + 168.0), steady(1.0, 72, T0 + 168.0)],
        usage: UsageGrid::new(&[], &[]),
    };
    let origins = backtest::origins(&data.accounts, 12.0, 2.0);
    let horizons = [6.0, 12.0];
    let model = backtest::evaluate(
        &data,
        &WindowKind::Weekly,
        Method::Model(Params::default()),
        &origins,
        &horizons,
    );
    let persistence = backtest::evaluate(&data, &WindowKind::Weekly, Method::Persistence, &origins, &horizons);
    for (m, p) in model.iter().zip(&persistence) {
        assert!(m.mae < 0.5 && p.mae > 2.0, "model {m:?} persistence {p:?}");
    }
}

/// Two accounts that each took half of a steady 10-per-hour demand for two days, using
/// 0.1 weekly points per unit. `a_full` makes the first account's last reading 100%,
/// blocked until its weekly reset ten hours later.
fn pool_of_two(a_full: bool, b_full: bool) -> (Vec<AccountHistory>, UsageGrid, f64) {
    let now = T0 + 48.0;
    let account = |full: bool, reset: f64| {
        let mut observations: Vec<_> = (0..48)
            .map(|h| observation(vec![window(WindowKind::Weekly, 0.5 * h as f64, T0 + h as f64, reset)]))
            .collect();
        let last = if full { 100.0 } else { 24.0 };
        observations.push(observation(vec![window(WindowKind::Weekly, last, now, reset)]));
        AccountHistory::from_observations(&observations)
    };
    let half: Vec<Usage> = (0..48)
        .map(|h| Usage {
            at: T0 + h as f64 + 0.5,
            amount: 5.0,
        })
        .collect();
    let accounts = vec![account(a_full, now + 10.0), account(b_full, now + 100.0)];
    (accounts, UsageGrid::new(&[half.clone(), half], &[]), now)
}

#[test]
fn pool_moves_demand_off_a_blocked_account() {
    let (accounts, usage, now) = pool_of_two(true, false);
    let model = PoolModel::fit(&accounts, &usage, now, PoolParams::default());
    let forecast = model.forecast(&accounts, now, 20.0);
    let b = &forecast.accounts[1][0];
    // B takes the whole demand while A is full: 10 units an hour at 0.1 points each.
    let rise = backtest::value_at(&b.points, now + 5.0) - backtest::value_at(&b.points, now);
    assert!((rise - 5.0).abs() < 0.3, "B rose {rise}");
    // After A's reset the demand is shared again.
    let later = backtest::value_at(&b.points, now + 19.0) - backtest::value_at(&b.points, now + 14.0);
    assert!((later - 2.5).abs() < 0.3, "B rose {later} after A reset");
    assert_eq!(forecast.unserved.last().unwrap().1, 0.0);
}

#[test]
fn pool_reports_demand_no_account_can_take() {
    let (accounts, usage, now) = pool_of_two(true, true);
    let forecast = PoolModel::fit(&accounts, &usage, now, PoolParams::default()).forecast(&accounts, now, 5.0);
    let unserved = forecast.unserved.last().unwrap().1;
    assert!((unserved - 50.0).abs() < 3.0, "unserved {unserved}");
}

#[test]
fn resets_roll_forward_without_looping() {
    use sap_forecast::history::next_reset_after;
    assert_eq!(next_reset_after(10.0, Some(5.0), 9.0), Some(10.0));
    assert_eq!(next_reset_after(10.0, Some(5.0), 10.0), Some(15.0));
    assert_eq!(next_reset_after(10.0, Some(5.0), 14.9), Some(15.0));
    assert_eq!(next_reset_after(10.0, Some(5.0), 15.0), Some(20.0));
    // A reset a year stale lands on the next one in a single step.
    assert_eq!(
        next_reset_after(T0, Some(168.0), T0 + 52.0 * 168.0 + 1.0),
        Some(T0 + 53.0 * 168.0)
    );
    // Windows with no usable length do not roll.
    for length in [None, Some(0.0), Some(-1.0), Some(f64::NAN)] {
        assert_eq!(next_reset_after(10.0, length, 12.0), None, "{length:?}");
    }
}

#[test]
fn a_zero_length_window_does_not_stall_the_forecast() {
    let mut history = steady(0.5, 48, T0 + 72.0);
    history.windows.push(sap_forecast::history::WindowHistory {
        kind: WindowKind::Other("secondary".into()),
        length_hours: Some(0.0),
        samples: vec![sap_forecast::history::Sample {
            at: T0 + 40.0,
            used: 0.0,
            reset_at: Some(T0 + 40.0),
        }],
    });
    let histories = [history];
    let usage = UsageGrid::new(&[Vec::new()], &[]);
    let pool = PoolModel::fit(&histories, &usage, T0 + 48.0, PoolParams::default());
    let forecast = pool.forecast(&histories, T0 + 48.0, 168.0);
    assert_eq!(forecast.accounts[0].len(), 2);
}
