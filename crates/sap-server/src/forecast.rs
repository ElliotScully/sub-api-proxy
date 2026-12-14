//! The usage forecast behind `GET /sap/api/forecast`.
//!
//! Hourly usage per account comes from the store's usage buckets, weighted by token
//! type so it tracks what quota is charged for. Buckets are read incrementally and the
//! forecast is recomputed at most every two minutes.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use sap_core::api::{AccountForecast, ForecastPoint, ForecastSource, UsageForecast, WindowForecast};
use sap_core::ids::AccountId;
use sap_core::quota::WindowKind;
use sap_core::thread::ThreadUsage;
use sap_core::{DateTime, Utc};
use sap_forecast::backtest::value_at;
use sap_forecast::history::{AccountHistory, WindowHistory, next_reset_after};
use sap_forecast::{Forecaster, Params, PoolModel, PoolParams, STEP_HOURS, Usage, UsageGrid, from_hours, to_hours};

use sap_store::Store;

use crate::node::Node;

const REFRESH: Duration = Duration::from_secs(120);
const USAGE_HOURS: i64 = 14 * 24;
const QUOTA_DAYS: i64 = 14;
const HISTORY_HOURS: i64 = 72;
const HORIZON_HOURS: u32 = 7 * 24;
/// Usage buckets can arrive late from peers, so each read repeats the last few hours.
const REREAD_HOURS: i64 = 3;
/// Draining starts this much earlier than the forecast says is needed: a draining
/// account takes new threads only, and demand varies.
const DRAIN_MARGIN: f64 = 1.5;
/// A draining account hands over as its five-hour window passes 90 percent.
const FIVE_HOUR_USABLE: f64 = 0.9;

#[derive(Default)]
pub(crate) struct Cache {
    /// Weighted usage per account per epoch hour.
    hourly: HashMap<AccountId, BTreeMap<i64, f64>>,
    /// The hour each account's next read starts from.
    read_from: HashMap<AccountId, i64>,
    last: Option<(Instant, UsageForecast)>,
}

/// Token-weighted usage, in millions: output costs about five times input, cache
/// writes a quarter more than input, and cache reads a twentieth of it.
fn weight(u: &ThreadUsage) -> f64 {
    (u.input_tokens as f64
        + 1.25 * u.cache_write_tokens as f64
        + 0.05 * u.cache_read_tokens as f64
        + 5.0 * u.output_tokens as f64)
        / 1e6
}

impl Node {
    pub(crate) fn usage_forecast(&self) -> anyhow::Result<UsageForecast> {
        let cache = self.forecast.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.forecast_with(cache)
    }

    /// The periodic refresh. Skipped while another computation holds the cache, so a
    /// slow forecast cannot stack up a waiting thread every refresh.
    pub(crate) fn refresh_usage_forecast(&self) -> anyhow::Result<()> {
        let cache = match self.forecast.try_lock() {
            Ok(cache) => cache,
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Ok(()),
        };
        self.forecast_with(cache).map(drop)
    }

    fn forecast_with(&self, mut cache: std::sync::MutexGuard<'_, Cache>) -> anyhow::Result<UsageForecast> {
        if let Some((at, forecast)) = &cache.last
            && at.elapsed() < REFRESH
        {
            return Ok(forecast.clone());
        }
        let window = self.config.routing.drain_window_secs as f64 / 3600.0;
        let forecast = cache.compute(&self.store, Utc::now(), window)?;
        cache.last = Some((Instant::now(), forecast.clone()));
        *self
            .drain_hours
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = forecast
            .accounts
            .iter()
            .filter_map(|a| Some((a.account.clone(), a.drain_hours?)))
            .collect();
        Ok(forecast)
    }
}

impl Cache {
    fn compute(&mut self, store: &Store, now: DateTime<Utc>, drain_window_hours: f64) -> anyhow::Result<UsageForecast> {
        let accounts: Vec<_> = store.accounts()?.into_iter().filter(|a| !a.disabled).collect();
        let now_hour = to_hours(now).floor() as i64;
        for account in &accounts {
            let from = self
                .read_from
                .get(&account.id)
                .copied()
                .unwrap_or(now_hour - USAGE_HOURS);
            let buckets = store.usage_buckets(&account.id, from_hours(from as f64))?;
            let hourly = self.hourly.entry(account.id.clone()).or_default();
            hourly.retain(|&h, _| h < from && h >= now_hour - USAGE_HOURS);
            for (start, usage) in buckets {
                *hourly.entry(to_hours(start).floor() as i64).or_default() += weight(&usage);
            }
            self.read_from.insert(account.id.clone(), now_hour - REREAD_HOURS);
        }
        let usage: Vec<Vec<Usage>> = accounts
            .iter()
            .map(|a| {
                self.hourly[&a.id]
                    .iter()
                    .map(|(&h, &amount)| Usage {
                        at: h as f64 + 0.5,
                        amount,
                    })
                    .collect()
            })
            .collect();
        let histories = accounts
            .iter()
            .map(|a| {
                let observations = store.quota_history(&a.id, now - chrono::Duration::days(QUOTA_DAYS))?;
                Ok(AccountHistory::from_observations(&observations))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let ids: Vec<AccountId> = accounts.into_iter().map(|a| a.id).collect();
        Ok(build(
            &ids,
            &histories,
            &UsageGrid::new(&usage, &[]),
            now,
            drain_window_hours,
        ))
    }
}

/// Runs the pool model, falling back to each window's own pace where the pool model
/// has no usage to convert from.
fn build(
    ids: &[AccountId],
    histories: &[AccountHistory],
    usage: &UsageGrid,
    now: DateTime<Utc>,
    drain_window_hours: f64,
) -> UsageForecast {
    let t = to_hours(now);
    let horizon = f64::from(HORIZON_HOURS);
    let pool = PoolModel::fit(histories, usage, t, PoolParams::default());
    let projected = pool.forecast(histories, t, horizon);
    let own = Forecaster::fit(histories, t, Params::default());
    let hourly = |points: &[(f64, f64)]| -> Vec<ForecastPoint> {
        points
            .iter()
            .step_by((1.0 / STEP_HOURS) as usize)
            .map(|&(t, value)| ForecastPoint {
                t: from_hours(t),
                value,
            })
            .collect()
    };

    let accounts = ids
        .iter()
        .zip(histories)
        .enumerate()
        .map(|(a, (id, history))| {
            let own_paths = own.forecast(history, t, horizon);
            let windows = history
                .windows
                .iter()
                .enumerate()
                .filter_map(|(w, window)| {
                    let last = window.until(t).last()?;
                    let converted = pool.convert[a][w].is_some();
                    let paths = if converted { &projected.accounts[a] } else { &own_paths };
                    let path = paths.iter().find(|p| p.kind == window.kind)?;
                    let reset = next_reset(window, last.reset_at, t);
                    Some(WindowForecast {
                        kind: window.kind.clone(),
                        used_percent: path.points[0].1,
                        reset_at: reset.map(from_hours),
                        used_at_reset: reset
                            .filter(|r| *r <= t + horizon)
                            .map(|r| value_at(&path.points, r - 1e-3)),
                        full_at: path.exhausted_at.map(from_hours),
                        history: recent(window, t),
                        points: hourly(&path.points),
                        source: if converted {
                            ForecastSource::Pool
                        } else {
                            ForecastSource::Own
                        },
                    })
                })
                .collect::<Vec<WindowForecast>>();
            let drain_hours = drain_hours(&pool, a, history, t);
            let weekly = windows
                .iter()
                .find(|w| w.kind == WindowKind::Weekly && w.used_percent < 100.0);
            let drain_from = weekly.and_then(|w| w.reset_at).map(|reset| {
                let hours = drain_window_hours.max(drain_hours.unwrap_or(0.0));
                reset - chrono::Duration::seconds((hours * 3600.0) as i64)
            });
            AccountForecast {
                account: id.clone(),
                share_now: pool.shares[a].short,
                share_typical: pool.shares[a].long,
                drain_hours,
                drain_from,
                windows,
            }
        })
        .collect();

    let now_hour = t.floor() as i64;
    UsageForecast {
        now,
        horizon_hours: HORIZON_HOURS,
        demand_history: (now_hour - HISTORY_HOURS..now_hour)
            .map(|h| ForecastPoint {
                t: from_hours(h as f64 + 0.5),
                value: usage.pool_at(h),
            })
            .collect(),
        demand: hourly(&projected.demand),
        unserved_from: projected.unserved.iter().find(|u| u.1 > 0.0).map(|u| from_hours(u.0)),
        accounts,
    }
}

/// Hours of taking every new thread the account needs to use the rest of its weekly
/// allowance, with margin: what is left divided by the weekly percent it would use
/// per hour at average pool demand, capped by what its five-hour window allows.
fn drain_hours(pool: &PoolModel, a: usize, history: &AccountHistory, now: f64) -> Option<f64> {
    let index = |kind: &WindowKind| history.windows.iter().position(|w| &w.kind == kind);
    let weekly = index(&WindowKind::Weekly)?;
    let k_weekly = pool.convert[a][weekly].filter(|k| *k > 0.0)?;
    let used = history.windows[weekly].used_at(now)?;
    let mut rate = pool.demand.long * k_weekly;
    if let Some(k_five) = index(&WindowKind::FiveHour)
        .and_then(|i| pool.convert[a][i])
        .filter(|k| *k > 0.0)
    {
        rate = rate.min(100.0 / 5.0 * FIVE_HOUR_USABLE * k_weekly / k_five);
    }
    (rate > 0.0 && used < 100.0).then(|| (100.0 - used) / rate * DRAIN_MARGIN)
}

/// The window's next reset after `now`, rolled forward by its length if the last
/// reading's reset has passed.
fn next_reset(window: &WindowHistory, reset: Option<f64>, now: f64) -> Option<f64> {
    next_reset_after(reset?, window.length_hours, now)
}

fn recent(window: &WindowHistory, now: f64) -> Vec<ForecastPoint> {
    (0..=HISTORY_HOURS)
        .rev()
        .filter_map(|ago| {
            let at = now - ago as f64;
            window.used_at(at).map(|value| ForecastPoint {
                t: from_hours(at),
                value,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sap_core::ids::NodeId;
    use sap_core::quota::{ObservationSource, QuotaObservation, QuotaWindow, WindowKind};

    /// An account whose weekly window rose half a point an hour for two days.
    fn history(start: f64, reset: f64) -> AccountHistory {
        let observations: Vec<_> = (0..=48)
            .map(|h| QuotaObservation {
                account: AccountId("claude:a".into()),
                node: NodeId("n".into()),
                seq: h,
                windows: vec![QuotaWindow {
                    kind: WindowKind::Weekly,
                    used_percent: 0.5 * h as f64,
                    reset_at: Some(from_hours(reset)),
                    window_minutes: Some(10080),
                    observed_at: from_hours(start + h as f64),
                    source: ObservationSource::Passive,
                }],
                absent: Vec::new(),
                plan: None,
                allowed: None,
            })
            .collect();
        AccountHistory::from_observations(&observations)
    }

    /// Runs against a copy of a real store: `SAP_FORECAST_DB=<copy of state.db>
    /// SAP_FORECAST_NODE=<its node> cargo test -p sap-server real_store -- --ignored --nocapture`.
    /// With `SAP_FORECAST_OUT=<file>` it also writes the response JSON there.
    #[test]
    #[ignore]
    fn real_store() {
        let path = std::env::var("SAP_FORECAST_DB").unwrap();
        let node = NodeId(std::env::var("SAP_FORECAST_NODE").unwrap());
        let store = Store::open(path, node, sap_store::Limits::default()).unwrap();
        let mut cache = Cache::default();
        let started = Instant::now();
        let first = cache.compute(&store, Utc::now(), 36.0).unwrap();
        let cold = started.elapsed();
        let started = Instant::now();
        cache.compute(&store, Utc::now(), 36.0).unwrap();
        println!("cold {cold:?}, warm {:?}", started.elapsed());
        if let Ok(out) = std::env::var("SAP_FORECAST_OUT") {
            std::fs::write(out, serde_json::to_string(&first).unwrap()).unwrap();
        }
        for a in &first.accounts {
            for w in &a.windows {
                println!(
                    "{} {:?} {:?} now {:.0} at reset {:?} full {:?} share {:.2}->{:.2}",
                    a.account,
                    w.kind,
                    w.source,
                    w.used_percent,
                    w.used_at_reset.map(|v| v.round()),
                    w.full_at,
                    a.share_now,
                    a.share_typical
                );
            }
        }
    }

    #[test]
    fn uses_the_pool_where_usage_is_known_and_the_window_pace_elsewhere() {
        let start = 490_000.0;
        let now = start + 48.0;
        let histories = vec![history(start, now + 24.0), history(start, now + 24.0)];
        // Only the first account has usage: 5 units an hour, so 0.1 points per unit.
        let usage: Vec<Usage> = (0..48)
            .map(|h| Usage {
                at: start + h as f64 + 0.5,
                amount: 5.0,
            })
            .collect();
        let grid = UsageGrid::new(&[usage, Vec::new()], &[]);
        let ids = [AccountId("claude:a".into()), AccountId("claude:b".into())];
        let forecast = build(&ids, &histories, &grid, from_hours(now), 36.0);

        let a = &forecast.accounts[0].windows[0];
        let b = &forecast.accounts[1].windows[0];
        assert_eq!(a.source, ForecastSource::Pool);
        assert_eq!(b.source, ForecastSource::Own);
        assert_eq!(forecast.accounts[0].share_now, 1.0);
        // Both keep rising about half a point an hour until the reset a day away.
        for w in [a, b] {
            let at_reset = w.used_at_reset.unwrap();
            assert!((at_reset - 36.0).abs() < 1.5, "{:?} reached {at_reset}", w.source);
            assert_eq!(w.reset_at, Some(from_hours(now + 24.0)));
        }
        assert_eq!(a.points.len(), 169);
        // A uses 0.5 points an hour taking all demand, so the 76 points left take
        // 152 hours, 228 with margin. B has no usage to convert from.
        let drain = forecast.accounts[0].drain_hours.unwrap();
        assert!((drain - 228.0).abs() < 10.0, "drain {drain}");
        assert_eq!(forecast.accounts[1].drain_hours, None);
        assert_eq!(forecast.accounts[1].drain_from, Some(from_hours(now + 24.0 - 36.0)));
        assert_eq!(forecast.demand_history.len(), 72);
        assert_eq!(forecast.unserved_from, None);
    }
}
