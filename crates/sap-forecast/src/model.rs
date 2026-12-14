//! The forecasting model: a time-of-day profile shared by every account, times a
//! recency-weighted rate per account and window, run forward through the window's
//! resets.
//!
//! The profile is learned from all accounts together because they serve the same
//! people. A rate is the deseasonalized, exponentially weighted consumption of one
//! window: `sum(w_i * c_i) / sum(w_i * m(h_i))`, where `c_i` is the percent used in
//! hour `i`, `m` the profile and `w_i` halves every half-life.
//!
//! Each window gets a short-memory and a long-memory rate. The router moves traffic
//! between accounts, so an account busy now is often idle in a few hours: the
//! projection starts at the short rate and decays toward the long one.

use sap_core::quota::WindowKind;

use crate::history::{AccountHistory, WindowHistory};

/// How far back the rate and the profile look.
pub(crate) const LOOKBACK_HOURS: usize = 14 * 24;
/// Simulation step.
/// Spacing of projected points.
pub const STEP_HOURS: f64 = 0.25;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Params {
    /// Half-life of the rate that describes the account right now.
    pub short_half_life_hours: f64,
    /// Half-life of the account's typical rate.
    pub long_half_life_hours: f64,
    /// Time constant of the move from the short rate to the long one.
    pub decay_hours: f64,
    /// Pseudo-hours of flat usage mixed into each hour of the day. Higher values trust
    /// the learned profile less; `f64::INFINITY` disables it.
    pub profile_prior_hours: f64,
}

impl Default for Params {
    /// Chosen by `backtest::tune` on the first three days of real data, which were too
    /// few for a daily profile to beat a flat one.
    fn default() -> Self {
        Self {
            short_half_life_hours: 1.0,
            long_half_life_hours: 96.0,
            decay_hours: 24.0,
            profile_prior_hours: f64::INFINITY,
        }
    }
}

/// Relative usage per UTC hour of the day; averages 1.
#[derive(Debug, Clone, PartialEq)]
pub struct DailyProfile(pub [f64; 24]);

impl DailyProfile {
    pub fn flat() -> Self {
        Self([1.0; 24])
    }

    /// Learns the profile from every window of the given kind, using data up to `now`.
    pub fn fit(accounts: &[AccountHistory], kind: &WindowKind, now: f64, prior_hours: f64) -> Self {
        if !prior_hours.is_finite() {
            return Self::flat();
        }
        let mut used = [0.0; 24];
        let mut hours = [0.0; 24];
        for window in accounts.iter().filter_map(|a| a.window(kind)) {
            for (i, bin) in window.hourly_consumption(now, LOOKBACK_HOURS).into_iter().enumerate() {
                if let Some(c) = bin {
                    let h = hour_of_day(now - i as f64 - 0.5);
                    used[h] += c;
                    hours[h] += 1.0;
                }
            }
        }
        let mean = used.iter().sum::<f64>() / hours.iter().sum::<f64>().max(1.0);
        if mean <= 0.0 {
            return Self::flat();
        }
        let mut m = [1.0; 24];
        for h in 0..24 {
            m[h] = (used[h] + prior_hours * mean) / ((hours[h] + prior_hours) * mean);
        }
        let avg = m.iter().sum::<f64>() / 24.0;
        Self(m.map(|v| v / avg))
    }

    pub fn at(&self, t: f64) -> f64 {
        self.0[hour_of_day(t)]
    }
}

pub(crate) fn hour_of_day(t: f64) -> usize {
    (t.floor() as i64).rem_euclid(24) as usize
}

/// Deseasonalized percent per hour for one window at `now`.
pub fn rate(window: &WindowHistory, profile: &DailyProfile, now: f64, half_life_hours: f64) -> f64 {
    let (mut used, mut expected) = (0.0, 0.0);
    for (i, bin) in window.hourly_consumption(now, LOOKBACK_HOURS).into_iter().enumerate() {
        if let Some(c) = bin {
            let mid = now - i as f64 - 0.5;
            let w = 0.5f64.powf((i as f64 + 0.5) / half_life_hours);
            used += w * c;
            expected += w * profile.at(mid);
        }
    }
    if expected > 0.0 { used / expected } else { 0.0 }
}

/// A window's projected rate in percent per hour at the profile average.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rate {
    pub short: f64,
    pub long: f64,
    pub decay_hours: f64,
}

impl Rate {
    pub fn constant(rate: f64) -> Self {
        Self {
            short: rate,
            long: rate,
            decay_hours: 1.0,
        }
    }

    /// The rate `hours` after the forecast starts.
    pub fn at(&self, hours: f64) -> f64 {
        self.long + (self.short - self.long) * (-hours / self.decay_hours).exp()
    }
}

/// A window's projected path, one point per step.
#[derive(Debug, Clone)]
pub struct WindowPath {
    pub kind: WindowKind,
    pub rate: Rate,
    /// `(hours, used percent)`, starting at `now`.
    pub points: Vec<(f64, f64)>,
    /// When the window is projected to reach 100%.
    pub exhausted_at: Option<f64>,
}

struct Running {
    used: f64,
    reset_at: Option<f64>,
    length: Option<f64>,
}

impl Running {
    fn roll(&mut self, t: f64) {
        if let Some(reset) = self.reset_at.filter(|r| *r <= t) {
            self.used = 0.0;
            self.reset_at = crate::history::next_reset_after(reset, self.length, t);
        }
    }
}

/// One account's windows being run forward. Windows are coupled: while any window is
/// full the account cannot be used, so none advance.
pub(crate) struct AccountRun {
    states: Vec<Running>,
    pub(crate) paths: Vec<WindowPath>,
}

impl AccountRun {
    /// Starts from each window's last reading at or before `now`, rolled through any
    /// reset that has passed.
    pub(crate) fn start(account: &AccountHistory, now: f64, rate_of: impl Fn(&WindowHistory) -> Rate) -> Self {
        let mut states = Vec::new();
        let mut paths = Vec::new();
        for window in &account.windows {
            let Some(last) = window.until(now).last() else { continue };
            let mut state = Running {
                used: last.used,
                reset_at: last.reset_at,
                length: window.length_hours,
            };
            state.roll(now);
            paths.push(WindowPath {
                kind: window.kind.clone(),
                rate: rate_of(window),
                points: vec![(now, state.used)],
                exhausted_at: None,
            });
            states.push(state);
        }
        Self { states, paths }
    }

    pub(crate) fn blocked(&self) -> bool {
        self.states.iter().any(|s| s.used >= 100.0)
    }

    /// Adds `add(window index)` percent to every window unless the account is blocked,
    /// then applies resets up to `next` and records the point.
    pub(crate) fn step(&mut self, next: f64, add: impl Fn(usize) -> f64) {
        let blocked = self.blocked();
        for (i, (state, path)) in self.states.iter_mut().zip(&mut self.paths).enumerate() {
            if !blocked {
                state.used = (state.used + add(i)).min(100.0);
            }
            if state.used >= 100.0 && path.exhausted_at.is_none() {
                path.exhausted_at = Some(next);
            }
            state.roll(next);
            path.points.push((next, state.used));
        }
    }
}

/// Projects every window of `account` for `horizon_hours` from `now`, each at its own
/// rate shaped by the daily profile.
pub fn project(
    account: &AccountHistory,
    profile: &DailyProfile,
    now: f64,
    horizon_hours: f64,
    rate_of: impl Fn(&WindowHistory) -> Rate,
) -> Vec<WindowPath> {
    let mut run = AccountRun::start(account, now, rate_of);
    for step in 0..steps(horizon_hours) {
        let t = now + step as f64 * STEP_HOURS;
        let demand = profile.at(t + STEP_HOURS / 2.0) * STEP_HOURS;
        let rates: Vec<f64> = run.paths.iter().map(|p| p.rate.at(t - now)).collect();
        run.step(t + STEP_HOURS, |i| rates[i] * demand);
    }
    run.paths
}

pub(crate) fn steps(horizon_hours: f64) -> usize {
    (horizon_hours / STEP_HOURS).ceil() as usize
}

/// Fits on data up to `now` and projects every account.
pub struct Forecaster {
    pub params: Params,
    pub profile: DailyProfile,
}

impl Forecaster {
    /// Learns the shared profile from the weekly windows, which see every request.
    pub fn fit(accounts: &[AccountHistory], now: f64, params: Params) -> Self {
        let profile = DailyProfile::fit(accounts, &WindowKind::Weekly, now, params.profile_prior_hours);
        Self { params, profile }
    }

    pub fn forecast(&self, account: &AccountHistory, now: f64, horizon_hours: f64) -> Vec<WindowPath> {
        let p = self.params;
        project(account, &self.profile, now, horizon_hours, |w| Rate {
            short: rate(w, &self.profile, now, p.short_half_life_hours),
            long: rate(w, &self.profile, now, p.long_half_life_hours),
            decay_hours: p.decay_hours,
        })
    }
}
