//! Turns quota observations into per-window samples and hourly consumption.
//!
//! Times are hours since the Unix epoch as `f64`, which keeps the model arithmetic
//! simple and fast.

use sap_core::quota::{QuotaObservation, WindowKind};
use sap_core::{DateTime, Utc};

pub fn to_hours(at: DateTime<Utc>) -> f64 {
    at.timestamp_millis() as f64 / 3_600_000.0
}

pub fn from_hours(hours: f64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis((hours * 3_600_000.0).round() as i64).unwrap_or_default()
}

/// The first reset after `t`: `reset` itself if it is still ahead, otherwise rolled
/// forward by whole window lengths. `None` once `reset` has passed and the window has
/// no positive length to roll by.
pub fn next_reset_after(reset: f64, length_hours: Option<f64>, t: f64) -> Option<f64> {
    if reset > t {
        return Some(reset);
    }
    let length = length_hours.filter(|l| l.is_finite() && *l > 0.0)?;
    // Computed rather than stepped, so a stale reset or a short window costs nothing.
    let next = reset + (((t - reset) / length).floor() + 1.0) * length;
    Some(if next > t { next } else { next + length })
}

/// One reading of a window.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub at: f64,
    /// 0 to 100.
    pub used: f64,
    pub reset_at: Option<f64>,
}

/// Every reading of one window kind of one account, oldest first.
#[derive(Debug, Clone)]
pub struct WindowHistory {
    pub kind: WindowKind,
    pub length_hours: Option<f64>,
    pub samples: Vec<Sample>,
}

/// An account's windows. Build it once and reuse it for every forecast origin.
#[derive(Debug, Clone)]
pub struct AccountHistory {
    pub windows: Vec<WindowHistory>,
}

impl AccountHistory {
    pub fn from_observations(observations: &[QuotaObservation]) -> Self {
        let mut windows: Vec<WindowHistory> = Vec::new();
        for observation in observations {
            // Zero-length windows are plans reporting a window they lack; older
            // readings stored them before ingest dropped them.
            for w in observation.windows.iter().filter(|w| w.window_minutes != Some(0)) {
                let sample = Sample {
                    at: to_hours(w.observed_at),
                    used: w.used_percent.clamp(0.0, 100.0),
                    reset_at: w.reset_at.map(to_hours),
                };
                let length_hours = w.window_minutes.map(|m| f64::from(m) / 60.0).or(match w.kind {
                    WindowKind::FiveHour => Some(5.0),
                    WindowKind::Weekly => Some(168.0),
                    WindowKind::Other(_) => None,
                });
                match windows.iter_mut().find(|h| h.kind == w.kind) {
                    Some(h) => h.samples.push(sample),
                    None => windows.push(WindowHistory {
                        kind: w.kind.clone(),
                        length_hours,
                        samples: vec![sample],
                    }),
                }
            }
        }
        for h in &mut windows {
            h.samples.sort_by(|a, b| a.at.total_cmp(&b.at));
            h.samples.dedup_by(|later, earlier| later.at == earlier.at);
        }
        Self { windows }
    }

    pub fn window(&self, kind: &WindowKind) -> Option<&WindowHistory> {
        self.windows.iter().find(|w| &w.kind == kind)
    }
}

impl WindowHistory {
    /// Samples taken at or before `now`.
    pub fn until(&self, now: f64) -> &[Sample] {
        &self.samples[..self.samples.partition_point(|s| s.at <= now)]
    }

    /// The window's reading at `t`, rolled forward to zero if its reset has passed.
    /// `None` before the first sample.
    pub fn used_at(&self, t: f64) -> Option<f64> {
        let last = self.until(t).last()?;
        Some(match last.reset_at {
            Some(reset) if reset <= t => 0.0,
            _ => last.used,
        })
    }

    /// Percent consumed per hour for the `n` hours ending at `now`: index 0 is the hour
    /// just before `now`. Hours before the first sample are `None`, since nothing is
    /// known about them.
    pub fn hourly_consumption(&self, now: f64, n: usize) -> Vec<Option<f64>> {
        let samples = self.until(now);
        let mut bins = vec![None; n];
        let Some(first) = samples.first() else { return bins };
        for (i, bin) in bins.iter_mut().enumerate() {
            if now - i as f64 > first.at {
                *bin = Some(0.0);
            }
        }
        // Usage only rises within a window, but probe and passive readings of the same
        // moment can differ by a point. Counting rises above the highest reading so far
        // keeps that jitter from being counted again and again.
        let mut high = first.used;
        for pair in samples.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            let delta = if is_reset(a, b) {
                high = b.used;
                b.used
            } else {
                let rise = (b.used - high).max(0.0);
                high = high.max(b.used);
                rise
            };
            if delta <= 0.0 {
                continue;
            }
            // Quota readings arrive with traffic, so a rise after a quiet gap happened
            // just before the later reading. Spread it over at most the last hour.
            let start = a.at.max(b.at - 1.0);
            spread(&mut bins, now, start, b.at, delta);
        }
        bins
    }
}

/// Drops of this many points or fewer are reading jitter, not a reset.
const JITTER_POINTS: f64 = 5.0;

/// Whether the window restarted between two consecutive readings: its reset time
/// moved forward, or usage fell by more than reading jitter.
fn is_reset(a: &Sample, b: &Sample) -> bool {
    let rolled = matches!((a.reset_at, b.reset_at), (Some(ra), Some(rb)) if rb > ra + 0.5);
    rolled || b.used < a.used - JITTER_POINTS
}

fn spread(bins: &mut [Option<f64>], now: f64, start: f64, end: f64, amount: f64) {
    let span = (end - start).max(1e-9);
    let first = ((now - end).max(0.0)) as usize;
    let last = ((now - start).max(0.0)) as usize;
    for i in first..=last.min(bins.len().saturating_sub(1)) {
        let (lo, hi) = (now - (i as f64 + 1.0), now - i as f64);
        let overlap = (hi.min(end) - lo.max(start)).max(0.0);
        if overlap > 0.0 {
            let bin = bins[i].get_or_insert(0.0);
            *bin += amount * overlap / span;
        }
    }
}
