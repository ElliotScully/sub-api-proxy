//! Which tier serves Claude, and whether the lend tier may take another request.
//! Time is passed in so tests can drive parking, refusal and the rate window.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use http::StatusCode;
use sap_core::{DateTime, Utc};
use serde::Serialize;

const WINDOW: Duration = Duration::from_secs(60);
/// A 429 from the edge without `retry-after` parks the tier this long.
const DEFAULT_PARK: Duration = Duration::from_secs(60);
/// A refused token or Access key is not retried for this long, so a revoked token
/// does not cost a doomed round trip on every request.
const REFUSAL_HOLD: Duration = Duration::from_secs(600);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Tier {
    Local,
    AndyLend,
}

/// A change of serving tier, for the log line and the notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Switch {
    ToLend,
    BackToLocal,
}

/// Why the lend tier is not tried right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    /// The edge said the pool is fully parked; its `retry-after` has not passed.
    Parked(Duration),
    /// The edge refused the token or Access key.
    Refused(Duration),
    /// The per-minute budget is spent.
    Throttled(Duration),
}

/// What to do with the edge's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The client gets the edge's response.
    Serve(Option<Switch>),
    /// The client gets the local exhaustion answer instead.
    Decline,
}

pub struct Tiers {
    limit: usize,
    serving: Tier,
    since: DateTime<Utc>,
    parked_until: Option<Instant>,
    refused_until: Option<Instant>,
    sent: VecDeque<Instant>,
    served: u64,
}

#[derive(Serialize)]
pub struct TierStatus {
    pub serving: Tier,
    pub since: DateTime<Utc>,
    pub lend_parked_for_secs: Option<u64>,
    pub lend_refused_for_secs: Option<u64>,
    pub lend_requests_last_minute: usize,
    pub lend_requests_per_minute_limit: usize,
    pub lend_served: u64,
}

fn remaining(until: Option<Instant>, now: Instant) -> Option<Duration> {
    until
        .and_then(|until| until.checked_duration_since(now))
        .filter(|d| !d.is_zero())
}

impl Tiers {
    pub fn new(limit: u32) -> Self {
        Self {
            limit: limit as usize,
            serving: Tier::Local,
            since: Utc::now(),
            parked_until: None,
            refused_until: None,
            sent: VecDeque::new(),
            served: 0,
        }
    }

    pub fn serving(&self) -> Tier {
        self.serving
    }

    fn switch(&mut self, to: Tier) -> Option<Switch> {
        if self.serving == to {
            return None;
        }
        self.serving = to;
        self.since = Utc::now();
        Some(match to {
            Tier::Local => Switch::BackToLocal,
            Tier::AndyLend => Switch::ToLend,
        })
    }

    /// A local server answered a Claude request without exhaustion.
    pub fn local_served(&mut self) -> Option<Switch> {
        self.switch(Tier::Local)
    }

    /// Admits one request to the edge and counts it against the minute's budget,
    /// or says why not.
    pub fn admit(&mut self, now: Instant) -> Result<(), Hold> {
        if let Some(left) = remaining(self.refused_until, now) {
            return Err(Hold::Refused(left));
        }
        if let Some(left) = remaining(self.parked_until, now) {
            return Err(Hold::Parked(left));
        }
        while self.sent.front().is_some_and(|&at| now.duration_since(at) >= WINDOW) {
            self.sent.pop_front();
        }
        if self.sent.len() >= self.limit {
            let oldest = self.sent[0];
            return Err(Hold::Throttled(WINDOW - now.duration_since(oldest)));
        }
        self.sent.push_back(now);
        Ok(())
    }

    /// Records the edge's answer to an admitted request.
    pub fn answered(&mut self, now: Instant, status: StatusCode, retry_after: Option<Duration>) -> Verdict {
        match status.as_u16() {
            200..=299 => {
                self.served += 1;
                self.parked_until = None;
                Verdict::Serve(self.switch(Tier::AndyLend))
            }
            429 => {
                self.parked_until = Some(now + retry_after.unwrap_or(DEFAULT_PARK));
                Verdict::Decline
            }
            401 | 403 => {
                self.refused_until = Some(now + REFUSAL_HOLD);
                Verdict::Decline
            }
            // The request's own answer, such as a 400 for a malformed body or a 413.
            400..=499 if !matches!(status.as_u16(), 404 | 405) => Verdict::Serve(None),
            // A wrong edge path (404, 405), an Access login redirect, or the edge failing.
            _ => Verdict::Decline,
        }
    }

    /// New credentials may fix a refusal, so try them right away.
    pub fn clear_refusal(&mut self) {
        self.refused_until = None;
    }

    pub fn status(&self, now: Instant) -> TierStatus {
        let recent = self.sent.iter().filter(|&&at| now.duration_since(at) < WINDOW).count();
        TierStatus {
            serving: self.serving,
            since: self.since,
            lend_parked_for_secs: remaining(self.parked_until, now).map(|d| d.as_secs().max(1)),
            lend_refused_for_secs: remaining(self.refused_until, now).map(|d| d.as_secs().max(1)),
            lend_requests_last_minute: recent,
            lend_requests_per_minute_limit: self.limit,
            lend_served: self.served,
        }
    }
}

/// `retry-after` in seconds; HTTP dates are not sent by the edge or Anthropic.
pub fn retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let seconds: f64 = headers
        .get(http::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (seconds.is_finite() && seconds >= 0.0).then(|| Duration::from_secs_f64(seconds.min(86_400.0)))
}

/// A local answer meaning no local account can serve the request: a 429 (the SAP
/// server's own "no eligible account", or Anthropic's passed through), or any error
/// Anthropic marks with `anthropic-ratelimit-unified-status: rejected`.
pub fn is_exhausted(status: StatusCode, headers: &http::HeaderMap) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS
        || (!status.is_success()
            && headers
                .get("anthropic-ratelimit-unified-status")
                .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"rejected")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OK: StatusCode = StatusCode::OK;

    #[test]
    fn exhaustion_signals() {
        let mut headers = http::HeaderMap::new();
        assert!(is_exhausted(StatusCode::TOO_MANY_REQUESTS, &headers));
        assert!(!is_exhausted(StatusCode::BAD_REQUEST, &headers));
        assert!(!is_exhausted(StatusCode::SERVICE_UNAVAILABLE, &headers));
        headers.insert("anthropic-ratelimit-unified-status", "rejected".parse().unwrap());
        assert!(is_exhausted(StatusCode::FORBIDDEN, &headers));
        assert!(!is_exhausted(OK, &headers), "a success is never exhaustion");
        headers.insert("anthropic-ratelimit-unified-status", "allowed".parse().unwrap());
        assert!(!is_exhausted(StatusCode::FORBIDDEN, &headers));
    }

    #[test]
    fn switches_to_lend_and_back_once_each() {
        let mut tiers = Tiers::new(10);
        let now = Instant::now();
        assert_eq!(tiers.local_served(), None, "already local");
        tiers.admit(now).unwrap();
        assert_eq!(tiers.answered(now, OK, None), Verdict::Serve(Some(Switch::ToLend)));
        tiers.admit(now).unwrap();
        assert_eq!(tiers.answered(now, OK, None), Verdict::Serve(None));
        assert_eq!(tiers.serving(), Tier::AndyLend);
        assert_eq!(tiers.local_served(), Some(Switch::BackToLocal));
        assert_eq!(tiers.local_served(), None);
        assert_eq!(tiers.serving(), Tier::Local);
        assert_eq!(tiers.status(now).lend_served, 2);
    }

    #[test]
    fn parked_pool_holds_until_retry_after() {
        let mut tiers = Tiers::new(10);
        let now = Instant::now();
        tiers.admit(now).unwrap();
        let verdict = tiers.answered(now, StatusCode::TOO_MANY_REQUESTS, Some(Duration::from_secs(30)));
        assert_eq!(verdict, Verdict::Decline);
        assert_eq!(tiers.serving(), Tier::Local, "a parked pool never served");
        assert_eq!(
            tiers.admit(now + Duration::from_secs(10)),
            Err(Hold::Parked(Duration::from_secs(20)))
        );
        assert_eq!(
            tiers.status(now + Duration::from_secs(10)).lend_parked_for_secs,
            Some(20)
        );
        tiers.admit(now + Duration::from_secs(30)).unwrap();
        // Without retry-after the default park applies.
        tiers.answered(now + Duration::from_secs(30), StatusCode::TOO_MANY_REQUESTS, None);
        assert!(matches!(
            tiers.admit(now + Duration::from_secs(89)),
            Err(Hold::Parked(_))
        ));
        tiers.admit(now + Duration::from_secs(90)).unwrap();
    }

    #[test]
    fn refusal_holds_until_cleared_or_expired() {
        let mut tiers = Tiers::new(10);
        let now = Instant::now();
        tiers.admit(now).unwrap();
        assert_eq!(tiers.answered(now, StatusCode::FORBIDDEN, None), Verdict::Decline);
        assert!(matches!(
            tiers.admit(now + Duration::from_secs(1)),
            Err(Hold::Refused(_))
        ));
        tiers.clear_refusal();
        tiers.admit(now + Duration::from_secs(1)).unwrap();
        tiers.answered(now, StatusCode::UNAUTHORIZED, None);
        assert!(matches!(
            tiers.admit(now + Duration::from_secs(599)),
            Err(Hold::Refused(_))
        ));
        tiers.admit(now + REFUSAL_HOLD).unwrap();
    }

    #[test]
    fn edge_errors_decline_and_request_errors_pass_through() {
        let mut tiers = Tiers::new(10);
        let now = Instant::now();
        for status in [302, 404, 405, 500, 502, 529] {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(tiers.answered(now, status, None), Verdict::Decline);
        }
        for status in [400, 413] {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(tiers.answered(now, status, None), Verdict::Serve(None));
        }
        assert_eq!(tiers.serving(), Tier::Local);
        tiers.admit(now).unwrap();
    }

    #[test]
    fn rolling_minute_budget() {
        let mut tiers = Tiers::new(3);
        let start = Instant::now();
        for second in 0..3 {
            tiers.admit(start + Duration::from_secs(second)).unwrap();
        }
        assert_eq!(
            tiers.admit(start + Duration::from_secs(20)),
            Err(Hold::Throttled(Duration::from_secs(40)))
        );
        assert_eq!(
            tiers.status(start + Duration::from_secs(20)).lend_requests_last_minute,
            3
        );
        // The first request leaves the window after 60 seconds, freeing one slot.
        tiers.admit(start + Duration::from_secs(60)).unwrap();
        assert!(matches!(
            tiers.admit(start + Duration::from_secs(60)),
            Err(Hold::Throttled(_))
        ));
    }

    #[test]
    fn retry_after_seconds() {
        let mut headers = http::HeaderMap::new();
        assert_eq!(retry_after(&headers), None);
        headers.insert("retry-after", "17".parse().unwrap());
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(17)));
        headers.insert("retry-after", "Wed, 21 Oct 2026 07:28:00 GMT".parse().unwrap());
        assert_eq!(retry_after(&headers), None);
    }
}
