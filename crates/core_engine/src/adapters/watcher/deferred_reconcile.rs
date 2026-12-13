//! Coalesces the catch-up reconciliations that directory watch changes request.
//!
//! # Decision: defer the catch-up until the event stream goes quiet
//!
//! Installing a watch on a new directory, or dropping one on a removed
//! directory, needs a reconciliation: files may have changed there while no
//! watch covered them. A reconciliation walks the whole workspace, so running
//! one per directory event costs O(directories × files) during a burst, e.g.
//! a build that creates thousands of output directories under the root.
//!
//! The worker therefore only records the request and reconciles once no event
//! arrived for [`QUIET_PERIOD`]. A reconciliation is authoritative for the
//! whole workspace, so one run covers every request recorded before it.
//!
//! # Trade-off
//!
//! Files inside a new directory that no event reported become visible up to
//! [`QUIET_PERIOD`] later. A stream that never goes quiet still reconciles at
//! least every [`MAX_DELAY`], so that staleness stays bounded. Barriers and
//! explicit catch-ups flush a pending request first, so callers that wait on
//! them keep observing a reconciled index.
#![forbid(unsafe_code)]

use std::time::{Duration, Instant};

/// How long the event stream must stay idle before a pending catch-up runs.
pub(super) const QUIET_PERIOD: Duration = Duration::from_millis(100);

/// Upper bound on how long a busy event stream can postpone a catch-up.
pub(super) const MAX_DELAY: Duration = Duration::from_secs(2);

#[derive(Debug, Default)]
pub(super) struct DeferredReconcile {
    requested_at: Option<Instant>,
}

impl DeferredReconcile {
    /// Record a request; the oldest pending request sets the deadline.
    /// Returns whether it started a new pending run rather than joining one.
    pub(super) fn request(&mut self, now: Instant) -> bool {
        let starts_run = self.requested_at.is_none();
        self.requested_at.get_or_insert(now);
        starts_run
    }

    /// How long the worker may block on the next event before reconciling,
    /// or `None` when no catch-up is pending.
    pub(super) fn wait_budget(&self, now: Instant) -> Option<Duration> {
        let requested_at = self.requested_at?;
        let remaining = MAX_DELAY.saturating_sub(now.saturating_duration_since(requested_at));
        Some(QUIET_PERIOD.min(remaining))
    }

    /// Whether a busy event stream has postponed the catch-up for too long.
    pub(super) fn is_overdue(&self, now: Instant) -> bool {
        self.requested_at
            .is_some_and(|requested_at| now.saturating_duration_since(requested_at) >= MAX_DELAY)
    }

    /// Clear the pending request, returning whether there was one.
    pub(super) fn take(&mut self) -> bool {
        self.requested_at.take().is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_pending_means_no_wait_budget_and_nothing_to_take() {
        let mut deferred = DeferredReconcile::default();
        let now = Instant::now();
        assert_eq!(deferred.wait_budget(now), None);
        assert!(!deferred.is_overdue(now + MAX_DELAY));
        assert!(!deferred.take());
    }

    #[test]
    fn a_fresh_request_waits_for_the_quiet_period() {
        let mut deferred = DeferredReconcile::default();
        let now = Instant::now();
        deferred.request(now);
        assert_eq!(deferred.wait_budget(now), Some(QUIET_PERIOD));
        assert!(!deferred.is_overdue(now));
    }

    #[test]
    fn repeated_requests_coalesce_and_keep_the_first_deadline() {
        let mut deferred = DeferredReconcile::default();
        let start = Instant::now();
        assert!(deferred.request(start));
        assert!(!deferred.request(start + MAX_DELAY / 2));
        assert!(!deferred.request(start + MAX_DELAY - Duration::from_millis(1)));

        assert!(deferred.is_overdue(start + MAX_DELAY));
        assert!(deferred.take());
        assert!(!deferred.take(), "one run covers every coalesced request");
        assert!(
            deferred.request(start + MAX_DELAY),
            "a request after a run starts a new one"
        );
    }

    #[test]
    fn the_wait_budget_shrinks_to_the_max_delay_deadline() {
        let mut deferred = DeferredReconcile::default();
        let start = Instant::now();
        deferred.request(start);
        let near_deadline = start + MAX_DELAY - Duration::from_millis(30);
        assert_eq!(
            deferred.wait_budget(near_deadline),
            Some(Duration::from_millis(30))
        );
        assert_eq!(
            deferred.wait_budget(start + MAX_DELAY * 2),
            Some(Duration::ZERO)
        );
    }
}
