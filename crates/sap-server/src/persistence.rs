use crate::node::Node;
use sap_core::{DateTime, Utc, ids::AccountId};
use std::collections::BTreeMap;

impl Node {
    pub(crate) fn record_success(&self, account: &AccountId) -> anyhow::Result<()> {
        let now = Utc::now();
        let bucket = DateTime::from_timestamp(now.timestamp().div_euclid(900) * 900, 0).unwrap_or(now);
        self.store.add_usage(
            account,
            bucket,
            sap_core::thread::ThreadUsage {
                requests: 1,
                ..Default::default()
            },
        )?;
        Ok(())
    }
    pub(crate) fn record_failure(&self, account: &AccountId) -> anyhow::Result<()> {
        let key = format!("failed-requests:{}:{account}", self.config.node);
        let mut buckets: BTreeMap<DateTime<Utc>, u64> = self
            .store
            .get_setting(&key)?
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let now = Utc::now();
        let bucket = DateTime::from_timestamp(now.timestamp().div_euclid(900) * 900, 0).unwrap_or(now);
        buckets.retain(|start, _| *start >= now - chrono::Duration::hours(3));
        let count = buckets.entry(bucket).or_default();
        *count = count.saturating_add(1);
        // A bounded three-hour map per node/account avoids cross-node counter overwrites.
        self.store.set_setting(&key, serde_json::to_value(buckets)?)?;
        Ok(())
    }
    pub(crate) fn failure_buckets(&self, account: &AccountId) -> BTreeMap<DateTime<Utc>, u64> {
        let mut totals = BTreeMap::<_, u64>::new();
        for node in std::iter::once(&self.config.node).chain(self.config.peers.iter().map(|p| &p.id)) {
            let buckets: BTreeMap<DateTime<Utc>, u64> = self
                .store
                .get_setting(&format!("failed-requests:{node}:{account}"))
                .ok()
                .flatten()
                .and_then(|value| serde_json::from_value(value).ok())
                .unwrap_or_default();
            for (start, count) in buckets {
                if start >= Utc::now() - chrono::Duration::hours(3) {
                    let total = totals.entry(start).or_default();
                    *total = total.saturating_add(count);
                }
            }
        }
        totals
    }
}

/// A full pass rereads every thread. It runs at startup, after deletions, when the
/// log was pruned past the cursor, and this often regardless, to settle anything an
/// incremental pass cannot see, such as registry evictions.
const FULL_RECONCILE: std::time::Duration = std::time::Duration::from_secs(600);

/// How far the registry reflects the store's threads.
pub(crate) struct Reconciled {
    through: sap_core::sync::SyncCursor,
    full_at: std::time::Instant,
}

impl Node {
    /// Brings the registry up to date with the store, which peers' synced threads,
    /// assignments and deletions reach first. Runs every second and on every change,
    /// so it reads only the threads written since the last pass.
    pub(crate) fn reconcile(&self) -> anyhow::Result<()> {
        let mut reconciled = self
            .reconciled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let incremental = match reconciled.as_ref() {
            Some(r) if r.full_at.elapsed() < FULL_RECONCILE => self
                .store
                .thread_changes(&r.through)?
                .filter(|changes| changes.deleted == 0),
            _ => None,
        };
        match incremental {
            Some(changes) => {
                let mut state = self.lock();
                Self::note_moves(&mut state, &changes.threads);
                state.registry.import(changes.threads);
                if let Some(r) = reconciled.as_mut() {
                    r.through = changes.through;
                }
            }
            None => {
                let (through, records) = self.store.threads_at()?;
                self.reconcile_all(records);
                *reconciled = Some(Reconciled {
                    through,
                    full_at: std::time::Instant::now(),
                });
            }
        }
        drop(reconciled);
        self.merge_peer_account_state()
    }

    /// Applies assignments from stored records, marking threads whose account moved
    /// so their next request resends context.
    fn note_moves(state: &mut crate::node::State, records: &[sap_core::thread::ThreadRecord]) {
        for record in records {
            if let Some(assignment) = &record.assignment {
                let moved = state
                    .registry
                    .get(&record.key)
                    .and_then(|r| r.assignment.as_ref())
                    .is_some_and(|a| a.account != assignment.account);
                if moved {
                    state.resend.insert(record.key.clone());
                }
                state.registry.assign(&record.key, assignment.clone());
            }
        }
    }

    fn reconcile_all(&self, records: Vec<sap_core::thread::ThreadRecord>) {
        use std::collections::BTreeSet;
        let mut state = self.lock();
        Self::note_moves(&mut state, &records);
        let stored: BTreeSet<_> = records.iter().map(|r| r.key.clone()).collect();
        let local = state.registry.export();
        if local.iter().any(|r| r.open_streams == 0 && !stored.contains(&r.key)) {
            // Rebuild only for tombstones/retention; preserve live usage and in-flight guards.
            let kept: Vec<_> = local
                .into_iter()
                .filter(|r| r.open_streams > 0 || stored.contains(&r.key))
                .collect();
            let mut registry = sap_threads::Registry::new(self.config.registry_max);
            registry.import(kept.clone());
            for record in kept {
                for _ in 0..record.open_streams {
                    registry.stream_opened(&record.key);
                }
            }
            state.registry = registry;
        }
        state.registry.import(records);
        let retained: BTreeSet<_> = state.registry.export().into_iter().map(|r| r.key).collect();
        state.failures.retain(|k, _| retained.contains(k));
        state.compacted.retain(|k| retained.contains(k));
        state.resend.retain(|k| retained.contains(k));
        state.persisted.retain(|k, _| retained.contains(k));
    }

    /// Takes peers' newer quota state for each account.
    fn merge_peer_account_state(&self) -> anyhow::Result<()> {
        let accounts = self.store.accounts()?;
        let mut state = self.lock();
        for account in accounts {
            for peer in &self.config.peers {
                if let Some(value) = self
                    .store
                    .get_setting(&format!("account-runtime:{}:{}", peer.id, account.id))?
                {
                    let remote: crate::node::AccountState = serde_json::from_value(value)?;
                    let local = state.accounts.entry(account.id.clone()).or_default();
                    if remote.quota_at > local.quota_at {
                        local.quota_at = remote.quota_at;
                        local.exhausted = remote.exhausted;
                        local.exhausted_window = remote.exhausted_window;
                    }
                }
            }
        }
        Ok(())
    }
}
