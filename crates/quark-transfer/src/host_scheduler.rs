use quark_core::{Error, Result};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const GLOBAL_CONNECTION_LIMIT: usize = 16;
const HOST_CONNECTION_LIMIT: usize = 8;
const RANGE_CACHE_TTL: Duration = Duration::from_secs(300);
const SLOW_SEGMENT_COOLDOWN: Duration = Duration::from_secs(600);
const MIN_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
const MIN_SAMPLES: u32 = 2;

struct HostPolicy {
    range_supported: Option<(bool, Instant)>,
    ewma_bps: [f64; 5],
    samples: [u32; 5],
    segment_cooldown_until: Option<Instant>,
}

impl Default for HostPolicy {
    fn default() -> Self {
        Self {
            range_supported: None,
            ewma_bps: [0.0; 5],
            samples: [0; 5],
            segment_cooldown_until: None,
        }
    }
}

struct HostSlot {
    semaphore: Arc<Semaphore>,
    policy: Mutex<HostPolicy>,
}

#[derive(Clone)]
pub(crate) struct HostScheduler {
    global: Arc<Semaphore>,
    hosts: Arc<Mutex<HashMap<String, Arc<HostSlot>>>>,
    downgrades: Arc<AtomicU64>,
}

impl Default for HostScheduler {
    fn default() -> Self {
        Self {
            global: Arc::new(Semaphore::new(GLOBAL_CONNECTION_LIMIT)),
            hosts: Arc::new(Mutex::new(HashMap::new())),
            downgrades: Arc::new(AtomicU64::new(0)),
        }
    }
}

pub(crate) struct ConnectionLease {
    _global: OwnedSemaphorePermit,
    _host: OwnedSemaphorePermit,
}

impl HostScheduler {
    fn slot(&self, host: &str) -> Arc<HostSlot> {
        let mut hosts = self
            .hosts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        hosts
            .entry(host.to_owned())
            .or_insert_with(|| {
                Arc::new(HostSlot {
                    semaphore: Arc::new(Semaphore::new(HOST_CONNECTION_LIMIT)),
                    policy: Mutex::new(HostPolicy::default()),
                })
            })
            .clone()
    }

    pub(crate) async fn acquire(
        &self,
        host: &str,
        token: &CancellationToken,
    ) -> Result<ConnectionLease> {
        let slot = self.slot(host);
        let host_permit = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(Error::new("ABORTED", "下载已暂停")),
            permit = slot.semaphore.clone().acquire_owned() => {
                permit.map_err(|_| Error::new("NETWORK", "主机下载连接预算已关闭"))?
            }
        };
        let global_permit = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(Error::new("ABORTED", "下载已暂停")),
            permit = self.global.clone().acquire_owned() => {
                permit.map_err(|_| Error::new("NETWORK", "下载连接预算已关闭"))?
            }
        };
        Ok(ConnectionLease {
            _global: global_permit,
            _host: host_permit,
        })
    }

    pub(crate) fn range_support(&self, host: &str) -> Option<bool> {
        let slot = self.slot(host);
        let policy = slot
            .policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        policy
            .range_supported
            .filter(|(_, at)| at.elapsed() < RANGE_CACHE_TTL)
            .map(|(supported, _)| supported)
    }

    pub(crate) fn record_range(&self, host: &str, supported: bool) {
        let slot = self.slot(host);
        let mut policy = slot
            .policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        policy.range_supported = Some((supported, Instant::now()));
    }

    pub(crate) fn recommended_segments(
        &self,
        host: &str,
        configured: usize,
        total: Option<u64>,
    ) -> usize {
        let Some(total) = total.filter(|total| *total >= MIN_SEGMENT_BYTES) else {
            return 1;
        };
        let _ = total;
        if configured == 1 {
            return 1;
        }
        if self.range_support(host) == Some(false) {
            return 1;
        }
        let slot = self.slot(host);
        let policy = slot
            .policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if policy
            .segment_cooldown_until
            .is_some_and(|until| Instant::now() < until)
        {
            return 1;
        }
        if configured > 1 {
            return configured.clamp(1, 4);
        }
        let single = policy.ewma_bps[1];
        if single <= 0.0 || policy.samples[1] < MIN_SAMPLES {
            return 1;
        }
        let mut best = 1usize;
        for candidate in [2usize, 4] {
            if policy.samples[candidate] >= MIN_SAMPLES
                && policy.ewma_bps[candidate] > single * 1.15
                && policy.ewma_bps[candidate] > policy.ewma_bps[best] * 1.05
            {
                best = candidate;
            }
        }
        best
    }

    /// Select a bounded exploratory trial after the single-stream baseline is
    /// established. This lets automatic mode collect enough segmented samples
    /// to make a measured decision without probing forever after samples exist.
    pub(crate) fn automatic_trial_segments(&self, host: &str, total: Option<u64>) -> Option<usize> {
        let total = total.filter(|total| *total >= MIN_SEGMENT_BYTES)?;
        let _ = total;
        if self.range_support(host) != Some(true) {
            return None;
        }
        let slot = self.slot(host);
        let policy = slot
            .policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if policy
            .segment_cooldown_until
            .is_some_and(|until| Instant::now() < until)
            || policy.samples[1] < MIN_SAMPLES
        {
            return None;
        }
        [2usize, 4]
            .into_iter()
            .find(|candidate| policy.samples[*candidate] < MIN_SAMPLES)
    }

    pub(crate) fn record_bandwidth(&self, host: &str, segments: usize, bps: u64) {
        if bps == 0 || segments == 0 || segments > 4 {
            return;
        }
        let slot = self.slot(host);
        let mut policy = slot
            .policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let sample = bps as f64;
        if policy.samples[segments] == 0 {
            policy.ewma_bps[segments] = sample;
        } else {
            policy.ewma_bps[segments] = policy.ewma_bps[segments] * 0.75 + sample * 0.25;
        }
        policy.samples[segments] = policy.samples[segments].saturating_add(1);
        if segments > 1
            && policy.samples[1] >= MIN_SAMPLES
            && policy.samples[segments] >= MIN_SAMPLES
            && policy.ewma_bps[segments] < policy.ewma_bps[1] * 0.90
        {
            policy.segment_cooldown_until = Some(Instant::now() + SLOW_SEGMENT_COOLDOWN);
            self.downgrades.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    pub(crate) fn downgrade_count(&self) -> u64 {
        self.downgrades.load(Ordering::Relaxed)
    }
}

pub(crate) fn host_key(url: &str) -> String {
    let authority = url
        .split_once("://")
        .map_or(url, |(_, rest)| rest)
        .split('/')
        .next()
        .unwrap_or("");
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    if authority.starts_with('[') {
        return authority
            .split(']')
            .next()
            .unwrap_or(authority)
            .trim_start_matches('[')
            .to_ascii_lowercase();
    }
    authority
        .split(':')
        .next()
        .unwrap_or(authority)
        .to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_key_ignores_credentials_port_and_path() {
        assert_eq!(
            host_key("https://user:secret@cdn.example.test:8443/a/b?token=private"),
            "cdn.example.test"
        );
        assert_eq!(host_key("https://[2001:db8::1]:443/file"), "2001:db8::1");
    }

    #[test]
    fn automatic_segments_require_stable_measured_gain() {
        let scheduler = HostScheduler::default();
        scheduler.record_range("cdn.example.test", true);
        scheduler.record_bandwidth("cdn.example.test", 1, 10_000_000);
        assert_eq!(
            scheduler.recommended_segments("cdn.example.test", 0, Some(32 * 1024 * 1024)),
            1
        );
        scheduler.record_bandwidth("cdn.example.test", 1, 10_000_000);
        scheduler.record_bandwidth("cdn.example.test", 2, 16_000_000);
        scheduler.record_bandwidth("cdn.example.test", 2, 16_000_000);
        assert_eq!(
            scheduler.recommended_segments("cdn.example.test", 0, Some(32 * 1024 * 1024)),
            2
        );
    }

    #[test]
    fn slow_segments_cool_down_and_fall_back() {
        let scheduler = HostScheduler::default();
        scheduler.record_range("cdn.example.test", true);
        scheduler.record_bandwidth("cdn.example.test", 1, 20_000_000);
        scheduler.record_bandwidth("cdn.example.test", 1, 20_000_000);
        scheduler.record_bandwidth("cdn.example.test", 4, 5_000_000);
        scheduler.record_bandwidth("cdn.example.test", 4, 5_000_000);
        assert_eq!(
            scheduler.recommended_segments("cdn.example.test", 4, Some(32 * 1024 * 1024)),
            1
        );
        assert_eq!(scheduler.downgrade_count(), 1);
    }

    #[test]
    fn automatic_mode_runs_bounded_trials_after_single_baseline() {
        let scheduler = HostScheduler::default();
        scheduler.record_range("cdn.example.test", true);
        scheduler.record_bandwidth("cdn.example.test", 1, 10_000_000);
        assert_eq!(
            scheduler.automatic_trial_segments("cdn.example.test", Some(32 * 1024 * 1024)),
            None
        );
        scheduler.record_bandwidth("cdn.example.test", 1, 10_000_000);
        assert_eq!(
            scheduler.automatic_trial_segments("cdn.example.test", Some(32 * 1024 * 1024)),
            Some(2)
        );
        scheduler.record_bandwidth("cdn.example.test", 2, 10_500_000);
        assert_eq!(
            scheduler.automatic_trial_segments("cdn.example.test", Some(32 * 1024 * 1024)),
            Some(2)
        );
        scheduler.record_bandwidth("cdn.example.test", 2, 10_500_000);
        assert_eq!(
            scheduler.automatic_trial_segments("cdn.example.test", Some(32 * 1024 * 1024)),
            Some(4)
        );
        scheduler.record_bandwidth("cdn.example.test", 4, 10_000_000);
        scheduler.record_bandwidth("cdn.example.test", 4, 10_000_000);
        assert_eq!(
            scheduler.automatic_trial_segments("cdn.example.test", Some(32 * 1024 * 1024)),
            None
        );
    }

    #[tokio::test]
    async fn per_host_cap_does_not_block_another_host() {
        let scheduler = HostScheduler::default();
        let token = CancellationToken::new();
        let mut first_host = Vec::new();
        for _ in 0..HOST_CONNECTION_LIMIT {
            first_host.push(scheduler.acquire("a.example.test", &token).await.unwrap());
        }
        assert!(tokio::time::timeout(
            Duration::from_millis(30),
            scheduler.acquire("a.example.test", &token)
        )
        .await
        .is_err());
        let _other = tokio::time::timeout(
            Duration::from_millis(100),
            scheduler.acquire("b.example.test", &token),
        )
        .await
        .expect("另一主机应能继续取得连接")
        .unwrap();
    }

    #[tokio::test]
    async fn global_budget_remains_bounded_across_hosts() {
        let scheduler = HostScheduler::default();
        let token = CancellationToken::new();
        let mut permits = Vec::new();
        for host in ["a.example.test", "b.example.test"] {
            for _ in 0..HOST_CONNECTION_LIMIT {
                permits.push(scheduler.acquire(host, &token).await.unwrap());
            }
        }
        assert!(tokio::time::timeout(
            Duration::from_millis(30),
            scheduler.acquire("c.example.test", &token)
        )
        .await
        .is_err());
    }
}
