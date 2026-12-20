use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

pub(crate) struct RateLimiter {
    started: Instant,
    bytes: u64,
    bytes_per_second: u64,
}

impl RateLimiter {
    pub(crate) fn new(bytes_per_second: u64) -> Self {
        Self {
            started: Instant::now(),
            bytes: 0,
            bytes_per_second,
        }
    }

    pub(crate) fn reserve_delay(&mut self, bytes: u64) -> Duration {
        if self.bytes_per_second == 0 {
            return Duration::ZERO;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        let target_nanos = (u128::from(self.bytes) * 1_000_000_000u128)
            .checked_div(u128::from(self.bytes_per_second))
            .unwrap_or(u128::MAX)
            .min(u128::from(u64::MAX)) as u64;
        let target = Duration::from_nanos(target_nanos);
        let elapsed = self.started.elapsed();
        if target <= elapsed {
            return Duration::ZERO;
        }
        target - elapsed
    }

    pub(crate) async fn wait(
        &mut self,
        bytes: u64,
        token: &CancellationToken,
    ) -> std::result::Result<(), ()> {
        let delay = self.reserve_delay(bytes);
        if delay.is_zero() {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = token.cancelled() => Err(()),
            _ = tokio::time::sleep(delay) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_rate_is_unlimited() {
        let mut limiter = RateLimiter::new(0);
        assert!(limiter.reserve_delay(1_000_000).is_zero());
    }

    #[tokio::test]
    async fn positive_rate_applies_backpressure_and_observes_cancellation() {
        let mut limiter = RateLimiter::new(10_000);
        let started = Instant::now();
        limiter.wait(50, &CancellationToken::new()).await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(3));

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        assert!(limiter.wait(10_000, &cancelled).await.is_err());
    }
}
