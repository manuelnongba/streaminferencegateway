use super::run::RunEntry;

use std::collections::VecDeque;
use std::net::{IpAddr};

use dashmap::DashMap;

use tokio::sync::{Semaphore};

use uuid::Uuid;

use std::time::{Duration, Instant};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const MAX_CONCURRENT_STREAMS: usize = 32;
const RATE_LIMIT_REQUESTS: usize = 12;
const RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);


#[derive(Debug)]
pub struct AppState { 
    pub runs: DashMap<Uuid, Arc<RunEntry>>,
    pub metrics: Arc<Metrics>,
    pub concurrency: Arc<Semaphore>,
    pub rate_limiter: RateLimiter,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            runs: DashMap::new(),
            metrics: Arc::new(Metrics::default()),
            concurrency: Arc::new(Semaphore::new(MAX_CONCURRENT_STREAMS)),
            rate_limiter: RateLimiter::new(RATE_LIMIT_REQUESTS, RATE_LIMIT_WINDOW),
        }
    }
}

#[derive(Debug)]
pub struct RateLimiter {
    max_requests: usize,
    window: Duration,
    buckets: DashMap<IpAddr, VecDeque<Instant>>,
}

impl RateLimiter {
    pub fn new(max_requests: usize, window: Duration) -> Self {
        Self {
            max_requests,
            window,
            buckets: DashMap::new(),
        }
    }

    pub fn check(&self, ip: IpAddr) -> Result<(), ()> {
        let now = Instant::now();
        let mut entry = self.buckets.entry(ip).or_insert_with(VecDeque::new);
        let deque = entry.value_mut();

        while deque
            .front()
            .map_or(false, |instant| now.duration_since(*instant) > self.window)
        {
            deque.pop_front();
        }

        if deque.len() >= self.max_requests {
            return Err(());
        }

        deque.push_back(now);
        Ok(())
    }
}



#[derive(Debug, Default)]
pub struct Metrics {
    active_streams: AtomicUsize,
    total_tokens: AtomicU64,
    total_duration_ms: AtomicU64,
    completed_runs: AtomicUsize,
}

impl Metrics {
    pub fn stream_started(self: &Arc<Self>) -> StreamMetricsGuard {
        self.active_streams.fetch_add(1, Ordering::SeqCst);
        StreamMetricsGuard {
            metrics: Arc::clone(self),
            started_at: Instant::now(),
        }
    }

    pub fn record_success(&self, tokens: u64, duration: Duration) {
        self.total_tokens.fetch_add(tokens, Ordering::SeqCst);
        self.total_duration_ms
            .fetch_add(duration.as_millis() as u64, Ordering::SeqCst);
        self.completed_runs.fetch_add(1, Ordering::SeqCst);
    }

    pub fn record_abort(&self, tokens: u64) {
        self.total_tokens.fetch_add(tokens, Ordering::SeqCst);
    }
}

pub struct StreamMetricsGuard {
    metrics: Arc<Metrics>,
    started_at: Instant,
}

impl StreamMetricsGuard {
    pub fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }
}

impl Drop for StreamMetricsGuard {
    fn drop(&mut self) {
        self.metrics
            .active_streams
            .fetch_sub(1, Ordering::SeqCst);
    }
}
