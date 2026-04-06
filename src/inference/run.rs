use parking_lot::Mutex;

use std::time::{Instant};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde::{Deserialize, Serialize};

use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct CreateRunRequest {
    pub prompt: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CreateRunResponse {
    pub id: Uuid,
}

#[derive(Debug)]
pub enum StreamItem {
    Token(String),
    Done,
    Error(String),
}

#[derive(Debug)]
pub struct RunEntry {
    pub prompt: String,
    tokens_sent: AtomicUsize,
    status: Mutex<RunStatus>,
}

impl RunEntry {
    pub fn new(prompt: String) -> Self {
        Self {
            prompt,
            tokens_sent: AtomicUsize::new(0),
            status: Mutex::new(RunStatus::default()),
        }
    }

    pub fn mark_streaming(&self) -> Result<(), &'static str> {
        let mut status = self.status.lock();
        match status.phase {
            RunPhase::Pending => {
                status.phase = RunPhase::Streaming;
                status.started_at = Some(Instant::now());
                Ok(())
            }
            RunPhase::Streaming => Err("run already streaming"),
            RunPhase::Completed | RunPhase::Aborted => Err("run already finished"),
        }
    }

    pub fn mark_finished(&self, completion: RunCompletion) {
        let mut status = self.status.lock();
        status.finished_at = Some(Instant::now());
        match completion {
            RunCompletion::Completed => {
                status.phase = RunPhase::Completed;
                status.reason = Some("completed".to_string());
            }
            RunCompletion::Aborted { reason } => {
                status.phase = RunPhase::Aborted;
                status.reason = Some(reason);
            }
        }
    }

    pub fn increment_tokens(&self) {
        self.tokens_sent.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
pub struct RunStatus {
    phase: RunPhase,
    started_at: Option<Instant>,
    finished_at: Option<Instant>,
    reason: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub enum RunPhase {
    Pending,
    Streaming,
    Completed,
    Aborted,
}

impl Default for RunPhase {
    fn default() -> Self {
        RunPhase::Pending
    }
}

#[derive(Debug)]
pub enum RunCompletion {
    Completed,
    Aborted { reason: String },
}

#[derive(Debug)]
pub enum RunOutcome {
    Completed,
    Cancelled { reason: &'static str },
}
