mod inference;

use inference::error::AppError;
use inference::state::AppState;
use inference::run::{RunCompletion, RunEntry, RunOutcome, CreateRunRequest, CreateRunResponse, StreamItem};

use std::convert::Infallible;
use std::net::{SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

// async-stream + futures_util: build async SSE streams from channel messages.
use async_stream::try_stream;

use axum::extract::{ConnectInfo, Path, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html};
use axum::routing::{get, post};
use axum::{Json, Router};

use futures_core::Stream;


use tokio::net::TcpListener;
use tokio::sync::{mpsc, OwnedSemaphorePermit};
use tokio::time::{self, MissedTickBehavior};

use tower_http::trace::TraceLayer;

use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use uuid::Uuid;

const TOKEN_INTERVAL: Duration = Duration::from_millis(80);
const STREAM_TIMEOUT: Duration = Duration::from_secs(30);
const SEND_TIMEOUT: Duration = Duration::from_millis(250);
// Bounded channel to prevent unbounded memory growth.
const CHANNEL_CAPACITY: usize = 16;
const BODY_TOKEN_COUNT: usize = 28;
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
const INDEX_HTML: &str = include_str!("../static/index.html");

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_target(false)
        .compact()
        .init();

    let state = Arc::new(AppState::new());

    let app = Router::new()
        .route("/runs", post(start_run))
        .route("/runs/:id/stream", get(stream_run))
        .route("/", get(index))
        .with_state(state)
        .layer(TraceLayer::new_for_http());

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    let listener = TcpListener::bind(addr).await?;
    info!(?addr, "streaming inference gateway listening");

    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .await?;

    Ok(())
}

// POST /runs: registers a new run request and returns the run ID.
async fn start_run(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(payload): Json<CreateRunRequest>,
) -> Result<Json<CreateRunResponse>, AppError> {
    state
        .rate_limiter
        .check(addr.ip())
        .map_err(|_| AppError::too_many_requests())?;

    let prompt = payload.prompt.unwrap_or_default();
    let preview = prompt_excerpt(&prompt);
    let run_id = Uuid::new_v4();
    let run = RunEntry::new(prompt);
    state.runs.insert(run_id, run);

    info!(?run_id, client_ip = %addr.ip(), prompt_preview = %preview, "run registered");

    Ok(Json(CreateRunResponse { id: run_id }))
}

// GET /runs/:id/stream: starts one SSE stream for a previously created run.
async fn stream_run(
    State(state): State<Arc<AppState>>,
    Path(run_id): Path<Uuid>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, AppError> {
    state
        .rate_limiter
        .check(addr.ip())
        .map_err(|_| AppError::too_many_requests())?;

    let prompt = {
        let run = state
            .runs
            .get(&run_id)
            .ok_or_else(|| AppError::not_found("run not found"))?;

        run.mark_streaming().map_err(AppError::conflict)?;
        run.prompt.clone()
    };

    let permit = state
        .concurrency
        .clone()
        .try_acquire_owned()
        .map_err(|_| AppError::service_unavailable("too many active streams"))?;

    let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);

    // Spawn token production so HTTP handler returns immediately with SSE stream.
    let generator_state = Arc::clone(&state);
    tokio::spawn(async move {
        drive_run(run_id, prompt, generator_state, tx, permit).await;
    });

    let stream = stream_from_channel(rx);

    info!(?run_id, client_ip = %addr.ip(), "stream started");

    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(KEEP_ALIVE_INTERVAL)))
}

// Producer task: emits synthetic tokens, handles cancellation cases, records metrics,
async fn drive_run(
    run_id: Uuid,
    prompt: String,
    state: Arc<AppState>,
    tx: mpsc::Sender<StreamItem>,
    permit: OwnedSemaphorePermit,
) {
    let guard = state.metrics.stream_started();
    let start = Instant::now();
    let mut interval = time::interval(TOKEN_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut tokens_sent: u64 = 0;
    let mut outcome = RunOutcome::Completed;

    for token in simulate_tokens(&prompt) {
        if start.elapsed() >= STREAM_TIMEOUT {
            outcome = RunOutcome::Cancelled { reason: "timeout" };
            break;
        }

        interval.tick().await;

        match time::timeout(SEND_TIMEOUT, tx.send(StreamItem::Token(token))).await {
            Ok(Ok(())) => {
                if let Some(run) = state.runs.get(&run_id) {
                    run.increment_tokens();
                }
                tokens_sent += 1;
            }
            Ok(Err(_)) => {
                outcome = RunOutcome::Cancelled {
                    reason: "client_disconnected",
                };
                break;
            }
            Err(_) => {
                outcome = RunOutcome::Cancelled {
                    reason: "slow_consumer",
                };
                break;
            }
        }
    }

    match outcome {
        RunOutcome::Completed => {
            match time::timeout(SEND_TIMEOUT, tx.send(StreamItem::Done)).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    warn!(?run_id, error = %err, "unable to notify completion");
                }
                Err(_) => {
                    warn!(?run_id, timeout_ms = SEND_TIMEOUT.as_millis(), "timed out notifying completion");
                }
            }
            if let Some(run) = state.runs.get(&run_id) {
                run.mark_finished(RunCompletion::Completed);
            }
            let duration = guard.elapsed();
            state.metrics.record_success(tokens_sent, duration);
            info!(?run_id, tokens_sent, duration_ms = duration.as_millis(), "run completed");
        }
        RunOutcome::Cancelled { reason } => {
            match time::timeout(SEND_TIMEOUT, tx.send(StreamItem::Error(reason.to_string()))).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    warn!(?run_id, error = %err, "unable to notify abort");
                }
                Err(_) => {
                    warn!(?run_id, timeout_ms = SEND_TIMEOUT.as_millis(), "timed out notifying abort");
                }
            }
            if let Some(run) = state.runs.get(&run_id) {
                run.mark_finished(RunCompletion::Aborted {
                    reason: reason.to_string(),
                });
            }
            let duration = guard.elapsed();
            state.metrics.record_abort(tokens_sent);
            warn!(?run_id, tokens_sent, duration_ms = duration.as_millis(), reason, "run aborted");
        }
    }
    drop(permit);
    state.runs.remove(&run_id);
}

// Converts channel messages into named SSE events consumed by the browser.
fn stream_from_channel(
    mut rx: mpsc::Receiver<StreamItem>,
) -> impl Stream<Item = Result<Event, Infallible>> + Send {
    try_stream! {
        while let Some(item) = rx.recv().await {
            let event = match item {
                StreamItem::Token(token) => Event::default().event("token").data(token),
                StreamItem::Done => Event::default().event("done").data("complete"),
                StreamItem::Error(message) => Event::default().event("error").data(message),
            };
            yield event;
        }
    }
}

// Demo token generator that echoes prompt context + synthetic output tokens.
fn simulate_tokens(prompt: &str) -> Vec<String> {
    let mut tokens = Vec::with_capacity(BODY_TOKEN_COUNT + 8);
    tokens.push("model:init".to_string());

    if !prompt.trim().is_empty() {
        let excerpt = prompt.trim().chars().take(64).collect::<String>();
        tokens.push(format!("prompt: {excerpt}"));
    } else {
        tokens.push("prompt: <empty>".to_string());
    }

    for (idx, word) in prompt.split_whitespace().take(8).enumerate() {
        tokens.push(format!("echo[{idx}]:{word}"));
    }

    for i in 0..BODY_TOKEN_COUNT {
        tokens.push(format!("synth-{i:02}"));
    }

    tokens.push("model:finalizing".to_string());
    tokens.push("model:done".to_string());

    tokens
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}


fn prompt_excerpt(prompt: &str) -> String {
    if prompt.trim().is_empty() {
        return "<empty>".to_string();
    }

    let excerpt = prompt.trim().chars().take(32).collect::<String>();
    if prompt.trim().chars().count() > 32 {
        format!("{excerpt}...")
    } else {
        excerpt
    }
}

