# Streaming Inference Gateway

Small Rust service that simulates token streaming.

## What it does

- Accepts a prompt with `POST /runs`
- Starts streaming tokens with `GET /runs/:id/stream` (SSE)
- Sends tokens progressively instead of one big response
- Stops safely on timeout, disconnect, or slow consumers

## Run it

```bash
cargo run
```

Open `http://localhost:8080` to use the simple test UI.

## API

### Create run

```http
POST /runs
Content-Type: application/json

{ "prompt": "Explain async streaming" }
```

Response:

```json
{ "id": "<uuid>" }
```

### Stream run

```http
GET /runs/<uuid>/stream
Accept: text/event-stream
```

SSE event types:

- `token`
- `done`
- `error`

## Notes

- This is a demo generator, not a real LLM backend.
- Runs are in-memory and removed when finished.
