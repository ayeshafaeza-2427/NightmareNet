# Graceful Server Shutdown

The hosted NightmareNet API supports graceful shutdown so rolling deploys and
`docker compose stop` do not drop in-flight requests or leave WebSocket clients
in a broken state.

## Behaviour

When the process receives **SIGTERM** or **SIGINT**:

1. The shutdown coordinator flips immediately — health checks return **503**
   with `{"status": "shutting_down"}` so load balancers drain traffic.
2. New HTTP requests receive **503**; in-flight requests may finish (default
   **25 s** grace period, configurable via `NIGHTMARENET_SHUTDOWN_GRACE_SECONDS`).
3. Active WebSocket connections receive close code **1001** (Going Away) with
   reason `"Server shutting down"`.
4. Pending telemetry and log handlers are flushed.
5. Celery workers revoke reserved (not yet started) tasks and allow running
   tasks to finish up to `task_soft_time_limit`.

Docker Compose sets `stop_grace_period: 30s` on `api` and `worker` services so
the container runtime waits for the handler before sending SIGKILL.

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `NIGHTMARENET_SHUTDOWN_GRACE_SECONDS` | `25` | HTTP drain + Celery soft shutdown timeout |

## Health checks during shutdown

| Endpoint | Normal | Shutting down |
|----------|--------|---------------|
| `/api/v1/server/health` | 200 `{"status": "ok", ...}` | 503 `{"status": "shutting_down"}` |
| `/api/v1/health` (OSS mount) | 200 | 503 `{"status": "shutting_down"}` |

## Related files

- `nightmarenet_server/shutdown.py` — coordinator and signal registration
- `nightmarenet_server/app.py` — FastAPI lifespan + middleware
- `nightmarenet_server/realtime/websocket.py` — WebSocket drain
- `nightmarenet_server/tasks/celery_app.py` — worker shutdown hooks
