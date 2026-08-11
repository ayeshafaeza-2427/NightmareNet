"""Graceful shutdown coordination for the hosted NightmareNet server.

When the process receives SIGTERM/SIGINT (e.g. during a rolling deploy), the
coordinator:

1. Flips ``is_shutting_down`` immediately so load balancers can drain traffic.
2. Closes active WebSocket connections with code 1001 (Going Away).
3. Flushes pending telemetry / log handlers.
4. Waits up to :data:`DEFAULT_GRACE_SECONDS` for in-flight HTTP requests to finish.
"""

import asyncio
import logging
import os
import signal
import threading
import time
from typing import Any, Callable, List, Optional

logger = logging.getLogger(__name__)

DEFAULT_GRACE_SECONDS = float(os.environ.get("NIGHTMARENET_SHUTDOWN_GRACE_SECONDS", "25"))
WS_CLOSE_CODE = 1001
WS_CLOSE_REASON = "Server shutting down"


class ShutdownCoordinator:
    """Thread-safe shutdown state shared across app, websockets, and health."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._shutting_down = False
        self._shutdown_started_at: Optional[float] = None
        self._flush_callbacks: List[Callable[[], None]] = []

    @property
    def is_shutting_down(self) -> bool:
        with self._lock:
            return self._shutting_down

    def begin_shutdown(self) -> None:
        with self._lock:
            if self._shutting_down:
                return
            self._shutting_down = True
            self._shutdown_started_at = time.monotonic()
        logger.info("Graceful shutdown initiated")

    def register_flush_callback(self, callback: Callable[[], None]) -> None:
        with self._lock:
            self._flush_callbacks.append(callback)

    def flush_pending(self) -> None:
        with self._lock:
            callbacks = list(self._flush_callbacks)
        for callback in callbacks:
            try:
                callback()
            except Exception:
                logger.exception("Flush callback failed during shutdown")

    def elapsed(self) -> float:
        with self._lock:
            if self._shutdown_started_at is None:
                return 0.0
            return time.monotonic() - self._shutdown_started_at

    def reset(self) -> None:
        """Reset state (primarily for tests)."""
        with self._lock:
            self._shutting_down = False
            self._shutdown_started_at = None
            self._flush_callbacks.clear()


_coordinator = ShutdownCoordinator()


def get_shutdown_coordinator() -> ShutdownCoordinator:
    """Return the process-wide shutdown coordinator singleton."""
    return _coordinator


def is_shutting_down() -> bool:
    """Return ``True`` once a shutdown signal has been received."""
    return _coordinator.is_shutting_down


def _flush_telemetry_and_logs() -> None:
    """Best-effort flush of OpenTelemetry providers and logging handlers."""
    for handler in logging.root.handlers:
        with _suppress_exception():
            handler.flush()

    with _suppress_exception():
        from opentelemetry import metrics as otel_metrics
        from opentelemetry import trace as otel_trace

        trace_provider = otel_trace.get_tracer_provider()
        if hasattr(trace_provider, "force_flush"):
            trace_provider.force_flush()  # type: ignore[union-attr]

        meter_provider = otel_metrics.get_meter_provider()
        if hasattr(meter_provider, "force_flush"):
            meter_provider.force_flush()  # type: ignore[union-attr]


class _suppress_exception:
    def __enter__(self) -> None:
        return None

    def __exit__(self, *_args: Any) -> bool:
        return True


async def run_graceful_shutdown(
    *,
    close_websockets: Optional[Callable[[], Any]] = None,
    grace_seconds: float = DEFAULT_GRACE_SECONDS,
) -> None:
    """Execute the graceful shutdown sequence."""
    _coordinator.begin_shutdown()

    if close_websockets is not None:
        result = close_websockets()
        if asyncio.iscoroutine(result):
            await result

    _coordinator.flush_pending()
    _flush_telemetry_and_logs()

    remaining = grace_seconds - _coordinator.elapsed()
    if remaining > 0:
        logger.info("Waiting %.1fs for in-flight requests to complete", remaining)
        await asyncio.sleep(remaining)

    logger.info("Graceful shutdown complete (elapsed=%.1fs)", _coordinator.elapsed())


def register_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    on_signal: Callable[[], None],
) -> None:
    """Register SIGTERM/SIGINT handlers on the event loop."""
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, on_signal)
        except (NotImplementedError, RuntimeError, ValueError):
            signal.signal(sig, lambda _signum, _frame: on_signal())
