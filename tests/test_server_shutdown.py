"""Tests for graceful server shutdown (issue #693)."""

from __future__ import annotations

import asyncio
from unittest import mock

import pytest

fastapi = pytest.importorskip("fastapi")
httpx = pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from nightmarenet_server.app import create_app  # noqa: E402
from nightmarenet_server.shutdown import (  # noqa: E402
    WS_CLOSE_CODE,
    WS_CLOSE_REASON,
    get_shutdown_coordinator,
    is_shutting_down,
    run_graceful_shutdown,
)
from nightmarenet_server.realtime import websocket as ws_module  # noqa: E402


@pytest.fixture(autouse=True)
def _reset_shutdown_state():
    get_shutdown_coordinator().reset()
    ws_module._ACTIVE_WEBSOCKETS.clear()
    yield
    get_shutdown_coordinator().reset()
    ws_module._ACTIVE_WEBSOCKETS.clear()


@pytest.fixture
def hosted_client():
    app = create_app()
    assert app is not None
    with TestClient(app) as client:
        yield client


class TestShutdownHealth:
    def test_health_ok_before_shutdown(self, hosted_client):
        response = hosted_client.get("/api/v1/server/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"

    def test_health_returns_503_during_shutdown(self, hosted_client):
        get_shutdown_coordinator().begin_shutdown()
        response = hosted_client.get("/api/v1/server/health")
        assert response.status_code == 503
        assert response.json() == {"status": "shutting_down"}

    def test_middleware_blocks_new_requests_during_shutdown(self, hosted_client):
        get_shutdown_coordinator().begin_shutdown()
        response = hosted_client.get("/docs")
        assert response.status_code == 503
        assert response.json()["detail"] == "Server is shutting down"


class TestShutdownCoordinator:
    def test_begin_shutdown_is_idempotent(self):
        coord = get_shutdown_coordinator()
        coord.begin_shutdown()
        coord.begin_shutdown()
        assert is_shutting_down()

    @pytest.mark.asyncio
    async def test_graceful_shutdown_sequence(self, monkeypatch):
        monkeypatch.setenv("NIGHTMARENET_SHUTDOWN_GRACE_SECONDS", "0.01")
        closed = mock.AsyncMock(return_value=2)

        await run_graceful_shutdown(close_websockets=closed, grace_seconds=0.01)

        assert is_shutting_down()
        closed.assert_awaited_once()


class TestWebSocketShutdown:
    @pytest.mark.asyncio
    async def test_close_all_websockets_uses_going_away(self):
        socket = mock.AsyncMock()
        ws_module._ACTIVE_WEBSOCKETS.add(socket)

        closed = await ws_module.close_all_websockets()

        assert closed == 1
        socket.close.assert_awaited_once_with(
            code=WS_CLOSE_CODE,
            reason=WS_CLOSE_REASON,
        )


class TestSignalHandler:
    def test_signal_handler_triggers_shutdown(self, hosted_client):
        app = create_app()
        assert app is not None
        lifespan = app.router.lifespan_context

        async def _run() -> None:
            async with lifespan(app):
                loop = asyncio.get_running_loop()
                handlers = loop._signal_handlers  # type: ignore[attr-defined]
                sigterm_handler = handlers.get(15) or handlers.get(2)
                assert sigterm_handler is not None
                sigterm_handler()
                assert is_shutting_down()

        asyncio.run(_run())
