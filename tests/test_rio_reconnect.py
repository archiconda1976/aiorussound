"""Exercise reconnect after a silent or closed controller connection."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from aiorussound.connection import RussoundConnectionHandler
from aiorussound.rio.client import RussoundRIOClient
from aiorussound.rio.models import CallbackType


class ScriptedConnection(RussoundConnectionHandler):
    """First connection works, second is silent, later connections work."""

    def __init__(self) -> None:
        super().__init__()
        self.attempts = 0
        self.closes = 0

    async def connect(self) -> None:
        self.attempts += 1
        self.reader = asyncio.StreamReader()

    async def write_str(self, cmd: str) -> None:
        if cmd == "VERSION" and self.attempts != 2:
            self.reader.feed_data(b'S VERSION="01.16.03"\r\n')

    async def close(self) -> None:
        self.closes += 1
        self.reader = None


@pytest.mark.asyncio
async def test_reconnect_retries_silent_handshake_and_restores_subscriptions(monkeypatch):
    monkeypatch.setattr("aiorussound.rio.client.TIMEOUT", 0.05)
    monkeypatch.setattr("aiorussound.rio.client._RECONNECT_DELAY", 0.01)
    monkeypatch.setattr("aiorussound.rio.client.is_rnet_capable", lambda _: False)
    handler = ScriptedConnection()
    client = RussoundRIOClient(handler)
    client._load_controller = AsyncMock(return_value=SimpleNamespace(controller_type="test"))
    client.load_zone_source_metadata = AsyncMock()
    seen = []
    recovered = asyncio.Event()

    async def observer(current, kind):
        if kind == CallbackType.CONNECTION:
            seen.append(current.is_connected())
            if current.is_connected():
                recovered.set()

    async def faulty_observer(_current, _kind):
        raise RuntimeError("unrelated entity callback failed")

    await client.register_state_update_callbacks(observer)
    await client.register_state_update_callbacks(faulty_observer)
    try:
        await asyncio.wait_for(client.connect(), 1)
        handler.reader.feed_eof()
        await asyncio.wait_for(recovered.wait(), 2)
        assert handler.attempts == 3
        assert handler.closes >= 2
        assert seen == [False, False, True]
        client.load_zone_source_metadata.assert_awaited_once()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_disconnect_during_reconnect_backoff_stops_retry(monkeypatch):
    monkeypatch.setattr("aiorussound.rio.client._RECONNECT_DELAY", 0.2)
    monkeypatch.setattr("aiorussound.rio.client.is_rnet_capable", lambda _: False)
    handler = ScriptedConnection()
    client = RussoundRIOClient(handler)
    client._load_controller = AsyncMock(return_value=SimpleNamespace(controller_type="test"))
    disconnected = asyncio.Event()

    async def observer(current, kind):
        if kind == CallbackType.CONNECTION and not current.is_connected():
            disconnected.set()

    await client.register_state_update_callbacks(observer)
    await asyncio.wait_for(client.connect(), 1)
    handler.reader.feed_eof()
    await asyncio.wait_for(disconnected.wait(), 1)
    await client.disconnect()
    await asyncio.sleep(0.45)
    assert handler.attempts == 1
    assert client._reconnect_task.done()
    assert handler.closes == 1
