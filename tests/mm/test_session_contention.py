"""Test exclusive MM ownership on the real client coordination code."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from aiorussound.connection import RussoundSerialConnectionHandler
from aiorussound.rio.client import RussoundRIOClient


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_steal_session_ownership() -> None:
    client = RussoundRIOClient(RussoundSerialConnectionHandler("COM1"))
    client.connect = AsyncMock()
    client.request = AsyncMock(return_value="")
    first = client.create_media_management_session("C[1].Z[1]")
    second = client.create_media_management_session("C[1].Z[2]")
    third = client.create_media_management_session("C[1].Z[3]")
    await first.connect()
    waiting = asyncio.create_task(second.connect())
    await asyncio.sleep(0)
    assert not waiting.done()
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    await second.close()
    assert client._media_management_session is first
    await first.close()
    await asyncio.wait_for(third.connect(), 0.5)
    assert client._media_management_session is third
    await third.close()
    assert not client._media_management_lock.locked()


@pytest.mark.asyncio
async def test_close_error_still_releases_shared_session() -> None:
    client = RussoundRIOClient(RussoundSerialConnectionHandler("COM1"))
    client.connect = AsyncMock()
    client.request = AsyncMock(side_effect=TimeoutError)
    session = client.create_media_management_session("C[1].Z[1]")
    await session.connect()
    await session.close()
    assert client._media_management_session is None
    assert not client._media_management_lock.locked()
