"""Test exclusive MM ownership on the real client coordination code."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from aiorussound.connection import RussoundSerialConnectionHandler
from aiorussound.exceptions import CommandError
from aiorussound.rio.client import RussoundRIOClient
from aiorussound.rio.mm import MediaManagementSession

from .test_rio_media_management import FakeMediaManagementClient, FakeReaderConnection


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
async def test_shared_session_recovers_after_device_closes_mm_state() -> None:
    class ClosedSessionClient(FakeMediaManagementClient):
        needs_init = False

        async def request(self, cmd: str) -> str:
            if self.needs_init and cmd.endswith("MMVerbosity 2"):
                self.commands.append(cmd)
                raise CommandError(
                    "EventFailure - Rio Session not initialized to controller/zone/source"
                )
            if cmd.endswith("MMInit"):
                self.needs_init = False
            elif cmd.endswith("MMClose"):
                self.needs_init = True
            return await super().request(cmd)

    client = ClosedSessionClient()
    for zone in (1, 2, 1):
        async with MediaManagementSession(client, f"C[1].Z[{zone}]") as session:
            assert (await session.initialize()).num_items == 2
    assert sum(command.endswith("MMInit") for command in client.commands) == 5
    assert not client._media_management_lock.locked()


@pytest.mark.asyncio
async def test_controller_command_errors_preserve_device_reason() -> None:
    connection = FakeReaderConnection()
    await connection.connect()
    client = RussoundRIOClient(connection)
    future = asyncio.get_running_loop().create_future()
    await client._futures.put(future)
    connection.reader.feed_data(
        b"E EventFailure - Rio Session not initialized to controller/zone/source\r\n"
    )
    connection.reader.feed_eof()
    await client.consumer_handler(connection)
    with pytest.raises(CommandError, match="Rio Session not initialized"):
        await future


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
