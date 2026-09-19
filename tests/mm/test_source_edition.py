"""Exercise Source Edition navigation and response lifecycle."""

import asyncio

import pytest

from aiorussound.exceptions import CommandError, RussoundError
from aiorussound.rio.mm import SourceEditionMediaManagementSession

from .test_rio_media_management import FakeSourceEditionConnection, MENU_PAGE


class NavigationConnection(FakeSourceEditionConnection):
    """Emit menu responses for navigation, or a terminal navigation result."""

    def __init__(self, prefix: str = "N ", outcome: str = "page") -> None:
        super().__init__()
        self.prefix = prefix
        self.outcome = outcome

    async def write_str(self, cmd: str) -> None:
        await super().write_str(cmd)
        event = cmd.split("!", 1)[1].split()[0]
        if event not in {
            "MMNextItems",
            "MMPrevItems",
            "MMPrevScreen",
            "MMSelectItem",
            "MMItemContextMenu",
            "MMContextMenu",
        }:
            return
        assert self.reader is not None
        if self.outcome == "page":
            self.reader.feed_data(f"{self.prefix}{MENU_PAGE}\r\n".encode())
        elif self.outcome == "error":
            self.reader.feed_data(b"E menu unavailable\r\n")
        elif self.outcome == "disconnect":
            self.reader.feed_eof()


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["N ", "S ", ""])
async def test_source_navigation_round_trip(prefix: str) -> None:
    """Source sessions expose the complete menu API with all JSON envelopes."""
    connection = NavigationConnection(prefix)
    async with SourceEditionMediaManagementSession(lambda: connection, 4) as session:
        page = await session.initialize()
        assert session.current_page == page
        await session.start_item(20)
        assert await session.next_items() == page
        assert await session.previous_items() == page
        assert await session.previous_screen() == page
        assert await session.select_item(2, select_option="norestore") == page
        assert await session.open_item_context_menu(2) == page
        assert await session.open_context_menu() == page
        assert session.current_page == page
    assert connection.commands[5:] == [
        "EVENT S[4]!MMStartItem 20",
        "EVENT S[4]!MMNextItems",
        "EVENT S[4]!MMPrevItems",
        "EVENT S[4]!MMPrevScreen",
        "EVENT S[4]!MMSelectOption norestore",
        "EVENT S[4]!MMSelectItem 2",
        "EVENT S[4]!MMItemContextMenu 2",
        "EVENT S[4]!MMContextMenu",
        "EVENT S[4]!MMClose",
    ]
    assert connection.close_calls == 1


@pytest.mark.asyncio
async def test_source_playable_selection_needs_no_menu() -> None:
    """Playback transitions finish on acknowledgement without a menu reply."""
    connection = NavigationConnection(outcome="none")
    async with SourceEditionMediaManagementSession(lambda: connection, 4) as session:
        await session.initialize()
        assert await session.select_item(2, expect_page=False) is None
        assert await session.previous_screen(expect_page=False) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome,error", [("error", CommandError), ("disconnect", RussoundError)]
)
async def test_source_navigation_terminal_response(
    outcome: str, error: type[Exception]
) -> None:
    """Errors and EOF after acknowledgement promptly release the page waiter."""
    connection = NavigationConnection(outcome=outcome)
    session = SourceEditionMediaManagementSession(lambda: connection, 4)
    await session.initialize()
    try:
        with pytest.raises(error):
            await asyncio.wait_for(session.next_items(), 0.5)
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_concurrent_source_sessions_are_independent() -> None:
    """Two streamers can navigate concurrently on their own connections."""
    connections = [NavigationConnection(), NavigationConnection()]

    async def browse(index: int) -> None:
        async with SourceEditionMediaManagementSession(
            lambda: connections[index], index + 4
        ) as session:
            await session.initialize()
            assert (await session.next_items()).num_items == 2

    await asyncio.gather(browse(0), browse(1))
    for index, connection in enumerate(connections):
        assert all(
            command.startswith(f"EVENT S[{index + 4}]!")
            for command in connection.commands
        )
        assert connection.close_calls == 1
