"""Tests for controller-routed RIO Media Management support."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import Mock

import pytest

from aiorussound.connection import (
    RussoundConnectionHandler,
    RussoundSerialConnectionHandler,
    RussoundTcpConnectionHandler,
)
from aiorussound.const import SOURCE_EDITION_PORT
from aiorussound.exceptions import (
    CommandError,
    MediaManagementInitializationTimeoutError,
)
from aiorussound.rio.mm import session as media_management
from aiorussound.rio.client import RussoundRIOClient
from aiorussound.rio.mm import (
    MediaManagementMenuPage,
    MediaManagementSession,
    SourceEditionMediaManagementSession,
)
from aiorussound.rio.models import SourceType

MENU_PAGE = json.dumps(
    {
        "totalItems": 2,
        "numItems": 2,
        "menuItems": [
            {
                "id": 1,
                "text": "Tidal",
                "isFirst": True,
                "isLast": False,
                "isMenu": True,
                "BOT": True,
                "EOT": False,
                "attributes": "BFM",
            },
            {
                "id": 2,
                "text": "Station One",
                "isFirst": False,
                "isLast": True,
                "isMenu": False,
                "BOT": False,
                "EOT": True,
                "value": "Live",
                "imgURL": "https://example.invalid/station.png",
                "uri": "spotify:station:1",
                "attributes": "ELI",
            },
        ],
    },
    separators=(",", ":"),
)


class FakeMediaManagementClient:
    """A shared RIO client that emits Media Management responses."""

    def __init__(
        self,
        *,
        fail_command: str | None = None,
        page_error_after_response: bool = False,
        page_commands: set[str] | None = None,
    ) -> None:
        self.commands: list[str] = []
        self.fail_command = fail_command
        self.page_error_after_response = page_error_after_response
        self.page_commands = page_commands or {"MMInit"}
        self.connected = False
        self.session: MediaManagementSession | None = None
        self._media_management_lock = asyncio.Lock()

    async def connect(self) -> None:
        self.connected = True

    async def request(self, cmd: str) -> str:
        self.commands.append(cmd)
        if self.fail_command is not None and cmd.endswith(self.fail_command):
            raise CommandError("unsupported command")
        if any(f"!{event_name}" in cmd for event_name in self.page_commands):
            assert self.session is not None
            if self.page_error_after_response:
                self.session._handle_error(CommandError("menu unavailable"))
            else:
                self.session._handle_page(MediaManagementMenuPage.from_json(MENU_PAGE))
        return ""

    async def _acquire_media_management_session(
        self, session: MediaManagementSession
    ) -> None:
        await self._media_management_lock.acquire()
        self.session = session

    def _unregister_media_management_session(
        self, session: MediaManagementSession
    ) -> None:
        if self.session is session:
            self.session = None
            self._media_management_lock.release()


class FakeReaderConnection(RussoundConnectionHandler):
    """A connection whose reader is controlled by a test."""

    async def connect(self) -> None:
        self.reader = asyncio.StreamReader()


class FakeSourceEditionConnection(FakeReaderConnection):
    """A source socket that acknowledges events and returns its menu page."""

    def __init__(self, *, missing_init_pages: int = 0) -> None:
        super().__init__()
        self.commands: list[str] = []
        self.missing_init_pages = missing_init_pages
        self.connect_calls = 0
        self.close_calls = 0

    async def connect(self) -> None:
        self.connect_calls += 1
        await super().connect()

    async def write_str(self, cmd: str) -> None:
        self.commands.append(cmd)
        assert self.reader is not None
        self.reader.feed_data(b"S\r\n")
        if cmd.endswith("MMInit") and self.missing_init_pages:
            self.missing_init_pages -= 1
        elif cmd.endswith("MMInit"):
            self.reader.feed_data(f"N {MENU_PAGE}\r\n".encode())

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


def test_processes_json_media_management_notification() -> None:
    """A JSON notification is converted to a typed menu page."""
    message = RussoundRIOClient.process_response(f"N {MENU_PAGE}\r\n".encode())

    assert message is not None
    assert message.media_management_page is not None
    page = message.media_management_page
    assert page.total_items == 2
    assert page.num_items == 2
    assert page.menu_items[0].item_id == 1
    assert page.menu_items[0].is_menu is True
    assert page.menu_items[1].image_url == "https://example.invalid/station.png"
    assert page.menu_items[1].uri == "spotify:station:1"


def test_ignores_malformed_media_management_notification() -> None:
    """A malformed page does not interrupt the protocol consumer."""
    message = RussoundRIOClient.process_response(
        b'N {"totalItems":1,"numItems":1,"menuItems":["not-an-object"]}\r\n'
    )

    assert message is not None
    assert message.media_management_page is None


@pytest.mark.asyncio
async def test_initializes_controller_json_session() -> None:
    """Initialize a controller-zone session using the documented command order."""
    client = FakeMediaManagementClient()
    session = MediaManagementSession(client, "C[1].Z[2]", page_size=25)

    page = await session.initialize()

    assert page.num_items == 2
    assert client.connected is True
    assert client.commands == [
        "EVENT C[1].Z[2]!MMVerbosity 2",
        "EVENT C[1].Z[2]!MMIndex ABSOLUTE",
        "EVENT C[1].Z[2]!MMMaxItems 25",
        "EVENT C[1].Z[2]!MMFormat JSON",
        "EVENT C[1].Z[2]!MMInit",
    ]

    await session.close()

    assert client.commands[-1] == "EVENT C[1].Z[2]!MMClose"
    assert client.connected is True
    assert client.session is None


@pytest.mark.asyncio
async def test_navigates_controller_menu_pages() -> None:
    """Navigation events return the typed JSON page for the active menu."""
    client = FakeMediaManagementClient(
        page_commands={
            "MMInit",
            "MMNextItems",
            "MMPrevItems",
            "MMPrevScreen",
            "MMSelectItem",
            "MMItemContextMenu",
            "MMContextMenu",
        }
    )
    session = MediaManagementSession(client, "C[1].Z[2]")

    await session.initialize()
    await session.start_item(20)
    assert (await session.next_items()).num_items == 2
    assert (await session.previous_items()).num_items == 2
    assert (await session.previous_screen()).num_items == 2
    assert (await session.select_item(2, select_option="norestore")).num_items == 2
    assert (await session.open_item_context_menu(2)).num_items == 2
    assert (await session.open_context_menu()).num_items == 2

    assert client.commands == [
        "EVENT C[1].Z[2]!MMVerbosity 2",
        "EVENT C[1].Z[2]!MMIndex ABSOLUTE",
        "EVENT C[1].Z[2]!MMMaxItems 100",
        "EVENT C[1].Z[2]!MMFormat JSON",
        "EVENT C[1].Z[2]!MMInit",
        "EVENT C[1].Z[2]!MMStartItem 20",
        "EVENT C[1].Z[2]!MMNextItems",
        "EVENT C[1].Z[2]!MMPrevItems",
        "EVENT C[1].Z[2]!MMPrevScreen",
        "EVENT C[1].Z[2]!MMSelectOption norestore",
        "EVENT C[1].Z[2]!MMSelectItem 2",
        "EVENT C[1].Z[2]!MMItemContextMenu 2",
        "EVENT C[1].Z[2]!MMContextMenu",
    ]
    assert session.current_page is not None

    await session.close()


@pytest.mark.asyncio
async def test_selects_playable_item_without_waiting_for_menu_page() -> None:
    """A playable selection may change to now-playing without JSON menu data."""
    client = FakeMediaManagementClient()
    session = MediaManagementSession(client, "C[1].Z[2]")

    await session.initialize()

    assert await session.select_item(2, expect_page=False) is None
    assert client.commands[-1] == "EVENT C[1].Z[2]!MMSelectItem 2"

    await session.close()


@pytest.mark.asyncio
async def test_propagates_media_management_command_error() -> None:
    """A command error fails the initializing call rather than timing out."""
    client = FakeMediaManagementClient(fail_command="MMFormat JSON")
    session = MediaManagementSession(client, "C[1].Z[2]")

    with pytest.raises(CommandError, match="unsupported command"):
        await session.initialize()

    await session.close()


@pytest.mark.asyncio
async def test_propagates_media_management_page_error_after_acknowledgement() -> None:
    """An error after MMInit's acknowledgement fails the expected page request."""
    client = FakeMediaManagementClient(page_error_after_response=True)
    session = MediaManagementSession(client, "C[1].Z[2]")

    with pytest.raises(CommandError, match="menu unavailable"):
        await session.initialize()

    await session.close()


@pytest.mark.asyncio
async def test_client_dispatches_media_management_notifications() -> None:
    """The client's shared consumer delivers JSON pages to the active session."""
    connection = FakeReaderConnection()
    await connection.connect()
    assert connection.reader is not None
    client = RussoundRIOClient(connection)
    session = Mock()
    client._media_management_session = session
    connection.reader.feed_data(f"N {MENU_PAGE}\r\n".encode())
    connection.reader.feed_eof()

    await client.consumer_handler(connection)

    page = MediaManagementMenuPage.from_json(MENU_PAGE)
    session._handle_page.assert_called_once_with(page)


@pytest.mark.asyncio
async def test_serial_client_creates_media_management_session() -> None:
    """Media Management sessions use the caller's serial RIO connection."""
    client = RussoundRIOClient(RussoundSerialConnectionHandler("COM1"))

    session = client.create_media_management_session("C[1].Z[1]")

    assert isinstance(session, MediaManagementSession)


@pytest.mark.asyncio
async def test_tcp_streamer_creates_source_edition_session() -> None:
    """TCP streamers use a dedicated Source Edition connection on port 9622."""
    client = RussoundRIOClient(RussoundTcpConnectionHandler("192.0.2.1"))

    session = client.create_media_management_session(
        "C[1].Z[1]",
        source_id=4,
        source_type=SourceType.RUSSOUND_MEDIA_STREAMER,
    )

    assert isinstance(session, SourceEditionMediaManagementSession)
    assert client.connection_handler.create_source_edition_connection().port == (
        SOURCE_EDITION_PORT
    )


@pytest.mark.asyncio
async def test_source_edition_initializes_with_source_addressed_events() -> None:
    """A dedicated source socket initializes one source-addressed MM session."""
    connection = FakeSourceEditionConnection()
    session = SourceEditionMediaManagementSession(lambda: connection, 4, page_size=25)

    page = await session.initialize()
    await session.close()

    assert page.num_items == 2
    assert connection.commands == [
        "EVENT S[4]!MMVerbosity 2",
        "EVENT S[4]!MMIndex ABSOLUTE",
        "EVENT S[4]!MMMaxItems 25",
        "EVENT S[4]!MMFormat JSON",
        "EVENT S[4]!MMInit",
        "EVENT S[4]!MMClose",
    ]


@pytest.mark.asyncio
async def test_source_edition_retries_after_acknowledged_missing_menu_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A source session retries once on a fresh socket when MMInit returns no page."""
    monkeypatch.setattr(media_management, "TIMEOUT", 0.01)
    connection = FakeSourceEditionConnection(missing_init_pages=1)
    session = SourceEditionMediaManagementSession(lambda: connection, 4)

    page = await session.initialize()

    assert page.num_items == 2
    assert connection.connect_calls == 2
    assert connection.close_calls == 1
    assert connection.commands.count("EVENT S[4]!MMInit") == 2
    await session.close()


@pytest.mark.asyncio
async def test_source_edition_reports_timeout_after_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unresponsive source reports a specific error after its one retry."""
    monkeypatch.setattr(media_management, "TIMEOUT", 0.01)
    connection = FakeSourceEditionConnection(missing_init_pages=2)
    session = SourceEditionMediaManagementSession(lambda: connection, 4)

    with pytest.raises(MediaManagementInitializationTimeoutError, match="S\\[4\\]"):
        await session.initialize()

    assert connection.connect_calls == 2
    assert connection.close_calls == 1
    assert connection.commands.count("EVENT S[4]!MMInit") == 2
    await session.close()


@pytest.mark.asyncio
async def test_serializes_shared_media_management_sessions() -> None:
    """A second session waits for the connection's active MM session to close."""
    client = FakeMediaManagementClient()
    first = MediaManagementSession(client, "C[1].Z[1]")
    second = MediaManagementSession(client, "C[1].Z[2]")
    await first.connect()
    second_connect = asyncio.create_task(second.connect())
    await asyncio.sleep(0)

    assert second_connect.done() is False

    await first.close()
    await second_connect

    assert second.is_connected is True

    await second.close()


@pytest.mark.parametrize("page_size", [0, 256])
def test_rejects_invalid_media_management_page_size(page_size: int) -> None:
    """The RIO protocol permits a page size from 1 through 255."""
    with pytest.raises(ValueError, match="between 1 and 255"):
        MediaManagementSession(
            FakeMediaManagementClient(), "C[1].Z[1]", page_size=page_size
        )


def test_rejects_non_controller_media_management_target() -> None:
    """The initial implementation intentionally supports only controller routing."""
    with pytest.raises(ValueError, match="controller zone"):
        MediaManagementSession(FakeMediaManagementClient(), "S[1]")


@pytest.mark.parametrize("item_id", [0, 2**32 + 1])
@pytest.mark.asyncio
async def test_rejects_out_of_range_menu_item_index(item_id: int) -> None:
    """MM menu item indices must stay within the documented protocol range."""
    session = MediaManagementSession(FakeMediaManagementClient(), "C[1].Z[1]")

    with pytest.raises(ValueError, match="between 1 and 2\\^32"):
        await session.start_item(item_id)


@pytest.mark.asyncio
async def test_rejects_invalid_select_option() -> None:
    """Only RIO's documented media selection options are accepted."""
    session = MediaManagementSession(FakeMediaManagementClient(), "C[1].Z[1]")

    with pytest.raises(ValueError, match="select_option"):
        await session.select_item(1, select_option="restore")  # type: ignore[arg-type]
