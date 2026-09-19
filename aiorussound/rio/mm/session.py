"""Controller-routed Russound Media Management sessions."""

from __future__ import annotations

import asyncio
import logging
import re
from abc import ABC, abstractmethod
from asyncio import Future, Task
from collections.abc import Callable
from typing import Literal, Protocol, Self

from aiorussound.connection import RussoundConnectionHandler
from aiorussound.const import TIMEOUT
from aiorussound.exceptions import (
    CommandError,
    MediaManagementInitializationTimeoutError,
    RussoundError,
)
from .models import MediaManagementMenuPage

DEFAULT_MEDIA_MANAGEMENT_PAGE_SIZE = 100
DEFAULT_MEDIA_MANAGEMENT_KEEP_ALIVE_INTERVAL = 45.0
MediaManagementSelectOption = Literal["default", "norestore"]
SOURCE_INITIALIZATION_ATTEMPTS = 2

_CONTROLLER_ZONE_RE = re.compile(r"^C\[\d+\]\.Z\[\d+\]$")
_LOGGER = logging.getLogger(__package__)


class MediaManagementClient(Protocol):
    """RIO client surface used by a Media Management session."""

    async def connect(self) -> None:
        """Connect to the RIO controller."""

    async def request(self, cmd: str) -> str:
        """Send a RIO command and wait for its response."""

    async def _acquire_media_management_session(
        self, session: MediaManagementSession
    ) -> None:
        """Wait for exclusive access to the shared Media Management session."""

    def _unregister_media_management_session(
        self, session: MediaManagementSession
    ) -> None:
        """Unregister an active Media Management session."""


class _MediaManagementNavigation(ABC):
    """Navigation shared by controller and Source Edition sessions."""

    _current_page: MediaManagementMenuPage | None
    _command_lock: asyncio.Lock

    @property
    def current_page(self) -> MediaManagementMenuPage | None:
        """Return the most recently received Media Management menu page."""
        return self._current_page

    async def start_item(self, item_id: int) -> None:
        """Set the absolute menu position for later item pagination.

        This is available only because the session is configured with
        ``MMIndex ABSOLUTE``.
        """
        await self._send_event("MMStartItem", _menu_item_index(item_id))

    async def next_items(self) -> MediaManagementMenuPage:
        """Return the next page in the current menu."""
        return await self._request_menu_page("MMNextItems")

    async def previous_items(self) -> MediaManagementMenuPage:
        """Return the previous page in the current menu."""
        return await self._request_menu_page("MMPrevItems")

    async def previous_screen(
        self, *, expect_page: bool = True
    ) -> MediaManagementMenuPage | None:
        """Navigate to the previous MM screen.

        Set ``expect_page`` to ``False`` when the caller expects an info or
        now-playing screen rather than a menu.
        """
        return await self._send_event("MMPrevScreen", expect_page=expect_page)

    async def select_item(
        self,
        item_id: int,
        *,
        select_option: MediaManagementSelectOption | None = None,
        expect_page: bool = True,
    ) -> MediaManagementMenuPage | None:
        """Select a menu item from the current page.

        ``select_option`` is sent immediately before ``MMSelectItem`` while
        retaining the session command lock, as required by the RIO protocol.
        For a playable leaf item, set ``expect_page`` to ``False`` because the
        device transitions to its now-playing screen instead of returning a
        menu page.
        """
        item_index = _menu_item_index(item_id)
        if select_option not in (None, "default", "norestore"):
            raise ValueError("select_option must be 'default' or 'norestore'")

        async with self._command_lock:
            if select_option is not None:
                await self._send_event_locked("MMSelectOption", select_option)
            return await self._send_event_locked(
                "MMSelectItem", item_index, expect_page=expect_page
            )

    async def open_item_context_menu(self, item_id: int) -> MediaManagementMenuPage:
        """Return the context menu for an item marked as having one."""
        return await self._request_menu_page(
            "MMItemContextMenu", _menu_item_index(item_id)
        )

    async def open_context_menu(self) -> MediaManagementMenuPage:
        """Return the context menu for the current now-playing item."""
        return await self._request_menu_page("MMContextMenu")

    async def _send_event(
        self, event_name: str, *args: str, expect_page: bool = False
    ) -> MediaManagementMenuPage | None:
        """Serialize an MM EVENT and wait for its response."""
        async with self._command_lock:
            return await self._send_event_locked(
                event_name, *args, expect_page=expect_page
            )

    async def _request_menu_page(
        self, event_name: str, *args: str
    ) -> MediaManagementMenuPage:
        """Send a navigation event that must produce a menu page."""
        page = await self._send_event(event_name, *args, expect_page=True)
        if page is None:
            raise RussoundError(f"{event_name} did not return a menu page")
        return page

    @abstractmethod
    async def _send_event_locked(
        self, event_name: str, *args: str, expect_page: bool = False
    ) -> MediaManagementMenuPage | None:
        """Send an event through the session transport with its lock held."""


class MediaManagementSession(_MediaManagementNavigation):
    """A controller-routed Media Management session on a RIO connection.

    The RIO protocol permits one Media Management session per connection. A
    session therefore shares the client's established TCP or serial connection
    and receives JSON page notifications through the client's consumer.
    """

    def __init__(
        self,
        client: MediaManagementClient,
        zone_device_str: str,
        *,
        page_size: int = DEFAULT_MEDIA_MANAGEMENT_PAGE_SIZE,
        keep_alive_interval: float = DEFAULT_MEDIA_MANAGEMENT_KEEP_ALIVE_INTERVAL,
    ) -> None:
        """Initialize the session."""
        if not _CONTROLLER_ZONE_RE.match(zone_device_str):
            raise ValueError(
                "Media Management sessions must target a controller zone, such as C[1].Z[1]"
            )
        if not 1 <= page_size <= 255:
            raise ValueError("Media Management page size must be between 1 and 255")
        if keep_alive_interval <= 0:
            raise ValueError("Media Management keep-alive interval must be positive")

        self._client = client
        self._zone_device_str = zone_device_str
        self._page_size = page_size
        self._keep_alive_interval = keep_alive_interval
        self._command_lock = asyncio.Lock()
        self._keep_alive_task: Task[None] | None = None
        self._page_future: Future[MediaManagementMenuPage] | None = None
        self._current_page: MediaManagementMenuPage | None = None
        self._is_connected = False

    async def __aenter__(self) -> Self:
        """Connect the client and register the Media Management session."""
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        """Close the Media Management session."""
        await self.close()

    @property
    def is_connected(self) -> bool:
        """Return whether this session is registered with its client."""
        return self._is_connected

    async def connect(self) -> None:
        """Connect the RIO client and register this session."""
        if self.is_connected:
            return
        await self._client.connect()
        await self._client._acquire_media_management_session(self)
        self._is_connected = True

    async def initialize(self) -> MediaManagementMenuPage:
        """Configure a JSON session and return the top-level Media Management page."""
        await self.connect()
        async with self._command_lock:
            try:
                await self._send_event_locked("MMVerbosity", "2")
            except CommandError as error:
                if "Rio Session not initialized to controller/zone/source" not in str(
                    error
                ):
                    raise
                # After MMClose, some controllers require MMInit before accepting
                # configuration again. Consume that menu before requesting a fresh
                # page with this session's settings on the same shared connection.
                await self._send_event_locked("MMInit", expect_page=True)
                await self._send_event_locked("MMVerbosity", "2")
            await self._send_event_locked("MMIndex", "ABSOLUTE")
            await self._send_event_locked("MMMaxItems", str(self._page_size))
            await self._send_event_locked("MMFormat", "JSON")
            page = await self._send_event_locked("MMInit", expect_page=True)

        if page is None:
            raise RussoundError(
                "Media Management initialization did not return a menu page"
            )

        if self._keep_alive_task is None or self._keep_alive_task.done():
            self._keep_alive_task = asyncio.create_task(self._keep_alive())
        return page

    async def close(self) -> None:
        """Close the Media Management session without closing the client connection."""
        if self.is_connected:
            try:
                await self._send_event("MMClose")
            except (CommandError, RussoundError, TimeoutError):
                _LOGGER.debug("Unable to close Media Management session cleanly")

        if self._keep_alive_task is not None and not self._keep_alive_task.done():
            self._keep_alive_task.cancel()
        if self._keep_alive_task is not None:
            try:
                await self._keep_alive_task
            except asyncio.CancelledError:
                pass

        self._fail_pending(RussoundError("Media Management session closed"))
        if self.is_connected:
            self._client._unregister_media_management_session(self)
            self._is_connected = False

    async def _send_event_locked(
        self, event_name: str, *args: str, expect_page: bool = False
    ) -> MediaManagementMenuPage | None:
        """Send an MM EVENT while the command lock is held."""
        if not self.is_connected:
            raise RussoundError("Media Management session is not connected")

        page_future: Future[MediaManagementMenuPage] | None = None
        if expect_page:
            page_future = asyncio.get_running_loop().create_future()
        self._page_future = page_future

        command = _event_command(self._zone_device_str, event_name, *args)
        try:
            await asyncio.wait_for(self._client.request(command), timeout=TIMEOUT)
            if page_future is not None:
                return await asyncio.wait_for(page_future, timeout=TIMEOUT)
            return None
        finally:
            if self._page_future is page_future:
                self._page_future = None

    def _handle_page(self, page: MediaManagementMenuPage) -> None:
        """Deliver a Media Management page from the shared client consumer."""
        self._current_page = page
        if self._page_future is not None and not self._page_future.done():
            self._page_future.set_result(page)

    def _handle_error(self, error: CommandError) -> None:
        """Fail a pending page request from the shared client consumer."""
        if self._page_future is not None and not self._page_future.done():
            self._page_future.set_exception(error)

    def _fail_pending(self, error: RussoundError) -> None:
        """Fail outstanding waiters when the session closes."""
        if self._page_future is not None and not self._page_future.done():
            self._page_future.set_exception(error)

    async def _keep_alive(self) -> None:
        """Keep an initialized session alive before the device's one-minute timeout."""
        try:
            while True:
                await asyncio.sleep(self._keep_alive_interval)
                await self._send_event("MMKeepAlive")
        except asyncio.CancelledError:
            raise
        except (CommandError, RussoundError, TimeoutError):
            _LOGGER.warning("Media Management keep-alive failed")


def _event_command(zone_device_str: str, event_name: str, *args: str) -> str:
    """Build a controller-routed Media Management EVENT command."""
    arguments = f" {' '.join(args)}" if args else ""
    return f"EVENT {zone_device_str}!{event_name}{arguments}"


def _menu_item_index(item_id: int) -> str:
    """Validate and format RIO's one-based 32-bit menu item index."""
    if not 1 <= item_id <= 2**32:
        raise ValueError("Media Management item id must be between 1 and 2^32")
    return str(item_id)


class SourceEditionMediaManagementSession(_MediaManagementNavigation):
    """A short-lived TCP session addressed to one Source Edition streamer."""

    def __init__(
        self,
        connection_factory: Callable[[], RussoundConnectionHandler],
        source_id: int,
        *,
        page_size: int = DEFAULT_MEDIA_MANAGEMENT_PAGE_SIZE,
    ) -> None:
        """Initialize a source-addressed Media Management session."""
        if not 1 <= source_id <= 255:
            raise ValueError("Media Management source_id must be between 1 and 255")
        if not 1 <= page_size <= 255:
            raise ValueError("Media Management page size must be between 1 and 255")
        self._connection_factory = connection_factory
        self._source_device_str = f"S[{source_id}]"
        self._current_page: MediaManagementMenuPage | None = None
        self._page_size = page_size
        self._connection: RussoundConnectionHandler | None = None
        self._consumer_task: Task[None] | None = None
        self._keep_alive_task: Task[None] | None = None
        self._response_future: Future[None] | None = None
        self._page_future: Future[MediaManagementMenuPage] | None = None
        self._command_lock = asyncio.Lock()

    async def __aenter__(self) -> Self:
        """Enter the source session context."""
        return self

    async def __aexit__(self, *_: object) -> None:
        """Close the source session context."""
        await self.close()

    async def initialize(self) -> MediaManagementMenuPage:
        """Configure the streamer session and return its top-level page."""
        for attempt in range(SOURCE_INITIALIZATION_ATTEMPTS):
            try:
                page = await self._initialize_once()
                break
            except MediaManagementInitializationTimeoutError:
                if attempt + 1 == SOURCE_INITIALIZATION_ATTEMPTS:
                    raise
                _LOGGER.warning(
                    "Media Management initialization for %s was acknowledged without "
                    "a menu page; retrying on a fresh TCP connection",
                    self._source_device_str,
                )
                await self._close_connection()
        else:
            raise AssertionError("Media Management initialization attempts exhausted")

        self._keep_alive_task = asyncio.create_task(self._keep_alive())
        return page

    async def _initialize_once(self) -> MediaManagementMenuPage:
        """Initialize one fresh Source Edition socket session."""
        await self._open()
        async with self._command_lock:
            await self._send_event_locked("MMVerbosity", "2")
            await self._send_event_locked("MMIndex", "ABSOLUTE")
            await self._send_event_locked("MMMaxItems", str(self._page_size))
            await self._send_event_locked("MMFormat", "JSON")
            page = await self._send_event_locked("MMInit", expect_page=True)
        if page is None:
            raise RussoundError(
                "Media Management initialization did not return a menu page"
            )
        return page

    async def close(self) -> None:
        """End the source session and release its dedicated socket."""
        if (
            self._connection is not None
            and self._consumer_task is not None
            and not self._consumer_task.done()
        ):
            try:
                await self._send_event("MMClose")
            except (CommandError, RussoundError, TimeoutError, OSError):
                _LOGGER.debug("Unable to close Media Management session cleanly")
        if self._keep_alive_task is not None and not self._keep_alive_task.done():
            self._keep_alive_task.cancel()
        if self._keep_alive_task is not None:
            try:
                await self._keep_alive_task
            except asyncio.CancelledError:
                pass
        await self._close_connection()

    async def _open(self) -> None:
        await self._close_connection()
        self._connection = self._connection_factory()
        await self._connection.connect()
        if self._connection.reader is None:
            raise RussoundError("Media Management connection did not provide a reader")
        self._consumer_task = asyncio.create_task(self._consume())

    async def _send_event_locked(
        self, event_name: str, *args: str, expect_page: bool = False
    ) -> MediaManagementMenuPage | None:
        if self._connection is None:
            raise RussoundError("Media Management session is not connected")
        self._response_future = asyncio.get_running_loop().create_future()
        self._page_future = (
            asyncio.get_running_loop().create_future() if expect_page else None
        )
        command = _event_command(self._source_device_str, event_name, *args)
        try:
            await self._connection.write_str(command)
            await asyncio.wait_for(self._response_future, timeout=TIMEOUT)
            if self._page_future is not None:
                try:
                    return await asyncio.wait_for(self._page_future, timeout=TIMEOUT)
                except TimeoutError as err:
                    if event_name == "MMInit":
                        raise MediaManagementInitializationTimeoutError(
                            self._source_device_str
                        ) from err
                    raise
            return None
        finally:
            self._response_future = None
            self._page_future = None

    async def _consume(self) -> None:
        from aiorussound.rio.client import RussoundRIOClient

        assert self._connection is not None and self._connection.reader is not None
        try:
            async for raw_message in self._connection.reader:
                message = RussoundRIOClient.process_response(raw_message)
                if message is None:
                    continue
                if message.type == "S" and self._response_future is not None:
                    if not self._response_future.done():
                        self._response_future.set_result(None)
                elif message.type == "E":
                    error = CommandError(
                        message.value or "Media Management command failed"
                    )
                    if (
                        self._response_future is not None
                        and not self._response_future.done()
                    ):
                        self._response_future.set_exception(error)
                    elif self._page_future is not None and not self._page_future.done():
                        self._page_future.set_exception(error)
                if message.media_management_page is not None:
                    self._current_page = message.media_management_page
                    if self._page_future is not None and not self._page_future.done():
                        self._page_future.set_result(message.media_management_page)
        finally:
            if self._response_future is not None and not self._response_future.done():
                self._response_future.set_exception(
                    RussoundError("Media Management connection closed")
                )
            elif self._page_future is not None and not self._page_future.done():
                self._page_future.set_exception(
                    RussoundError("Media Management connection closed")
                )

    async def _close_connection(self) -> None:
        if self._consumer_task is not None and not self._consumer_task.done():
            self._consumer_task.cancel()
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass
        self._consumer_task = None
        if self._connection is not None:
            await self._connection.close()
        self._connection = None

    async def _keep_alive(self) -> None:
        try:
            while True:
                await asyncio.sleep(DEFAULT_MEDIA_MANAGEMENT_KEEP_ALIVE_INTERVAL)
                await self._send_event("MMKeepAlive")
        except asyncio.CancelledError:
            raise
        except (CommandError, RussoundError, TimeoutError):
            _LOGGER.warning("Media Management keep-alive failed")
