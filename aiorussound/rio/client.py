"""Asynchronous Python client for Russound RIO."""

from __future__ import annotations

import asyncio
import logging
from asyncio import Future, Task, AbstractEventLoop, Queue
from dataclasses import field, dataclass
from typing import Any, Callable, Coroutine, Optional

from mashumaro import field_options

from aiorussound.connection import (
    RussoundConnectionHandler,
    RussoundTcpConnectionHandler,
)
from aiorussound.const import (
    FLAGS_BY_VERSION,
    MAX_SOURCE,
    MINIMUM_API_SUPPORT,
    FeatureFlag,
    MAX_RNET_CONTROLLERS,
    KEEP_ALIVE_INTERVAL,
    TIMEOUT,
    CONTROLLER_TYPE_FIX_MAP,
    PRESET_COMPATIBLE_SOURCES,
    TOTAL_BANKS,
    TOTAL_PRESETS_PER_BANK,
    RESPONSE_REGEX,
)
from aiorussound.exceptions import (
    CommandError,
    UnsupportedFeatureError,
    RussoundError,
)
from aiorussound.rio.alarm import (
    AlarmSnapshot,
    AlarmTracker,
    AlarmTransition,
    read_zone_alarms,
    require_zone_alarm_support,
)
from aiorussound.rio.alarm_control import act_on_ringing_alarm, update_existing_alarm
from aiorussound.rio.alarm_lifecycle import NewAlarm, create_alarm, delete_alarm
from aiorussound.rio.alarm_options import AlarmOptions, read_alarm_options
from aiorussound.rio.favorites import (
    delete_system_favorite,
    delete_zone_favorite,
    discover_system_favorites,
    discover_zone_favorites,
    rename_system_favorite,
    restore_player_data,
    restore_system_favorite,
    restore_zone_favorite,
    save_system_favorite,
    save_zone_favorite,
)
from aiorussound.rio.models import (
    RussoundMessage,
    CallbackType,
    Source,
    SourceType,
    Zone,
    MessageType,
    PartyMode,
    RussoundFavorite,
)
from aiorussound.rio.mm import (
    MediaManagementMenuPage,
    MediaManagementSession,
    SourceEditionMediaManagementSession,
)
from aiorussound.util import (
    controller_device_str,
    is_feature_supported,
    is_fw_version_higher,
    source_device_str,
    zone_device_str,
    is_rnet_capable,
    get_max_zones,
    map_rio_to_dict,
)

_LOGGER = logging.getLogger(__package__)
_RECONNECT_DELAY = 0.5
_RECONNECT_SYNC_TIMEOUT = 120


class RussoundRIOClient:
    """Manages the RIO connection to a Russound device."""

    def __init__(self, connection_handler: RussoundConnectionHandler) -> None:
        """Initialize the Russound object using the event loop, host and port
        provided.
        """
        self.connection_handler = connection_handler
        self._loop: AbstractEventLoop = asyncio.get_running_loop()
        self._subscriptions: dict[str, Any] = {}
        self._alarm_trackers: dict[str, AlarmTracker] = {}
        self._alarm_observers: dict[str, set[Callable]] = {}
        self._alarm_watch_locks: dict[str, asyncio.Lock] = {}
        self._alarm_write_lock = asyncio.Lock()
        self._uncertain_alarm_actions: dict[str, int] = {}
        self.connect_result: Future | None = None
        self.connect_task: Task | None = None
        self._reconnect_task: Optional[Task] = None
        self._state_update_callbacks: list[Any] = []
        self.controllers: dict[int, Controller] = {}
        self.sources: dict[int, Source] = {}
        self.rio_version: str | None = None
        self.state = {}
        self._futures: Queue = Queue()
        self._media_management_session: MediaManagementSession | None = None
        self._media_management_lock = asyncio.Lock()
        self._attempt_reconnection = False
        self._do_state_update = False

    async def register_state_update_callbacks(self, callback: Any):
        """Register state update callback."""
        self._state_update_callbacks.append(callback)
        if self._do_state_update:
            await callback(self, CallbackType.STATE)

    def unregister_state_update_callbacks(self, callback: Any):
        """Unregister state update callback."""
        if callback in self._state_update_callbacks:
            self._state_update_callbacks.remove(callback)

    def clear_state_update_callbacks(self):
        """Clear state update callbacks."""
        self._state_update_callbacks.clear()

    async def do_state_update_callbacks(
        self, callback_type: CallbackType = CallbackType.STATE
    ):
        """Call state update callbacks."""
        if not self._state_update_callbacks:
            return
        callbacks = set()
        for callback in self._state_update_callbacks:
            callbacks.add(callback(self, callback_type))

        if callbacks:
            results = await asyncio.gather(*callbacks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    _LOGGER.error(
                        "Russound state callback failed",
                        exc_info=(type(result), result, result.__traceback__),
                    )

    async def request(self, cmd: str):
        _LOGGER.debug("Sending command '%s' to Russound client", cmd)
        future: Future = Future()
        await self._futures.put(future)
        try:
            await self.connection_handler.write_str(cmd)
        except Exception as ex:
            _ = await self._futures.get()
            future.set_exception(ex)
        return await future

    async def connect(self) -> None:
        """Connect to the controller and start processing responses."""
        if self._reconnect_task is None or self._reconnect_task.done():
            self.connect_result = self._loop.create_future()
            self._reconnect_task = asyncio.create_task(
                self._reconnect_handler(self.connect_result)
            )
        return await self.connect_result

    async def disconnect(self) -> None:
        """Disconnect from the Russound controller."""
        self._attempt_reconnection = False
        if self._reconnect_task is not None and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
        if self.connect_result is not None and not self.connect_result.done():
            self.connect_result.cancel()

    def is_connected(self) -> bool:
        """Return True if device is connected."""
        return self.connect_task is not None and not self.connect_task.done()

    async def _reconnect_handler(self, res):
        reconnect_delay = _RECONNECT_DELAY
        while True:
            try:
                self.connect_task = asyncio.create_task(self._connect_handler(res))
                await self.connect_task
            except Exception as ex:
                _LOGGER.error(ex)
                pass
            await self.do_state_update_callbacks(CallbackType.CONNECTION)
            if not self._attempt_reconnection:
                _LOGGER.debug(
                    "Failed to connect to device on initial pass, skipping reconnect."
                )
                break
            reconnect_delay = min(reconnect_delay * 2, 30)
            _LOGGER.debug(
                f"Attempting reconnection to Russound device in {reconnect_delay} seconds..."
            )
            await asyncio.sleep(reconnect_delay)

    async def _connect_handler(self, res):
        handler_tasks = set()
        try:
            self._do_state_update = False
            async with asyncio.timeout(TIMEOUT):
                await self.connection_handler.connect()
            handler_tasks.add(
                asyncio.create_task(self.consumer_handler(self.connection_handler))
            )
            async with asyncio.timeout(TIMEOUT):
                self.rio_version = await self.request("VERSION")
            if not is_fw_version_higher(self.rio_version, MINIMUM_API_SUPPORT):
                raise UnsupportedFeatureError(
                    f"Russound RIO API v{self.rio_version} is not supported. The minimum "
                    f"supported version is v{MINIMUM_API_SUPPORT}"
                )
            _LOGGER.info("Connected (Russound RIO v%s)", self.rio_version)
            # Fetch parent controller
            async with asyncio.timeout(TIMEOUT):
                parent_controller = await self._load_controller(1)
            if not parent_controller:
                raise RussoundError("No primary controller found.")

            self.controllers[1] = parent_controller

            # Only search for daisy-chained controllers if the parent supports RNET
            if is_rnet_capable(parent_controller.controller_type):
                for controller_id in range(2, MAX_RNET_CONTROLLERS + 1):
                    async with asyncio.timeout(TIMEOUT):
                        controller = await self._load_controller(controller_id)
                    if controller:
                        self.controllers[controller_id] = controller

            reconnecting = self._attempt_reconnection
            if reconnecting:
                async with asyncio.timeout(_RECONNECT_SYNC_TIMEOUT):
                    await self.load_zone_source_metadata()

            for zone in tuple(self._alarm_observers):
                try:
                    async with asyncio.timeout(TIMEOUT):
                        await require_zone_alarm_support(self)
                        await self._start_alarm_watch(zone)
                except RussoundError:
                    _LOGGER.warning("Unable to restore alarm watch for %s", zone)

            self._do_state_update = True
            self._attempt_reconnection = True
            if reconnecting:
                await self.do_state_update_callbacks(CallbackType.CONNECTION)
            if not res.done():
                res.set_result(True)
            handler_tasks.add(asyncio.create_task(self._keep_alive()))
            await asyncio.wait(handler_tasks, return_when=asyncio.FIRST_COMPLETED)
        except Exception as ex:
            if not res.done():
                res.set_exception(ex)
            if isinstance(ex, TimeoutError):
                _LOGGER.warning("Timed out establishing Russound session")
            else:
                _LOGGER.error(ex, exc_info=True)
        finally:
            self._invalidate_alarm_trackers()
            for task in handler_tasks:
                if not task.done():
                    task.cancel()

            while not self._futures.empty():
                future = await self._futures.get()
                future.cancel()

            self._do_state_update = False

            closeout = set()
            closeout.update(handler_tasks)

            if closeout:
                closeout_task = asyncio.create_task(asyncio.wait(closeout))
                while not closeout_task.done():
                    try:
                        await asyncio.shield(closeout_task)
                    except asyncio.CancelledError:
                        pass
            try:
                async with asyncio.timeout(TIMEOUT):
                    await self.connection_handler.close()
            except (OSError, TimeoutError):
                _LOGGER.debug("Unable to close Russound connection cleanly", exc_info=True)

    async def load_zone_source_metadata(self) -> None:
        """Fetches and subscribes to all the zone and source metadata"""

        self._do_state_update = False
        subscriptions = {"System": self._async_handle_system}

        # Load source structure
        for source_id in range(1, MAX_SOURCE):
            try:
                device_str = source_device_str(source_id)
                name = await self.get_variable(device_str, "name")
                if name:
                    subscriptions[device_str] = self._async_handle_source
            except CommandError:
                break

        for controller_id, controller in self.controllers.items():
            for zone_id in range(1, get_max_zones(controller.controller_type) + 1):
                try:
                    device_str = zone_device_str(controller_id, zone_id)
                    name = await self.get_variable(device_str, "name")
                    if name:
                        subscriptions[device_str] = self._async_handle_zone
                except CommandError:
                    break

        subscribe_tasks = [
            asyncio.create_task(self.subscribe(callback, branch))
            for branch, callback in subscriptions.items()
        ]
        try:
            await asyncio.gather(*subscribe_tasks)
        finally:
            for task in subscribe_tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*subscribe_tasks, return_exceptions=True)

        if is_feature_supported(
            self.rio_version, FeatureFlag.SUPPORT_ZONE_SOURCE_EXCLUSION
        ):
            _LOGGER.debug(
                "Zone source exclusion is supported. Fetching excluded sources."
            )
            await self._load_zone_source_exclusion()
            # Reload zones from state
            await self._async_handle_zone()

        _LOGGER.debug("Fetching source preset metadata.")
        await self._load_source_presets()
        await self._async_handle_source()

        # Delay to ensure async TTL
        await asyncio.sleep(0.5)
        self._do_state_update = True
        await self.do_state_update_callbacks(CallbackType.STATE)

    @staticmethod
    def process_response(res: bytes) -> Optional[RussoundMessage]:
        """Process an incoming RIO response into a structured message."""
        try:
            str_res = (
                res.decode(encoding="iso-8859-1")
                .encode(encoding="utf-8")
                .decode(encoding="utf-8")
                .strip()
            )
        except UnicodeDecodeError as err:
            _LOGGER.warning("Failed to decode Russound response %s: %s", res, err)
            return None

        if not str_res:
            return None
        if str_res.startswith("{"):
            return RussoundRIOClient._media_management_message(
                MessageType.NOTIFICATION, str_res
            )

        tag = str_res[0].upper()
        payload = str_res[1:].lstrip()
        if tag == MessageType.ERROR:
            _LOGGER.debug("Device responded with error: %s", payload)
            return RussoundMessage(tag, value=payload)
        if payload.startswith("{"):
            return RussoundRIOClient._media_management_message(tag, payload)
        if tag == MessageType.STATE and not payload:
            return RussoundMessage(MessageType.STATE)

        match = RESPONSE_REGEX.match(payload)
        if not match:
            return RussoundMessage(tag)
        value = match.group(3)
        # Alarm GET values contain JSON with unescaped interior quotes.
        if (
            match.group(1)
            and match.group(1).endswith(".alarm")
            and match.group(2) in {"status", "option", "config"}
            and value == "{"
            and payload.endswith('"')
        ):
            value = payload[match.start(3) : -1]
        value = None if not value or value == "------" else value
        return RussoundMessage(tag, match.group(1) or None, match.group(2), value)

    @staticmethod
    def _media_management_message(tag: str, payload: str) -> RussoundMessage:
        """Create a message containing a parsed Media Management page."""
        try:
            page = MediaManagementMenuPage.from_json(payload)
        except (TypeError, ValueError):
            _LOGGER.warning("Failed to parse Media Management JSON notification")
            return RussoundMessage(tag)
        return RussoundMessage(tag, media_management_page=page)

    def create_media_management_session(
        self,
        zone_device_str: str,
        *,
        page_size: int = 100,
        source_id: int | None = None,
        source_type: SourceType | None = None,
    ) -> MediaManagementSession | SourceEditionMediaManagementSession:
        """Create a Media Management session suited to the active transport."""
        if (
            isinstance(self.connection_handler, RussoundTcpConnectionHandler)
            and source_id is not None
            and source_type == SourceType.RUSSOUND_MEDIA_STREAMER
        ):
            return SourceEditionMediaManagementSession(
                self.connection_handler.create_source_edition_connection,
                source_id,
                page_size=page_size,
            )
        return MediaManagementSession(self, zone_device_str, page_size=page_size)

    async def _acquire_media_management_session(
        self, session: MediaManagementSession
    ) -> None:
        """Wait for exclusive access to the connection's MM session state."""
        await self._media_management_lock.acquire()
        self._media_management_session = session

    def _unregister_media_management_session(
        self, session: MediaManagementSession
    ) -> None:
        """Clear the active Media Management session."""
        if self._media_management_session is session:
            self._media_management_session = None
            self._media_management_lock.release()

    async def get_system_favorites(
        self, *, include_player_data: bool = False
    ) -> tuple[RussoundFavorite, ...]:
        """Return valid system favorites available from the RIO controller."""
        return await discover_system_favorites(
            self, include_player_data=include_player_data
        )

    async def get_zone_alarms(self, zone_device_str: str) -> AlarmSnapshot:
        """Read the controller's current alarms for a zone."""
        return await read_zone_alarms(self, zone_device_str)

    async def get_zone_alarm_options(self, zone_device_str: str) -> AlarmOptions:
        """Read the sound options advertised for a zone."""
        return await read_alarm_options(self, zone_device_str)

    async def create_zone_alarm(self, zone: str, alarm: NewAlarm) -> AlarmSnapshot:
        """Create a zone alarm after checking the target ID is free."""
        return await create_alarm(
            self, zone, alarm, self._alarm_write_lock, self._uncertain_alarm_actions
        )

    async def delete_zone_alarm(self, zone: str, alarm_id: int) -> AlarmSnapshot:
        """Delete one inactive zone alarm and verify readback."""
        return await delete_alarm(
            self, zone, alarm_id, self._alarm_write_lock, self._uncertain_alarm_actions
        )

    async def update_zone_alarm(
        self,
        zone: str,
        alarm_id: int,
        *,
        minute: int | None = None,
        weekdays: tuple[str, ...] | None = None,
        once: bool | None = None,
        enabled: bool | None = None,
        name: str | None = None,
        sound_type: str | None = None,
        source_id: int | None = None,
        favorite_id: int | None = None,
        chime_id: int | None = None,
        volume: int | None = None,
        ramp_volume: bool | None = None,
        duration: int | None = None,
        snooze_minutes: int | None = None,
        shuffle: bool | None = None,
        repeat: bool | None = None,
    ) -> AlarmSnapshot:
        """Update an existing alarm and return verified controller readback."""
        return await update_existing_alarm(
            self,
            zone,
            alarm_id,
            self._alarm_write_lock,
            uncertain=self._uncertain_alarm_actions,
            minute=minute,
            weekdays=weekdays,
            once=once,
            enabled=enabled,
            name=name,
            sound_type=sound_type,
            source_id=source_id,
            favorite_id=favorite_id,
            chime_id=chime_id,
            volume=volume,
            ramp_volume=ramp_volume,
            duration=duration,
            snooze_minutes=snooze_minutes,
            shuffle=shuffle,
            repeat=repeat,
        )

    async def snooze_zone_alarm(self, zone: str, alarm_id: int) -> AlarmSnapshot:
        """Snooze the uniquely ringing alarm and confirm its state."""
        return await act_on_ringing_alarm(
            self,
            zone,
            alarm_id,
            "snooze",
            self._alarm_write_lock,
            self._uncertain_alarm_actions,
        )

    async def dismiss_zone_alarm(self, zone: str, alarm_id: int) -> AlarmSnapshot:
        """Dismiss the uniquely ringing alarm and confirm its state."""
        return await act_on_ringing_alarm(
            self,
            zone,
            alarm_id,
            "dismiss",
            self._alarm_write_lock,
            self._uncertain_alarm_actions,
        )

    async def _start_alarm_watch(self, zone: str) -> None:
        """An already watched zone may not send a second initial notification."""
        await self.request(f"WATCH {zone} ON")
        tracker = self._alarm_trackers.get(zone)
        if tracker is not None and tracker.snapshot is None:
            value = await self.get_variable(zone, "alarm.status")
            # A live notification during the read takes precedence.
            if self._alarm_trackers.get(zone) is tracker and tracker.snapshot is None:
                self._handle_alarm_notification(f"{zone}.alarm", value)

    async def watch_zone_alarms(
        self,
        zone: str,
        callback: Callable[[AlarmSnapshot | None, tuple[AlarmTransition, ...]], None],
    ) -> Callable[[], None]:
        """Observe zone alarm snapshots; callback receives None when unavailable.

        Callbacks must be synchronous and non-blocking. The returned function
        removes this observer without turning off the shared zone watch.
        """
        async with self._alarm_watch_locks.setdefault(zone, asyncio.Lock()):
            tracker = self._alarm_trackers.get(zone)
            if tracker is None:
                tracker = AlarmTracker(zone)
            if not self.is_connected():
                raise RussoundError("Connect before watching zone alarms")
            first = zone not in self._alarm_observers
            if first:
                await require_zone_alarm_support(self)
            self._alarm_trackers[zone] = tracker
            self._alarm_observers.setdefault(zone, set()).add(callback)
            if first:
                try:
                    await self._start_alarm_watch(zone)
                except BaseException:
                    self._alarm_observers.pop(zone, None)
                    self._alarm_trackers.pop(zone, None)
                    raise
            elif tracker.snapshot is not None:
                self._loop.call_soon(
                    self._call_alarm_observer, callback, tracker.snapshot, ()
                )

        def unsubscribe() -> None:
            observers = self._alarm_observers.get(zone)
            if observers is not None:
                observers.discard(callback)
                if not observers:
                    self._alarm_observers.pop(zone, None)
                    self._alarm_trackers.pop(zone, None)

        return unsubscribe

    @staticmethod
    def _call_alarm_observer(
        callback: Callable,
        snapshot: AlarmSnapshot | None,
        changes: tuple[AlarmTransition, ...],
    ) -> None:
        try:
            callback(snapshot, changes)
        except Exception:
            _LOGGER.exception("Alarm observer failed")

    def _notify_alarm_observers(
        self,
        zone: str,
        snapshot: AlarmSnapshot | None,
        changes: tuple[AlarmTransition, ...],
    ) -> None:
        for callback in tuple(self._alarm_observers.get(zone, ())):
            self._loop.call_soon(self._call_alarm_observer, callback, snapshot, changes)

    def _invalidate_alarm_trackers(self) -> None:
        for zone, tracker in self._alarm_trackers.items():
            tracker.invalidate()
            self._notify_alarm_observers(zone, None, ())

    def _handle_alarm_notification(self, branch: str, value: str | None) -> None:
        zone = branch.removesuffix(".alarm")
        tracker = self._alarm_trackers.get(zone)
        if tracker is None:
            return
        previous = tracker.snapshot
        try:
            changes = tracker.update(value) if value is not None else None
            if changes is None:
                raise RussoundError("Empty alarm status")
        except RussoundError:
            tracker.invalidate()
            self._notify_alarm_observers(zone, None, ())
            return
        if (
            changes
            or previous is None
            or previous.raw_json != tracker.snapshot.raw_json
        ):
            self._notify_alarm_observers(zone, tracker.snapshot, changes)

    async def get_zone_favorites(
        self, zone_device_str: str, *, include_player_data: bool = False
    ) -> tuple[RussoundFavorite, ...]:
        """Return valid favorites stored for a controller-routed zone."""
        return await discover_zone_favorites(
            self, zone_device_str, include_player_data=include_player_data
        )

    async def rename_system_favorite(self, favorite_id: int, name: str) -> str:
        """Rename a system favorite."""
        return await rename_system_favorite(self, favorite_id, name)

    async def consumer_handler(self, handler: RussoundConnectionHandler):
        """Callback consumer handler."""
        try:
            async for raw_msg in handler.reader:
                msg = self.process_response(raw_msg)
                if msg:
                    _LOGGER.debug(f"recv ({msg})")
                    if msg.type == "S" and not self._futures.empty():
                        future: Future = await self._futures.get()
                        if not future.done():
                            future.set_result(msg.value)
                    elif msg.type == "E" and not self._futures.empty():
                        future: Future = await self._futures.get()
                        if not future.done():
                            future.set_exception(
                                CommandError(msg.value or "RIO command failed")
                            )
                    elif msg.type == "E" and self._media_management_session is not None:
                        self._media_management_session._handle_error(
                            CommandError(msg.value or "Media Management command failed")
                        )
                    if (
                        msg.media_management_page is not None
                        and self._media_management_session is not None
                    ):
                        self._media_management_session._handle_page(
                            msg.media_management_page
                        )
                    if msg.branch and msg.leaf and msg.type == "N":
                        map_rio_to_dict(self.state, msg.branch, msg.leaf, msg.value)
                        if msg.branch.endswith(".alarm") and msg.leaf == "status":
                            self._handle_alarm_notification(msg.branch, msg.value)
                        subscription = self._subscriptions.get(msg.branch)
                        if subscription:
                            await subscription()
        except (asyncio.CancelledError, OSError):
            pass

    async def _keep_alive(self) -> None:
        while True:
            await asyncio.sleep(KEEP_ALIVE_INTERVAL)
            _LOGGER.debug("Sending keep alive to device")
            try:
                async with asyncio.timeout(TIMEOUT):
                    await self.request("VERSION")
            except asyncio.TimeoutError:
                _LOGGER.warning("Keep alive request to the Russound device timed out")
                break
        _LOGGER.debug("Ending keep alive task to attempt reconnection")

    async def subscribe(self, callback: Any, branch: str) -> None:
        self._subscriptions[branch] = callback
        try:
            await self.request(f"WATCH {branch} ON")
        except (asyncio.CancelledError, asyncio.TimeoutError, CommandError):
            del self._subscriptions[branch]
            raise

    async def _async_handle_system(self) -> None:
        """Handle async info update."""
        if self._do_state_update:
            await self.do_state_update_callbacks()

    async def _async_handle_source(self) -> None:
        """Handle async info update."""
        for source_id, source_data in self.state["S"].items():
            source = Source.from_dict(source_data)
            source.client = self
            self.sources[source_id] = source
        if self._do_state_update:
            await self.do_state_update_callbacks()

    async def _async_handle_zone(self) -> None:
        """Handle async info update."""
        for controller_id, controller_data in self.state["C"].items():
            for zone_id, zone_data in controller_data["Z"].items():
                self.controllers[controller_id].zones[zone_id] = (
                    ZoneControlSurface.from_state(
                        zone_data,
                        client=self,
                        device_str=zone_device_str(controller_id, zone_id),
                    )
                )
        if self._do_state_update:
            await self.do_state_update_callbacks()

    async def set_variable(
        self, device_str: str, key: str, value: str
    ) -> Coroutine[Any, Any, str]:
        """Set a zone variable to a new value."""
        return await self.request(f'SET {device_str}.{key}="{value}"')

    async def get_variable(self, device_str: str, key: str) -> str:
        """Retrieve the current value of a zone variable.  If the variable is
        not found in the local cache then the value is requested from the
        controller.
        """
        return await self.request(f"GET {device_str}.{key}")

    async def _load_controller(self, controller_id: int) -> Optional[Controller]:
        device_str = controller_device_str(controller_id)
        try:
            controller_type = await self.get_variable(device_str, "type")
            if not controller_type:
                return None
            if controller_type in CONTROLLER_TYPE_FIX_MAP:
                controller_type = CONTROLLER_TYPE_FIX_MAP[controller_type]
            mac_address = None
            try:
                mac_address = await self.get_variable(device_str, "macAddress")
            except CommandError:
                pass
            firmware_version = None
            if is_feature_supported(
                self.rio_version, FeatureFlag.PROPERTY_FIRMWARE_VERSION
            ):
                firmware_version = await self.get_variable(
                    device_str, "firmwareVersion"
                )
            controller = Controller(
                controller_id,
                controller_type,
                self,
                controller_device_str(controller_id),
                mac_address,
                firmware_version,
                {},
            )
            return controller
        except CommandError:
            return None

    # ----------------------
    # Manual state fixes
    # ----------------------

    async def _load_zone_source_exclusion(self) -> None:
        """Loads whether a source is available to a specific zone."""
        for controller_id, controller in self.controllers.items():
            for zone_id in controller.zones.keys():
                for source_id in list(self.sources.keys()):
                    try:
                        enabled = await self.get_variable(
                            f"C[{controller_id}].Z[{zone_id}].S[{source_id}]", "enabled"
                        )
                    except CommandError:
                        continue
                    if enabled == "TRUE":
                        if (
                            "enabled_sources"
                            not in self.state["C"][controller_id]["Z"][zone_id]
                        ):
                            self.state["C"][controller_id]["Z"][zone_id][
                                "enabled_sources"
                            ] = []
                        self.state["C"][controller_id]["Z"][zone_id][
                            "enabled_sources"
                        ].append(source_id)

    async def _load_source_presets(self) -> None:
        """Load presets for tuner-based sources."""
        for source_id, source in list(self.sources.items()):
            if source.type not in PRESET_COMPATIBLE_SOURCES:
                _LOGGER.debug(
                    f"Source {source_id} of type {source.type} does not support presets..."
                )
                continue
            no_preset_key_for_type = False
            for bank in range(1, TOTAL_BANKS + 1):
                for preset in range(1, TOTAL_PRESETS_PER_BANK + 1):
                    try:
                        valid = await self.get_variable(
                            f"S[{source_id}].B[{bank}].P[{preset}]", "valid"
                        )
                    except CommandError:
                        no_preset_key_for_type = True
                        _LOGGER.warning(
                            f"Preset key cannot be found for source type {source.type}. Please open a bug report and share this error..."
                        )
                        break
                    if valid == "TRUE":
                        name = await self.get_variable(
                            f"S[{source_id}].B[{bank}].P[{preset}]", "name"
                        )
                        preset_id = (bank - 1) * 6 + preset
                        if "presets" not in self.state["S"][source_id]:
                            self.state["S"][source_id]["presets"] = {}
                        self.state["S"][source_id]["presets"][preset_id] = name
                if no_preset_key_for_type:
                    break

    @property
    def supported_features(self) -> list[FeatureFlag]:
        """Gets a list of features supported by the controller."""
        flags: list[FeatureFlag] = []
        for key, value in FLAGS_BY_VERSION.items():
            if is_fw_version_higher(self.rio_version, key):
                for flag in value:
                    flags.append(flag)
        return flags


class ZoneControlSurface(Zone):
    """Russound zone with runtime control capabilities."""

    client: RussoundRIOClient = field(
        init=False, repr=False, compare=False, metadata=field_options(serialize="omit")
    )
    device_str: str = field(init=False, metadata=field_options(serialize="omit"))

    @classmethod
    def from_state(
        cls, data: dict[str, Any], *, client: RussoundRIOClient, device_str: str
    ) -> ZoneControlSurface:
        """Creates a zone from RIO state and attach runtime context."""
        zone = cls.from_dict(data)
        zone.client = client
        zone.device_str = device_str
        return zone

    async def send_event(self, event_name, *args) -> str:
        """Send an event to a zone."""
        args = " ".join(str(x) for x in args)
        cmd = f"EVENT {self.device_str}!{event_name} {args}"
        return await self.client.request(cmd)

    def create_media_management_session(
        self, *, page_size: int = 100
    ) -> MediaManagementSession | SourceEditionMediaManagementSession:
        """Create a Media Management session for this zone."""
        source = self.fetch_current_source()
        return self.client.create_media_management_session(
            self.device_str,
            page_size=page_size,
            source_id=self.current_source,
            source_type=source.type,
        )

    async def get_favorites(
        self, *, include_player_data: bool = False
    ) -> tuple[RussoundFavorite, ...]:
        """Return valid favorites stored for this zone."""
        return await self.client.get_zone_favorites(
            self.device_str, include_player_data=include_player_data
        )

    async def get_alarms(self) -> AlarmSnapshot:
        """Read the current alarm snapshot for this zone."""
        return await self.client.get_zone_alarms(self.device_str)

    async def get_alarm_options(self) -> AlarmOptions:
        """Read this zone's available alarm sound options."""
        return await self.client.get_zone_alarm_options(self.device_str)

    async def create_alarm(self, alarm: NewAlarm) -> AlarmSnapshot:
        """Create a new alarm in this zone."""
        return await self.client.create_zone_alarm(self.device_str, alarm)

    async def delete_alarm(self, alarm_id: int) -> AlarmSnapshot:
        """Delete an inactive alarm in this zone."""
        return await self.client.delete_zone_alarm(self.device_str, alarm_id)

    async def update_alarm(
        self,
        alarm_id: int,
        *,
        minute: int | None = None,
        weekdays: tuple[str, ...] | None = None,
        once: bool | None = None,
        enabled: bool | None = None,
        name: str | None = None,
        sound_type: str | None = None,
        source_id: int | None = None,
        favorite_id: int | None = None,
        chime_id: int | None = None,
        volume: int | None = None,
        ramp_volume: bool | None = None,
        duration: int | None = None,
        snooze_minutes: int | None = None,
        shuffle: bool | None = None,
        repeat: bool | None = None,
    ) -> AlarmSnapshot:
        """Update this zone's existing alarm and verify its readback."""
        return await self.client.update_zone_alarm(
            self.device_str,
            alarm_id,
            minute=minute,
            weekdays=weekdays,
            once=once,
            enabled=enabled,
            name=name,
            sound_type=sound_type,
            source_id=source_id,
            favorite_id=favorite_id,
            chime_id=chime_id,
            volume=volume,
            ramp_volume=ramp_volume,
            duration=duration,
            snooze_minutes=snooze_minutes,
            shuffle=shuffle,
            repeat=repeat,
        )

    async def snooze_alarm(self, alarm_id: int) -> AlarmSnapshot:
        """Snooze this zone's uniquely ringing alarm."""
        return await self.client.snooze_zone_alarm(self.device_str, alarm_id)

    async def dismiss_alarm(self, alarm_id: int) -> AlarmSnapshot:
        """Dismiss this zone's uniquely ringing alarm."""
        return await self.client.dismiss_zone_alarm(self.device_str, alarm_id)

    async def save_system_favorite(self, favorite_id: int, name: str) -> str:
        """Save the current source as a system-wide favorite."""
        return await save_system_favorite(
            self.client, self.device_str, favorite_id, name
        )

    async def save_zone_favorite(self, favorite_id: int, name: str) -> str:
        """Save the current source as a favorite for this zone."""
        return await save_zone_favorite(self.client, self.device_str, favorite_id, name)

    async def restore_system_favorite(self, favorite_id: int) -> str:
        """Restore a system-wide favorite in this zone."""
        return await restore_system_favorite(self.client, self.device_str, favorite_id)

    async def restore_zone_favorite(self, favorite_id: int) -> str:
        """Restore a favorite saved for this zone."""
        return await restore_zone_favorite(self.client, self.device_str, favorite_id)

    async def delete_system_favorite(self, favorite_id: int) -> str:
        """Delete a system-wide favorite using this zone's RIO context."""
        return await delete_system_favorite(self.client, self.device_str, favorite_id)

    async def delete_zone_favorite(self, favorite_id: int) -> str:
        """Delete a favorite saved for this zone."""
        return await delete_zone_favorite(self.client, self.device_str, favorite_id)

    async def restore_player_data(self, player_data: str) -> str:
        """Restore media playback in this zone from favorite player data."""
        return await restore_player_data(self.client, self.device_str, player_data)

    def fetch_current_source(self) -> Source:
        """Return the current source as a source object."""
        return self.client.sources[self.current_source]

    async def mute(self) -> str:
        """Mute the zone."""
        return await self.send_event("ZoneMuteOn")

    async def unmute(self) -> str:
        """Unmute the zone."""
        return await self.send_event("ZoneMuteOff")

    async def toggle_mute(self) -> str:
        """Toggle the mute state of the zone."""
        return await self.send_event("KeyRelease", "Mute")

    async def set_volume(self, volume: str) -> str:
        """Set the volume."""
        return await self.send_event("KeyPress", "Volume", volume)

    async def volume_up(self) -> str:
        """Volume up the zone."""
        return await self.send_event("KeyPress", "VolumeUp")

    async def volume_down(self) -> str:
        """Volume down the zone."""
        return await self.send_event("KeyPress", "VolumeDown")

    async def previous(self) -> str:
        """Go to the previous song."""
        return await self.send_event("KeyRelease", "Previous")

    async def next(self) -> str:
        """Go to the next song."""
        return await self.send_event("KeyRelease", "Next")

    async def stop(self) -> str:
        """Stop the current song."""
        return await self.send_event("KeyRelease", "Stop")

    async def pause(self) -> str:
        """Pause the current song."""
        return await self.send_event("KeyRelease", "Pause")

    async def play(self) -> str:
        """Play the queued song."""
        return await self.send_event("KeyRelease", "Play")

    async def zone_on(self) -> str:
        """Turn on the zone."""
        return await self.send_event("ZoneOn")

    async def zone_off(self) -> str:
        """Turn off the zone."""
        return await self.send_event("ZoneOff")

    async def select_source(self, source: int) -> str:
        """Select a source."""
        return await self.send_event("SelectSource", source)

    async def set_seek_time(self, time: int) -> None:
        """Seek to a position in the currently playing media.

        Args:
            time: Playback position in seconds. Must be between zero and the
                duration of the current track.

        Raises:
            RussoundError: If `time` is negative or exceeds the current track
                duration.
        """
        if time < 0:
            raise RussoundError("Seek time cannot be negative")
        if time > self.fetch_current_source().track_time:
            raise RussoundError("Seek time cannot be greater than current track time")
        await self.send_event("SetSeekTime", time)

    async def set_loudness(self, loudness: bool) -> None:
        """Enable or disable loudness compensation for the zone.

        Args:
            loudness: `True` to enable loudness compensation or `False` to
                disable it.
        """
        await self.client.set_variable(
            self.device_str, "loudness", "ON" if loudness else "OFF"
        )

    async def set_bass(self, bass: int) -> None:
        """Set the bass level for the zone.

        Args:
            bass: Bass level from -10 through 10.

        Raises:
            RussoundError: If `bass` is outside the supported range.
        """
        if bass < -10 or bass > 10:
            raise RussoundError("Bass must be between -10 and 10")
        await self.client.set_variable(self.device_str, "bass", str(bass))

    async def set_treble(self, treble: int) -> None:
        """Set the treble level for the zone.

        Args:
            treble: Treble level from -10 through 10.

        Raises:
            RussoundError: If `treble` is outside the supported range.
        """
        if treble < -10 or treble > 10:
            raise RussoundError("Treble must be between -10 and 10")
        await self.client.set_variable(self.device_str, "treble", str(treble))

    async def set_balance(self, balance: int) -> None:
        """Set the left-right audio balance for the zone.

        Args:
            balance: Balance level from -10 through 10.

        Raises:
            RussoundError: If `balance` is outside the supported range.
        """
        if balance < -10 or balance > 10:
            raise RussoundError("Balance must be between -10 and 10")
        await self.client.set_variable(self.device_str, "balance", str(balance))

    async def set_turn_on_volume(self, turn_on_volume: int) -> None:
        """Set the volume used when the zone is turned on.

        Args:
            turn_on_volume: Turn-on volume from 0 through 50.

        Raises:
            RussoundError: If `turn_on_volume` is outside the supported range.
        """
        if turn_on_volume < 0 or turn_on_volume > 50:
            raise RussoundError("Turn on volume must be between 0 and 50")
        await self.client.set_variable(
            self.device_str, "turnOnVolume", str(turn_on_volume)
        )

    async def restore_preset(self, preset_id: int) -> None:
        """Restore a preset in the zone.

        Args:
            preset_id: Preset identifier from 1 through 36.

        Raises:
            RussoundError: If `preset_id` is outside the supported range.
        """
        if preset_id < 1 or preset_id > 36:
            raise RussoundError("Preset ID must be between 1 and 36")
        await self.send_event("RestorePreset", preset_id)

    async def set_party_mode(self, party_mode: PartyMode) -> None:
        """Set the party mode for the zone.

        Args:
            party_mode: Party mode to apply to the zone.
        """
        await self.send_event("PartyMode", party_mode.value)


@dataclass
class Controller:
    """Data class representing a Russound controller."""

    controller_id: int
    controller_type: str
    client: RussoundRIOClient
    device_str: str
    mac_address: Optional[str]
    firmware_version: Optional[str]
    zones: dict[int, ZoneControlSurface] = field(default_factory=dict)
