"""Read and parse controller-zone alarm status."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
import json
import re
from typing import Protocol

from aiorussound.exceptions import CommandError, RussoundError, UnsupportedFeatureError
from aiorussound.util import is_fw_version_higher

_ZONE = re.compile(r"C\[[1-9]\d*\]\.Z\[[1-9]\d*\]")
_DAYS = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")


class AlarmState(StrEnum):
    """States reported by the controller; enablement is a separate field."""

    DISABLED = "DISABLED"
    OFF = "OFF"
    ON = "ON"
    SNOOZE = "SNOOZE"


@dataclass(frozen=True)
class AlarmSchedule:
    """An existing alarm and its status, scoped to its controller and zone."""

    zone: str
    alarm_id: int
    name: str
    enabled: bool
    state: AlarmState
    minute: int
    once: bool
    weekdays: tuple[str, ...]
    sound_type: str | None = None
    configured_source_id: int | None = None
    favorite_id: int | None = None


@dataclass(frozen=True)
class AlarmSnapshot:
    """A zone snapshot; raw JSON retains fields not yet modeled for later use."""

    zone: str
    version: str
    alarms: tuple[AlarmSchedule, ...]
    raw_json: str


@dataclass(frozen=True)
class AlarmTransition:
    """An observed change; a missing previous state denotes recovery."""

    zone: str
    alarm_id: int
    previous: AlarmState | None
    current: AlarmState


class AlarmTracker:
    """Track deduplicated states for one zone across connection epochs.

    The caller must invalidate on disconnect and feed fresh GET/WATCH snapshots
    after reconnect. This object neither subscribes nor assumes availability.
    """

    def __init__(self, zone: str) -> None:
        """Create an initially unavailable tracker."""
        if not _ZONE.fullmatch(zone):
            raise ValueError("Alarm tracker requires a controller zone")
        self.zone = zone
        self.snapshot: AlarmSnapshot | None = None

    def invalidate(self) -> None:
        """Mark prior state unavailable when connectivity is lost."""
        self.snapshot = None

    def update(self, raw_json: str) -> tuple[AlarmTransition, ...]:
        """Replace the snapshot and return only changed observable states.

        Recovery entries have previous=None and must not be treated as a new
        activation. Invalid input makes the previous state unavailable.
        """
        try:
            new = parse_alarm_status(self.zone, raw_json)
        except RussoundError:
            self.invalidate()
            raise
        previous = (
            {alarm.alarm_id: alarm.state for alarm in self.snapshot.alarms}
            if self.snapshot is not None
            else {}
        )
        changes = tuple(
            AlarmTransition(
                self.zone, alarm.alarm_id, previous.get(alarm.alarm_id), alarm.state
            )
            for alarm in new.alarms
            if previous.get(alarm.alarm_id) != alarm.state
        )
        self.snapshot = new
        return changes


class AlarmClient(Protocol):
    """Client operations required for a fresh alarm read."""

    rio_version: str | None

    async def get_variable(self, device_str: str, key: str) -> str: ...


def parse_alarm_status(zone: str, value: str) -> AlarmSnapshot:
    """Parse a GET or WATCH status; reject unknown or incomplete state."""
    if not _ZONE.fullmatch(zone):
        raise ValueError("Alarm reads require a controller zone, such as C[1].Z[1]")
    try:
        root = json.loads(value)["zoneAlarms"]
        version = root["version"]
        records = root["alarms"]
        if version != "1.0" or not isinstance(records, list):
            raise ValueError("Unsupported alarm status format")
        alarms = []
        seen: set[int] = set()
        for item in records:
            if not isinstance(item, dict) or type(item["valid"]) is not bool:
                raise ValueError("Invalid alarm record")
            if not item["valid"]:
                continue
            alarm_id, minute, enabled = item["id"], item["minute"], item["enable"]
            name, days = item["name"], item["days"]
            if (
                type(alarm_id) is not int
                or not 1 <= alarm_id <= 15
                or alarm_id in seen
                or type(minute) is not int
                or not 0 <= minute <= 1440
                or type(enabled) is not bool
                or not isinstance(name, str)
                or not isinstance(days, dict)
                or any(type(days[d]) is not bool for d in (*_DAYS, "once"))
            ):
                raise ValueError("Invalid alarm fields")
            seen.add(alarm_id)
            source_id = item.get("sourceId")
            favorite_id = item.get("favoriteId")
            sound_type = item.get("type")
            alarms.append(
                AlarmSchedule(
                    zone,
                    alarm_id,
                    name,
                    enabled,
                    AlarmState(item["status"]),
                    minute,
                    days["once"],
                    tuple(day for day in _DAYS if days[day]),
                    sound_type if isinstance(sound_type, str) else None,
                    source_id if type(source_id) is int and source_id > 0 else None,
                    favorite_id
                    if sound_type == "FAVORITE"
                    and type(favorite_id) is int
                    and favorite_id > 0
                    else None,
                )
            )
        return AlarmSnapshot(zone, version, tuple(alarms), value)
    except (TypeError, KeyError, json.JSONDecodeError, ValueError) as err:
        raise RussoundError(f"Invalid alarm status for {zone}: {err}") from err


async def require_zone_alarm_support(client: AlarmClient) -> None:
    """Check both documented zone-alarm version and controller capability."""
    if client.rio_version is None:
        raise RussoundError("Connect before using zone alarms")
    # The protocol history says zone-alarm commands were added in 1.16.01.
    # Earlier alarm-related flags do not establish support for these commands.
    if not is_fw_version_higher(client.rio_version, "1.16.01"):
        raise UnsupportedFeatureError("Zone alarms require RIO 1.16.01 or later")
    try:
        support = await client.get_variable("System", "Support.alarm")
    except CommandError as err:
        raise UnsupportedFeatureError(
            "Controller does not expose alarm support"
        ) from err
    if support == "FALSE":
        raise UnsupportedFeatureError("Controller does not support alarms")
    if support != "TRUE":
        raise RussoundError("Controller returned an unknown alarm capability")


async def read_zone_alarms(client: AlarmClient, zone: str) -> AlarmSnapshot:
    """Read alarm support and a fresh zone snapshot from the controller."""
    if not _ZONE.fullmatch(zone):
        raise ValueError("Alarm reads require a controller zone, such as C[1].Z[1]")
    await require_zone_alarm_support(client)
    return parse_alarm_status(zone, await client.get_variable(zone, "alarm.status"))
