"""Create and delete RIO zone alarms with guarded readback."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json

from aiorussound.const import TIMEOUT
from aiorussound.exceptions import CommandError, RussoundError
from aiorussound.rio.alarm import AlarmSnapshot, AlarmState, read_zone_alarms
from aiorussound.rio.alarm_control import (
    AlarmActionUnavailable,
    AlarmUpdateConflict,
    AlarmUpdateUnconfirmed,
    AlarmWriteClient,
    _configuration,
)
from aiorussound.rio.alarm_options import read_alarm_options, validate_alarm_sound

_DAYS = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")


@dataclass(frozen=True)
class NewAlarm:
    """Complete configuration for an existing zone's new recurring alarm.

    New alarms default to disabled. Minute is controller-local wall-clock time;
    no controller clock or timezone conversion is performed.
    """

    alarm_id: int
    name: str
    minute: int
    weekdays: tuple[str, ...]
    sound_type: str
    source_id: int = 1
    favorite_id: int = 1
    chime_id: int = 1
    volume: int = 10
    ramp_volume: bool = True
    duration: int = 3600
    snooze_minutes: int = 15
    shuffle: bool = False
    repeat: bool = False
    enabled: bool = False

    def configuration(self) -> dict:
        """Validate and construct the documented saveAlarm payload."""
        for value, name, low, high in (
            (self.alarm_id, "alarm_id", 1, 15),
            (self.minute, "minute", 0, 1439),
            (self.source_id, "source_id", 1, 8),
            (self.favorite_id, "favorite_id", 1, 32),
            (self.chime_id, "chime_id", 1, 12),
            (self.volume, "volume", 0, 50),
            (self.duration, "duration", 0, 86400),
            (self.snooze_minutes, "snooze_minutes", 0, 30),
        ):
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"{name} must be an integer between {low} and {high}")
        if (
            not isinstance(self.name, str)
            or not self.name.strip()
            or "\r" in self.name
            or "\n" in self.name
        ):
            raise ValueError("name must be a nonempty single-line string")
        if self.sound_type not in ("CHIME", "FAVORITE"):
            raise ValueError("sound_type must be CHIME or FAVORITE")
        if (
            not isinstance(self.weekdays, (tuple, list))
            or not self.weekdays
            or any(day not in _DAYS for day in self.weekdays)
            or len(set(self.weekdays)) != len(self.weekdays)
        ):
            raise ValueError("weekdays must contain unique weekday names")
        for name in ("ramp_volume", "shuffle", "repeat", "enabled"):
            if type(getattr(self, name)) is not bool:
                raise ValueError(f"{name} must be a boolean")
        return {
            "valid": True,
            "name": self.name,
            "id": self.alarm_id,
            "enable": self.enabled,
            "schedule": False,
            "minute": self.minute,
            "type": self.sound_type,
            "sourceId": self.source_id,
            "chimeId": self.chime_id,
            "favoriteId": self.favorite_id,
            "volume": self.volume,
            "rampVolume": self.ramp_volume,
            "duration": self.duration,
            "snoozeTime": self.snooze_minutes,
            "shuffle": self.shuffle,
            "repeat": self.repeat,
            "days": {"once": False, **{day: day in self.weekdays for day in _DAYS}},
        }


def _records(snapshot: AlarmSnapshot) -> dict[int, dict]:
    """Get exact configuration without runtime state for every valid alarm."""
    return {
        alarm.alarm_id: _configuration(snapshot, alarm.alarm_id)
        for alarm in snapshot.alarms
    }


async def _save(client: AlarmWriteClient, zone: str, config: dict) -> None:
    data = json.dumps(config, separators=(",", ":"), ensure_ascii=True)
    quoted = '"' + data.replace("\\", "\\\\").replace('"', '\\"') + '"'
    try:
        async with asyncio.timeout(TIMEOUT):
            await client.request(f"EVENT {zone}!saveAlarm {quoted}")
    except CommandError:
        raise
    except Exception as err:
        raise AlarmUpdateUnconfirmed(
            "Alarm write was not confirmed; refresh before retrying"
        ) from err


async def create_alarm(
    client: AlarmWriteClient,
    zone: str,
    alarm: NewAlarm,
    lock: asyncio.Lock,
    uncertain: dict[str, int] | None = None,
) -> AlarmSnapshot:
    """Create a specified free alarm ID and verify the entire zone readback."""
    config = alarm.configuration()
    async with lock:
        if uncertain is not None and zone in uncertain:
            raise AlarmActionUnavailable("A previous alarm action remains unconfirmed")
        first = _records(await read_zone_alarms(client, zone))
        if alarm.alarm_id in first:
            raise AlarmUpdateConflict(
                f"Alarm {alarm.alarm_id} already exists in {zone}"
            )
        validate_alarm_sound(await read_alarm_options(client, zone), config)
        second = _records(await read_zone_alarms(client, zone))
        if first != second:
            raise AlarmUpdateConflict("Zone alarms changed during creation")
        await _save(client, zone, config)
        try:
            async with asyncio.timeout(TIMEOUT):
                result = await read_zone_alarms(client, zone)
                actual = _records(result)
        except Exception as err:
            raise AlarmUpdateUnconfirmed(
                "Alarm creation readback failed; refresh before retrying"
            ) from err
        if actual != (first | {alarm.alarm_id: config}):
            raise AlarmUpdateUnconfirmed(
                "Alarm creation readback differs from the requested configuration"
            )
        return result


async def delete_alarm(
    client: AlarmWriteClient,
    zone: str,
    alarm_id: int,
    lock: asyncio.Lock,
    uncertain: dict[str, int] | None = None,
) -> AlarmSnapshot:
    """Delete one inactive existing alarm and verify all other zone records."""
    if type(alarm_id) is not int or not 1 <= alarm_id <= 15:
        raise ValueError("alarm_id must be an integer between 1 and 15")
    async with lock:
        if uncertain is not None and zone in uncertain:
            raise AlarmActionUnavailable("A previous alarm action remains unconfirmed")
        snapshot = await read_zone_alarms(client, zone)
        original = _records(snapshot)
        if alarm_id not in original:
            raise RussoundError(f"Alarm {alarm_id} does not exist in {zone}")
        if next(a for a in snapshot.alarms if a.alarm_id == alarm_id).state in (
            AlarmState.ON,
            AlarmState.SNOOZE,
        ):
            raise AlarmActionUnavailable("Cannot delete a ringing or snoozed alarm")
        current = await read_zone_alarms(client, zone)
        if _records(current) != original or next(
            (a.state for a in current.alarms if a.alarm_id == alarm_id), None
        ) not in (AlarmState.OFF, AlarmState.DISABLED):
            raise AlarmUpdateConflict("Zone alarm changed before deletion")
        await _save(client, zone, original[alarm_id] | {"valid": False})
        try:
            async with asyncio.timeout(TIMEOUT):
                result = await read_zone_alarms(client, zone)
                actual = _records(result)
        except Exception as err:
            raise AlarmUpdateUnconfirmed(
                "Alarm deletion readback failed; refresh before retrying"
            ) from err
        if actual != {key: value for key, value in original.items() if key != alarm_id}:
            raise AlarmUpdateUnconfirmed(
                "Alarm deletion readback differs from the expected configuration"
            )
        return result
