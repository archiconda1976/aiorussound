"""Guarded updates to existing RIO zone alarms."""

from __future__ import annotations

import asyncio
import json
from typing import Protocol

from aiorussound.const import TIMEOUT
from aiorussound.exceptions import CommandError, RussoundError, UnsupportedFeatureError
from aiorussound.rio.alarm import (
    AlarmClient,
    AlarmSnapshot,
    AlarmState,
    read_zone_alarms,
)
from aiorussound.rio.alarm_options import read_alarm_options, validate_alarm_sound

_DAYS = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")
_FIELDS = frozenset(
    (
        "valid",
        "name",
        "id",
        "enable",
        "schedule",
        "minute",
        "type",
        "sourceId",
        "chimeId",
        "favoriteId",
        "volume",
        "rampVolume",
        "duration",
        "snoozeTime",
        "shuffle",
        "repeat",
        "days",
    )
)


class AlarmUpdateConflict(RussoundError):
    """The alarm changed before an update could be submitted."""


class AlarmUpdateUnconfirmed(RussoundError):
    """The requested update may have been sent but could not be confirmed."""


class AlarmActionUnconfirmed(RussoundError):
    """A current-occurrence action was sent but its outcome is unknown."""


class AlarmActionUnavailable(RussoundError):
    """No uniquely identified ringing alarm can safely receive the action."""


class AlarmWriteClient(AlarmClient, Protocol):
    """Client interface for alarm reads and writes."""

    async def request(self, cmd: str) -> str: ...


async def act_on_ringing_alarm(
    client: AlarmWriteClient,
    zone: str,
    alarm_id: int,
    action: str,
    lock: asyncio.Lock,
    uncertain: dict[str, int],
) -> AlarmSnapshot:
    """Snooze or dismiss one confirmed ringing alarm and verify readback.

    Native events address the active alarm, not an occurrence ID. A change
    between the last read and event cannot be ruled out by this protocol.
    """
    if type(alarm_id) is not int or not 1 <= alarm_id <= 15:
        raise ValueError("alarm_id must be an integer between 1 and 15")
    if action not in ("snooze", "dismiss"):
        raise ValueError("unsupported alarm action")
    async with lock:
        first = await read_zone_alarms(client, zone)
        ringing = [alarm for alarm in first.alarms if alarm.state is AlarmState.ON]
        if zone in uncertain:
            if any(alarm.alarm_id == uncertain[zone] for alarm in ringing):
                raise AlarmActionUnavailable(
                    "Previous action remains unconfirmed; wait for an authoritative state change"
                )
            uncertain.pop(zone)
        if len(ringing) != 1 or ringing[0].alarm_id != alarm_id:
            raise AlarmActionUnavailable(
                "The selected alarm is not the uniquely ringing alarm"
            )
        before = _configuration(first, alarm_id)
        current = await read_zone_alarms(client, zone)
        active = [alarm for alarm in current.alarms if alarm.state is AlarmState.ON]
        if (
            len(active) != 1
            or active[0].alarm_id != alarm_id
            or _configuration(current, alarm_id) != before
        ):
            raise AlarmUpdateConflict("Alarm changed before the action was sent")
        event = "snoozeAlarm" if action == "snooze" else "dismissAlarm"
        target = AlarmState.SNOOZE if action == "snooze" else AlarmState.OFF
        uncertain[zone] = alarm_id
        try:
            async with asyncio.timeout(TIMEOUT):
                try:
                    await client.request(f"EVENT {zone}!{event}")
                except CommandError:
                    uncertain.pop(zone, None)
                    raise
                while True:
                    result = await read_zone_alarms(client, zone)
                    alarm = next(
                        (item for item in result.alarms if item.alarm_id == alarm_id),
                        None,
                    )
                    if alarm is None or _configuration(result, alarm_id) != before:
                        raise AlarmActionUnconfirmed(
                            "Alarm configuration changed after the action"
                        )
                    if alarm.state is target:
                        uncertain.pop(zone, None)
                        return result
                    if alarm.state is not AlarmState.ON:
                        raise AlarmActionUnconfirmed(
                            "Alarm entered an unexpected state after the action"
                        )
                    await asyncio.sleep(0.25)
        except CommandError as err:
            if zone not in uncertain:
                raise
            raise AlarmActionUnconfirmed(
                "Alarm action readback failed; refresh before retrying"
            ) from err
        except asyncio.CancelledError:
            raise
        except Exception as err:
            if isinstance(err, AlarmActionUnconfirmed):
                raise
            raise AlarmActionUnconfirmed(
                "Alarm action was not confirmed; refresh state before retrying"
            ) from err


def _configuration(snapshot: AlarmSnapshot, alarm_id: int) -> dict:
    records = json.loads(snapshot.raw_json)["zoneAlarms"]["alarms"]
    matches = [
        item for item in records if item.get("valid") and item.get("id") == alarm_id
    ]
    if len(matches) != 1:
        raise RussoundError(f"Alarm {alarm_id} does not exist in {snapshot.zone}")
    record = matches[0]
    config = {key: value for key, value in record.items() if key != "status"}
    if set(config) != _FIELDS or set(config["days"]) != {*_DAYS, "once"}:
        raise UnsupportedFeatureError(
            "Alarm configuration fields cannot be safely preserved"
        )
    return config


async def update_existing_alarm(
    client: AlarmWriteClient,
    zone: str,
    alarm_id: int,
    lock: asyncio.Lock,
    *,
    uncertain: dict[str, int] | None = None,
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
    """Safely update supplied fields and confirm all configuration by readback.

    There is no protocol compare-and-swap: external edits between the last read
    and the write cannot be prevented. Never retry an unconfirmed update.
    """
    if type(alarm_id) is not int or not 1 <= alarm_id <= 15:
        raise ValueError("alarm_id must be an integer between 1 and 15")
    if minute is not None and (type(minute) is not int or not 0 <= minute < 1440):
        raise ValueError("minute must be an integer between 0 and 1439")
    if enabled is not None and type(enabled) is not bool:
        raise ValueError("enabled must be a boolean")
    if name is not None and (
        not isinstance(name, str) or not name.strip() or "\r" in name or "\n" in name
    ):
        raise ValueError("name must be a nonempty single-line string")
    if sound_type is not None and sound_type not in ("CHIME", "FAVORITE"):
        raise ValueError("sound_type must be CHIME or FAVORITE")
    for value, label, low, high in (
        (source_id, "source_id", 1, 8),
        (favorite_id, "favorite_id", 1, 32),
        (chime_id, "chime_id", 1, 12),
        (volume, "volume", 0, 50),
        (duration, "duration", 0, 86400),
        (snooze_minutes, "snooze_minutes", 0, 30),
    ):
        if value is not None and (type(value) is not int or not low <= value <= high):
            raise ValueError(f"{label} must be an integer between {low} and {high}")
    for value, label in (
        (ramp_volume, "ramp_volume"),
        (shuffle, "shuffle"),
        (repeat, "repeat"),
    ):
        if value is not None and type(value) is not bool:
            raise ValueError(f"{label} must be a boolean")
    if once is not None and type(once) is not bool:
        raise ValueError("once must be a boolean")
    if once is True:
        raise UnsupportedFeatureError(
            "One-shot recurrence semantics are not yet verified"
        )
    if weekdays is not None:
        if (
            not isinstance(weekdays, (tuple, list))
            or any(day not in _DAYS for day in weekdays)
            or len(set(weekdays)) != len(weekdays)
        ):
            raise ValueError("weekdays must contain unique weekday names")
        if once is None or (not once and not weekdays):
            raise ValueError(
                "provide once and at least one weekday for recurring alarms"
            )
    elif once is not None:
        raise ValueError("weekdays are required when changing recurrence")
    changes = {
        "minute": minute,
        "enable": enabled,
        "name": name,
        "type": sound_type,
        "sourceId": source_id,
        "favoriteId": favorite_id,
        "chimeId": chime_id,
        "volume": volume,
        "rampVolume": ramp_volume,
        "duration": duration,
        "snoozeTime": snooze_minutes,
        "shuffle": shuffle,
        "repeat": repeat,
    }
    if weekdays is None and all(value is None for value in changes.values()):
        raise ValueError("provide at least one change")

    async with lock:
        snapshot = await read_zone_alarms(client, zone)
        if uncertain is not None and zone in uncertain:
            if any(
                item.alarm_id == uncertain[zone] and item.state is AlarmState.ON
                for item in snapshot.alarms
            ):
                raise AlarmActionUnavailable(
                    "Previous alarm action remains unconfirmed"
                )
            uncertain.pop(zone)
        first = _configuration(snapshot, alarm_id)
        desired = dict(first)
        desired.update(
            {key: value for key, value in changes.items() if value is not None}
        )
        if weekdays is not None:
            desired["days"] = {day: day in weekdays for day in _DAYS} | {"once": once}
        if any(
            changes[key] is not None
            for key in ("type", "sourceId", "favoriteId", "chimeId")
        ):
            validate_alarm_sound(await read_alarm_options(client, zone), desired)
        current = _configuration(await read_zone_alarms(client, zone), alarm_id)
        if first != current:
            raise AlarmUpdateConflict(
                "Alarm configuration changed during update; retry after reviewing"
            )
        if desired == current:
            return await read_zone_alarms(client, zone)
        data = json.dumps(desired, separators=(",", ":"), ensure_ascii=True)
        quoted = '"' + data.replace("\\", "\\\\").replace('"', '\\"') + '"'
        try:
            async with asyncio.timeout(TIMEOUT):
                await client.request(f"EVENT {zone}!saveAlarm {quoted}")
        except CommandError:
            raise
        except TimeoutError as err:
            raise AlarmUpdateUnconfirmed(
                "Alarm update timed out; refresh before retrying"
            ) from err
        except Exception as err:
            raise AlarmUpdateUnconfirmed(
                "Alarm update could not be confirmed; refresh before retrying"
            ) from err
        try:
            async with asyncio.timeout(TIMEOUT):
                result = await read_zone_alarms(client, zone)
                actual = _configuration(result, alarm_id)
        except Exception as err:
            raise AlarmUpdateUnconfirmed(
                "Alarm update readback failed; refresh before retrying"
            ) from err
        if actual != desired:
            raise AlarmUpdateUnconfirmed(
                "Alarm readback differs from requested configuration"
            )
        return result
