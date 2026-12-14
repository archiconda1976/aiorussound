"""Tests for creating and deleting controller-zone alarms."""

import asyncio
import copy
import json

import pytest

from aiorussound.exceptions import RussoundError
from aiorussound.rio.alarm_control import (
    AlarmActionUnavailable,
    AlarmUpdateConflict,
    AlarmUpdateUnconfirmed,
)
from aiorussound.rio.alarm_lifecycle import NewAlarm, create_alarm, delete_alarm
from aiorussound.rio.alarm_options import read_alarm_options


class FakeController:
    rio_version = "01.16.03"

    def __init__(self) -> None:
        self.zones: dict[str, dict[int, dict]] = {}
        self.commands: list[str] = []
        self.ignore_write = False
        self.status_reads = 0
        self.on_read = None

    async def get_variable(self, device: str, key: str) -> str:
        if key == "Support.alarm":
            return "TRUE"
        if key == "alarm.option":
            return json.dumps(
                {
                    "alarmOptions": {
                        "version": "1.0",
                        "options": {
                            "sources": [
                                {"id": 4, "name": "Streamer", "chimeSupport": True}
                            ],
                            "favorites": [{"id": 15, "name": "Favorite"}],
                            "chimes": [{"id": 1, "name": "Chime"}],
                        },
                    }
                }
            )
        assert key == "alarm.status"
        self.status_reads += 1
        if self.on_read:
            self.on_read(self, device)
        return json.dumps(
            {
                "zoneAlarms": {
                    "version": "1.0",
                    "alarms": list(self.zones.get(device, {}).values()),
                }
            }
        )

    async def request(self, command: str) -> str:
        self.commands.append(command)
        prefix, value = command.split("!saveAlarm ", 1)
        zone = prefix.removeprefix("EVENT ")
        config = json.loads(json.loads(value))
        if not self.ignore_write:
            records = self.zones.setdefault(zone, {})
            if config["valid"]:
                records[config["id"]] = config | {
                    "status": "OFF" if config["enable"] else "DISABLED"
                }
            else:
                records.pop(config["id"], None)
        return ""


def sample(alarm_id: int = 15) -> NewAlarm:
    return NewAlarm(
        alarm_id=alarm_id,
        name='Test "alarm"',
        minute=720,
        weekdays=("monday", "friday"),
        sound_type="FAVORITE",
        source_id=4,
        favorite_id=15,
        snooze_minutes=5,
    )


@pytest.mark.asyncio
async def test_create_and_delete_preserve_existing_zone_and_other_zone() -> None:
    client = FakeController()
    existing = sample(1).configuration() | {"status": "OFF"}
    client.zones = {
        "C[2].Z[6]": {1: copy.deepcopy(existing)},
        "C[3].Z[6]": {15: copy.deepcopy(existing) | {"id": 15}},
    }
    other = copy.deepcopy(client.zones["C[3].Z[6]"])
    created = await create_alarm(client, "C[2].Z[6]", sample(), asyncio.Lock())
    assert {alarm.alarm_id for alarm in created.alarms} == {1, 15}
    assert not next(alarm for alarm in created.alarms if alarm.alarm_id == 15).enabled
    assert client.zones["C[2].Z[6]"][1] == existing
    assert client.zones["C[3].Z[6]"] == other
    result = await delete_alarm(client, "C[2].Z[6]", 15, asyncio.Lock())
    assert [alarm.alarm_id for alarm in result.alarms] == [1]
    assert client.zones["C[3].Z[6]"] == other
    assert (
        json.loads(json.loads(client.commands[-1].split("!saveAlarm ", 1)[1]))["valid"]
        is False
    )


@pytest.mark.asyncio
async def test_create_never_overwrites_existing_id() -> None:
    client = FakeController()
    client.zones = {
        "C[2].Z[6]": {15: sample().configuration() | {"status": "DISABLED"}}
    }
    with pytest.raises(AlarmUpdateConflict):
        await create_alarm(client, "C[2].Z[6]", sample(), asyncio.Lock())
    assert not client.commands


@pytest.mark.asyncio
async def test_create_rejects_unavailable_sound_before_write() -> None:
    from dataclasses import replace

    client = FakeController()
    with pytest.raises(RussoundError, match="favorite is not available"):
        await create_alarm(
            client, "C[2].Z[6]", replace(sample(), favorite_id=2), asyncio.Lock()
        )
    assert not client.commands


@pytest.mark.parametrize("state", ["ON", "SNOOZE"])
@pytest.mark.asyncio
async def test_delete_rejects_active_alarm(state: str) -> None:
    client = FakeController()
    client.zones = {"C[2].Z[6]": {15: sample().configuration() | {"status": state}}}
    with pytest.raises(AlarmActionUnavailable):
        await delete_alarm(client, "C[2].Z[6]", 15, asyncio.Lock())
    assert not client.commands


@pytest.mark.asyncio
async def test_unconfirmed_create_is_not_replayed() -> None:
    client = FakeController()
    client.ignore_write = True
    with pytest.raises(AlarmUpdateUnconfirmed):
        await create_alarm(client, "C[2].Z[6]", sample(), asyncio.Lock())
    assert len(client.commands) == 1


@pytest.mark.asyncio
async def test_unconfirmed_delete_is_not_replayed() -> None:
    client = FakeController()
    client.zones = {
        "C[2].Z[6]": {15: sample().configuration() | {"status": "DISABLED"}}
    }
    client.ignore_write = True
    with pytest.raises(AlarmUpdateUnconfirmed):
        await delete_alarm(client, "C[2].Z[6]", 15, asyncio.Lock())
    assert len(client.commands) == 1


@pytest.mark.parametrize(
    "value",
    [
        "[]",
        '{"alarmOptions": {"version": "1.0", "options": {"sources": [null], "favorites": [], "chimes": []}}}',
    ],
)
@pytest.mark.asyncio
async def test_malformed_options_fail_before_write(value: str) -> None:
    client = FakeController()
    original = client.get_variable

    async def get_variable(device: str, key: str) -> str:
        return value if key == "alarm.option" else await original(device, key)

    client.get_variable = get_variable
    with pytest.raises(RussoundError, match="Invalid alarm options"):
        await create_alarm(client, "C[2].Z[6]", sample(), asyncio.Lock())
    assert not client.commands


@pytest.mark.asyncio
async def test_documented_options_spelling_is_supported() -> None:
    client = FakeController()
    original = client.get_variable

    async def get_variable(device: str, key: str) -> str:
        result = await original(device, key)
        return result.replace('"alarmOptions"', '"alarmsOptions"')

    client.get_variable = get_variable
    options = await read_alarm_options(client, "C[2].Z[6]")
    assert options.sources[0].chime_support is True
    assert options.favorites[0].option_id == 15


@pytest.mark.asyncio
async def test_zone_change_before_creation_is_rejected() -> None:
    client = FakeController()

    def changed(client: FakeController, zone: str) -> None:
        if client.status_reads == 2:
            client.zones[zone] = {1: sample(1).configuration() | {"status": "DISABLED"}}

    client.on_read = changed
    with pytest.raises(AlarmUpdateConflict):
        await create_alarm(client, "C[2].Z[6]", sample(), asyncio.Lock())
    assert not client.commands


@pytest.mark.asyncio
async def test_delete_missing_id_never_writes() -> None:
    client = FakeController()
    with pytest.raises(RussoundError, match="does not exist"):
        await delete_alarm(client, "C[2].Z[6]", 15, asyncio.Lock())
    assert not client.commands


@pytest.mark.parametrize(
    "change",
    [
        {"alarm_id": True},
        {"minute": 1440},
        {"weekdays": ()},
        {"volume": 51},
        {"sound_type": "UNKNOWN"},
        {"enabled": 1},
    ],
)
def test_create_rejects_invalid_configuration(change: dict) -> None:
    from dataclasses import replace

    with pytest.raises(ValueError):
        replace(sample(), **change).configuration()
