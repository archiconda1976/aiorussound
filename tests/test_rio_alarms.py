"""Tests for zone-scoped alarm discovery."""

import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from aiorussound.exceptions import CommandError, RussoundError, UnsupportedFeatureError
from aiorussound.rio.alarm import (
    AlarmState,
    AlarmTracker,
    parse_alarm_status,
    read_zone_alarms,
)
from aiorussound.connection import RussoundConnectionHandler
from aiorussound.rio.client import RussoundRIOClient

RECORD = {
    "valid": True,
    "id": 1,
    "name": "Alarm 1",
    "enable": True,
    "status": "OFF",
    "minute": 350,
    "snoozeTime": 15,
    "days": {
        "once": False,
        "sunday": False,
        "monday": True,
        "tuesday": True,
        "wednesday": True,
        "thursday": True,
        "friday": True,
        "saturday": False,
    },
}


def payload(record: dict) -> str:
    return json.dumps({"zoneAlarms": {"version": "1.0", "alarms": [record]}})


def test_favorite_watch_keeps_configured_source_separate_from_selected_source() -> None:
    record = {
        **RECORD,
        "status": "ON",
        "type": "FAVORITE",
        "sourceId": 1,
        "favoriteId": 15,
    }
    line = f'N C[2].Z[4].alarm.status="{payload(record)}"\r\n'.encode()
    message = RussoundRIOClient.process_response(line)
    tracker = AlarmTracker("C[2].Z[4]")
    tracker.update(message.value)
    alarm = tracker.snapshot.alarms[0]
    assert (alarm.sound_type, alarm.configured_source_id, alarm.favorite_id) == (
        "FAVORITE",
        1,
        15,
    )
    tracker.update(payload({**record, "type": "CHIME", "sourceId": False}))
    chime = tracker.snapshot.alarms[0]
    assert chime.favorite_id is None and chime.configured_source_id is None


class Client:
    def __init__(self, support: str = "TRUE") -> None:
        self.support = support
        self.rio_version: str | None = "01.16.03"
        self.calls: list[tuple[str, str]] = []

    async def get_variable(self, device: str, key: str) -> str:
        self.calls.append((device, key))
        if key == "Support.alarm":
            if self.support == "ERROR":
                raise CommandError("unsupported")
            return self.support
        return payload(RECORD)


@pytest.mark.asyncio
async def test_read_preserves_scope_and_separates_enabled_from_state() -> None:
    client = Client()
    first = await read_zone_alarms(client, "C[2].Z[4]")
    second = await read_zone_alarms(client, "C[3].Z[4]")
    alarm = first.alarms[0]
    assert (alarm.zone, alarm.alarm_id) == ("C[2].Z[4]", 1)
    assert second.alarms[0].zone == "C[3].Z[4]"
    assert alarm.enabled and alarm.state is AlarmState.OFF
    assert alarm.weekdays == ("monday", "tuesday", "wednesday", "thursday", "friday")
    assert json.loads(first.raw_json)["zoneAlarms"]["alarms"][0]["snoozeTime"] == 15
    assert client.calls[:2] == [
        ("System", "Support.alarm"),
        ("C[2].Z[4]", "alarm.status"),
    ]


@pytest.mark.parametrize("support", ["FALSE", "ERROR"])
@pytest.mark.asyncio
async def test_unsupported_does_not_read_zone(support: str) -> None:
    client = Client(support)
    with pytest.raises(UnsupportedFeatureError):
        await read_zone_alarms(client, "C[2].Z[4]")
    assert len(client.calls) == 1


@pytest.mark.asyncio
async def test_old_rio_version_rejected_before_any_command() -> None:
    client = Client()
    client.rio_version = "1.12.01"
    with pytest.raises(UnsupportedFeatureError):
        await read_zone_alarms(client, "C[2].Z[4]")
    assert not client.calls


@pytest.mark.parametrize(
    "change",
    [
        {"status": "MYSTERY"},
        {"enable": "true"},
        {"minute": True},
        {"id": 16},
        {"days": {}},
    ],
)
def test_invalid_or_unknown_state_never_becomes_idle(change: dict) -> None:
    with pytest.raises(RussoundError):
        parse_alarm_status("C[2].Z[4]", payload({**RECORD, **change}))


def test_invalid_zone_rejected() -> None:
    with pytest.raises(ValueError):
        parse_alarm_status("S[1]", payload(RECORD))


def test_tracker_deduplicates_and_marks_reconnect_recovery() -> None:
    tracker = AlarmTracker("C[2].Z[4]")
    ringing = payload({**RECORD, "status": "ON"})
    snoozed = payload({**RECORD, "status": "SNOOZE"})
    assert tracker.snapshot is None
    first = tracker.update(ringing)
    assert first[0].previous is None and first[0].current is AlarmState.ON
    assert tracker.update(ringing) == ()
    transition = tracker.update(snoozed)
    assert (transition[0].previous, transition[0].current) == (
        AlarmState.ON,
        AlarmState.SNOOZE,
    )
    resumed = tracker.update(ringing)
    assert (resumed[0].previous, resumed[0].current) == (
        AlarmState.SNOOZE,
        AlarmState.ON,
    )
    tracker.invalidate()
    assert tracker.snapshot is None
    assert tracker.update(ringing)[0].previous is None


def test_invalid_notification_invalidates_tracker() -> None:
    tracker = AlarmTracker("C[2].Z[4]")
    tracker.update(payload(RECORD))
    with pytest.raises(RussoundError):
        tracker.update(payload({**RECORD, "status": "UNKNOWN"}))
    assert tracker.snapshot is None


@pytest.mark.asyncio
async def test_watch_dispatches_alarm_and_recovers_without_duplicate_activation() -> (
    None
):
    connection = RussoundConnectionHandler()
    connection.reader = asyncio.StreamReader()
    client = RussoundRIOClient(connection)
    client.is_connected = lambda: True
    client.rio_version = "01.16.03"
    client.request = AsyncMock(
        side_effect=lambda cmd: {
            "GET System.Support.alarm": "TRUE",
            "GET C[2].Z[4].alarm.status": '{"zoneAlarms":{"version":"1.0","alarms":[]}}',
        }.get(cmd, "")
    )
    events: list = []
    other: list = []
    unsubscribe = await client.watch_zone_alarms(
        "C[2].Z[4]", lambda s, c: events.append((s, c))
    )
    unsubscribe_other = await client.watch_zone_alarms(
        "C[2].Z[4]", lambda s, c: other.append((s, c))
    )
    assert [call.args[0] for call in client.request.await_args_list] == [
        "GET System.Support.alarm",
        "WATCH C[2].Z[4] ON",
        "GET C[2].Z[4].alarm.status",
    ]
    await asyncio.sleep(0)
    assert events == other and events[0][0].alarms == ()
    events.clear()
    other.clear()
    reader_task = asyncio.create_task(client.consumer_handler(connection))
    value = payload({**RECORD, "status": "ON"})
    line = f'N C[2].Z[4].alarm.status="{value}"\r\n'.encode()
    connection.reader.feed_data(line + line)
    await asyncio.sleep(0.01)
    assert len(events) == 1 and len(other) == 1
    assert events[0][1][0].previous is None
    client._invalidate_alarm_trackers()
    await asyncio.sleep(0)
    assert events[-1] == (None, ())
    connection.reader.feed_data(line)
    await asyncio.sleep(0.01)
    assert events[-1][1][0].previous is None
    unsubscribe()
    unsubscribe_other()
    assert not client._alarm_trackers
    connection.reader.feed_eof()
    await reader_task


@pytest.mark.asyncio
async def test_slow_watch_does_not_block_other_zones_or_replace_live_state() -> None:
    client = RussoundRIOClient(RussoundConnectionHandler())
    client.is_connected = lambda: True
    client.rio_version = "01.16.03"
    started = asyncio.Event()
    release = asyncio.Event()

    async def request(cmd):
        if cmd == "GET System.Support.alarm":
            return "TRUE"
        if cmd == "GET C[2].Z[4].alarm.status":
            started.set()
            await release.wait()
        return '{"zoneAlarms":{"version":"1.0","alarms":[]}}'

    client.request = request
    pending = asyncio.create_task(
        client.watch_zone_alarms("C[2].Z[4]", lambda *_: None)
    )
    await asyncio.wait_for(started.wait(), 1)
    await asyncio.wait_for(client.watch_zone_alarms("C[2].Z[5]", lambda *_: None), 1)
    client._handle_alarm_notification("C[2].Z[4].alarm", payload(RECORD))
    release.set()
    await pending
    assert client._alarm_trackers["C[2].Z[4]"].snapshot.raw_json == payload(RECORD)


@pytest.mark.asyncio
async def test_watch_failure_removes_observer() -> None:
    client = RussoundRIOClient(RussoundConnectionHandler())
    client.is_connected = lambda: True
    client.rio_version = "01.16.03"
    client.request = AsyncMock(
        side_effect=lambda cmd: "TRUE"
        if cmd == "GET System.Support.alarm"
        else (_ for _ in ()).throw(CommandError("unsupported"))
    )
    with pytest.raises(CommandError):
        await client.watch_zone_alarms("C[2].Z[4]", lambda *_: None)
    assert not client._alarm_trackers and not client._alarm_observers


@pytest.mark.asyncio
async def test_watch_does_not_subscribe_if_controller_lacks_alarm_support() -> None:
    client = RussoundRIOClient(RussoundConnectionHandler())
    client.is_connected = lambda: True
    client.rio_version = "01.16.03"
    client.request = AsyncMock(return_value="FALSE")
    with pytest.raises(UnsupportedFeatureError):
        await client.watch_zone_alarms("C[2].Z[4]", lambda *_: None)
    client.request.assert_awaited_once_with("GET System.Support.alarm")
    assert not client._alarm_trackers


@pytest.mark.asyncio
async def test_reconnect_reissues_alarm_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = RussoundConnectionHandler()
    connection.reader = asyncio.StreamReader()
    connection.reader.feed_eof()
    connection.connect = AsyncMock()
    client = RussoundRIOClient(connection)
    client._alarm_trackers["C[2].Z[4]"] = AlarmTracker("C[2].Z[4]")
    client._alarm_observers["C[2].Z[4]"] = {lambda *_: None}
    client._load_controller = AsyncMock(
        return_value=type("Controller", (), {"controller_type": "test"})()
    )
    client.request = AsyncMock(
        side_effect=lambda cmd: {
            "VERSION": "01.16.03",
            "GET System.Support.alarm": "TRUE",
        }.get(cmd, "")
    )
    monkeypatch.setattr("aiorussound.rio.client.is_rnet_capable", lambda _: False)
    result = asyncio.get_running_loop().create_future()
    await client._connect_handler(result)
    assert result.result() is True
    assert any(
        call.args == ("WATCH C[2].Z[4] ON",) for call in client.request.await_args_list
    )
    assert client._alarm_trackers["C[2].Z[4]"].snapshot is None
