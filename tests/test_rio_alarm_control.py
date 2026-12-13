"""Simulated controller tests for guarded alarm edits."""

import asyncio
import copy
import json

import pytest

from aiorussound.exceptions import CommandError, RussoundError, UnsupportedFeatureError
from aiorussound.rio.alarm_control import (
    AlarmActionUnconfirmed,
    AlarmActionUnavailable,
    AlarmUpdateConflict,
    AlarmUpdateUnconfirmed,
    act_on_ringing_alarm,
    update_existing_alarm,
)

RECORD = {
    "valid": True,
    "name": "Alarm 1",
    "id": 1,
    "status": "OFF",
    "enable": True,
    "schedule": False,
    "minute": 350,
    "type": "FAVORITE",
    "sourceId": 4,
    "chimeId": 1,
    "favoriteId": 15,
    "volume": 10,
    "rampVolume": True,
    "duration": 3600,
    "snoozeTime": 15,
    "shuffle": False,
    "repeat": True,
    "days": {
        "once": False,
        "monday": True,
        "tuesday": True,
        "wednesday": True,
        "thursday": True,
        "friday": True,
        "saturday": False,
        "sunday": False,
    },
}


class Controller:
    rio_version = "01.16.03"

    def __init__(self) -> None:
        self.alarm = copy.deepcopy(RECORD)
        self.commands: list[str] = []
        self.reads = 0
        self.external_change = False
        self.ignore_write = False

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
                            "favorites": [
                                {"id": 15, "name": "Existing"},
                                {"id": 2, "name": "New"},
                            ],
                            "chimes": [{"id": 1, "name": "Chime"}],
                        },
                    }
                }
            )
        assert (device, key) == ("C[2].Z[4]", "alarm.status")
        self.reads += 1
        if self.external_change and self.reads == 2:
            self.alarm["volume"] = 11
        return json.dumps({"zoneAlarms": {"version": "1.0", "alarms": [self.alarm]}})

    async def request(self, command: str) -> str:
        self.commands.append(command)
        if not self.ignore_write:
            quoted = command.split("!saveAlarm ", 1)[1]
            self.alarm = json.loads(json.loads(quoted)) | {"status": "OFF"}
        return ""


@pytest.mark.asyncio
async def test_edit_preserves_unrelated_fields_and_reads_back() -> None:
    controller = Controller()
    result = await update_existing_alarm(
        controller,
        "C[2].Z[4]",
        1,
        asyncio.Lock(),
        minute=420,
        weekdays=("monday", "friday"),
        once=False,
    )
    assert result.alarms[0].minute == 420
    assert result.alarms[0].weekdays == ("monday", "friday")
    for key in ("enable", "volume", "snoozeTime", "favoriteId", "duration", "repeat"):
        assert controller.alarm[key] == RECORD[key]
    assert controller.reads == 3 and len(controller.commands) == 1


@pytest.mark.asyncio
async def test_edit_name_sound_and_volume_preserves_omitted_fields() -> None:
    controller = Controller()
    result = await update_existing_alarm(
        controller,
        "C[2].Z[4]",
        1,
        asyncio.Lock(),
        name="Updated",
        favorite_id=2,
        volume=11,
        snooze_minutes=5,
    )
    assert result.alarms[0].name == "Updated"
    assert controller.alarm["favoriteId"] == 2 and controller.alarm["volume"] == 11
    assert controller.alarm["snoozeTime"] == 5
    assert controller.alarm["enable"] == RECORD["enable"]
    assert controller.alarm["days"] == RECORD["days"]


@pytest.mark.asyncio
async def test_edit_rejects_unadvertised_favorite() -> None:
    controller = Controller()
    with pytest.raises(RussoundError, match="favorite is not available"):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), favorite_id=3
        )
    assert not controller.commands


@pytest.mark.asyncio
async def test_enable_update_preserves_disabled_schedule() -> None:
    controller = Controller()
    controller.alarm["enable"] = False
    await update_existing_alarm(
        controller, "C[2].Z[4]", 1, asyncio.Lock(), enabled=True
    )
    assert controller.alarm["enable"] is True
    assert (
        controller.alarm["minute"] == 350 and controller.alarm["days"] == RECORD["days"]
    )


@pytest.mark.asyncio
async def test_external_change_before_write_is_rejected() -> None:
    controller = Controller()
    controller.external_change = True
    with pytest.raises(AlarmUpdateConflict):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), minute=400
        )
    assert not controller.commands


@pytest.mark.asyncio
async def test_unconfirmed_write_is_not_retried() -> None:
    controller = Controller()
    controller.ignore_write = True
    with pytest.raises(AlarmUpdateUnconfirmed):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), minute=400
        )
    assert len(controller.commands) == 1


@pytest.mark.asyncio
async def test_timeout_does_not_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    controller = Controller()
    monkeypatch.setattr("aiorussound.rio.alarm_control.TIMEOUT", 0.01)

    async def timed_out(command: str) -> str:
        controller.commands.append(command)
        await asyncio.sleep(1)
        return ""

    controller.request = timed_out
    with pytest.raises(AlarmUpdateUnconfirmed):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), minute=400
        )
    assert len(controller.commands) == 1


@pytest.mark.asyncio
async def test_controller_rejection_preserves_error() -> None:
    controller = Controller()

    async def reject(command: str) -> str:
        raise CommandError("Not supported")

    controller.request = reject
    with pytest.raises(CommandError, match="Not supported"):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), minute=400
        )


class RingingController(Controller):
    def __init__(self) -> None:
        super().__init__()
        self.alarm["status"] = "ON"
        self.ignore_action = False

    async def request(self, command: str) -> str:
        self.commands.append(command)
        if not self.ignore_action:
            self.alarm["status"] = (
                "SNOOZE" if command.endswith("!snoozeAlarm") else "OFF"
            )
        return ""


@pytest.mark.parametrize(
    "action,expected,event",
    [("snooze", "SNOOZE", "snoozeAlarm"), ("dismiss", "OFF", "dismissAlarm")],
)
@pytest.mark.asyncio
async def test_alarm_action_confirms_state_and_preserves_schedule(
    action: str, expected: str, event: str
) -> None:
    controller = RingingController()
    original = copy.deepcopy(controller.alarm)
    result = await act_on_ringing_alarm(
        controller, "C[2].Z[4]", 1, action, asyncio.Lock(), {}
    )
    assert result.alarms[0].state == expected
    assert controller.commands == [f"EVENT C[2].Z[4]!{event}"]
    assert {k: v for k, v in controller.alarm.items() if k != "status"} == {
        k: v for k, v in original.items() if k != "status"
    }


@pytest.mark.parametrize("state,alarm_id", [("OFF", 1), ("SNOOZE", 1), ("ON", 2)])
@pytest.mark.asyncio
async def test_alarm_action_rejects_inactive_or_wrong_alarm(
    state: str, alarm_id: int
) -> None:
    controller = RingingController()
    controller.alarm["status"] = state
    with pytest.raises(AlarmActionUnavailable):
        await act_on_ringing_alarm(
            controller, "C[2].Z[4]", alarm_id, "dismiss", asyncio.Lock(), {}
        )
    assert not controller.commands


@pytest.mark.asyncio
async def test_unconfirmed_snooze_blocks_duplicate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller = RingingController()
    controller.ignore_action = True
    uncertain: dict[str, int] = {}
    lock = asyncio.Lock()
    monkeypatch.setattr("aiorussound.rio.alarm_control.TIMEOUT", 0.01)
    with pytest.raises(AlarmActionUnconfirmed):
        await act_on_ringing_alarm(
            controller, "C[2].Z[4]", 1, "snooze", lock, uncertain
        )
    with pytest.raises(AlarmActionUnavailable):
        await act_on_ringing_alarm(
            controller, "C[2].Z[4]", 1, "snooze", lock, uncertain
        )
    with pytest.raises(AlarmActionUnavailable):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, lock, uncertain=uncertain, minute=400
        )
    assert len(controller.commands) == 1
    controller.alarm["status"] = "SNOOZE"
    with pytest.raises(AlarmActionUnavailable):
        await act_on_ringing_alarm(
            controller, "C[2].Z[4]", 1, "snooze", lock, uncertain
        )
    assert not uncertain


@pytest.mark.asyncio
async def test_unknown_fields_refuse_write() -> None:
    controller = Controller()
    controller.alarm["futureField"] = 1
    with pytest.raises(UnsupportedFeatureError):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), minute=400
        )
    assert not controller.commands


@pytest.mark.parametrize(
    "kwargs",
    [
        {"minute": 1440},
        {"weekdays": (), "once": False},
        {"weekdays": ("monday", "monday"), "once": False},
        {"enabled": "yes"},
    ],
)
@pytest.mark.asyncio
async def test_invalid_input_never_sends_a_write(kwargs: dict) -> None:
    controller = Controller()
    with pytest.raises(ValueError):
        await update_existing_alarm(
            controller, "C[2].Z[4]", 1, asyncio.Lock(), **kwargs
        )
    assert not controller.commands and controller.reads == 0
