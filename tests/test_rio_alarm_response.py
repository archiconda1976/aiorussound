"""Tests for RIO alarm status response framing."""

import json

import pytest

from aiorussound.rio.client import RussoundRIOClient


@pytest.mark.parametrize("tag", ["S", "N"])
def test_alarm_status_preserves_embedded_json(tag: str) -> None:
    """Both GET and WATCH preserve the controller's unescaped JSON value."""
    value = '{"zoneAlarms":{"version":"1.0","alarms":[{"id":1,"enable":true,"days":{"monday":true}}]}}'
    response = f'{tag} C[2].Z[4].alarm.status="{value}"\r\n'.encode()

    message = RussoundRIOClient.process_response(response)

    assert message is not None
    assert message.type == tag
    assert message.branch == "C[2].Z[4].alarm"
    assert message.leaf == "status"
    assert message.value == value
    assert json.loads(message.value)["zoneAlarms"]["alarms"][0]["enable"] is True


def test_regular_quoted_response_is_unchanged() -> None:
    """Ordinary values retain their existing interpretation."""
    message = RussoundRIOClient.process_response(b'N C[2].Z[4].name="Ben\'s Room"\r\n')

    assert message is not None
    assert message.value == "Ben's Room"


@pytest.mark.parametrize("key", ["option", "config"])
def test_other_alarm_json_values(key: str) -> None:
    """Alarm options and configuration use the same JSON framing."""
    value = '{"version":"1.0","nested":{"name":"Test"}}'
    message = RussoundRIOClient.process_response(
        f'S C[2].Z[4].alarm.{key}="{value}"\r\n'.encode()
    )

    assert message is not None
    assert message.leaf == key
    assert message.value == value
