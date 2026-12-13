"""Read controller-advertised alarm sound options."""

from __future__ import annotations

from dataclasses import dataclass
import json
import re

from aiorussound.exceptions import RussoundError
from aiorussound.rio.alarm import AlarmClient, require_zone_alarm_support


@dataclass(frozen=True)
class AlarmOption:
    """One source, favorite, or chime advertised by the controller."""

    option_id: int
    name: str
    chime_support: bool | None = None


@dataclass(frozen=True)
class AlarmOptions:
    """Sound options for a controller-zone alarm."""

    sources: tuple[AlarmOption, ...]
    favorites: tuple[AlarmOption, ...]
    chimes: tuple[AlarmOption, ...]


async def read_alarm_options(client: AlarmClient, zone: str) -> AlarmOptions:
    """Read and validate the controller's advertised alarm options."""
    if not re.fullmatch(r"C\[[1-9]\d*\]\.Z\[[1-9]\d*\]", zone):
        raise ValueError("Alarm options require a controller zone")
    await require_zone_alarm_support(client)
    value = await client.get_variable(zone, "alarm.option")
    try:
        document = json.loads(value)
        if not isinstance(document, dict):
            raise ValueError("Invalid alarm options document")
        root = document.get("alarmOptions", document.get("alarmsOptions"))
        if not isinstance(root, dict) or root["version"] != "1.0":
            raise ValueError("Unsupported alarm options format")
        options = root["options"]

        def parse(key: str) -> tuple[AlarmOption, ...]:
            entries = options[key]
            if not isinstance(entries, list):
                raise ValueError(f"Invalid {key} options")
            result = []
            ids: set[int] = set()
            for entry in entries:
                if not isinstance(entry, dict):
                    raise ValueError(f"Invalid {key} option")
                ident, name = entry["id"], entry["name"]
                support = entry.get("chimeSupport")
                if (
                    type(ident) is not int
                    or ident < 1
                    or ident in ids
                    or not isinstance(name, str)
                    or (support is not None and type(support) is not bool)
                ):
                    raise ValueError(f"Invalid {key} option")
                ids.add(ident)
                result.append(AlarmOption(ident, name, support))
            return tuple(result)

        return AlarmOptions(parse("sources"), parse("favorites"), parse("chimes"))
    except (KeyError, TypeError, ValueError) as err:
        raise RussoundError(f"Invalid alarm options for {zone}: {err}") from err


def validate_alarm_sound(options: AlarmOptions, config: dict) -> None:
    """Reject selections not advertised as usable by the controller."""
    if config["type"] == "FAVORITE":
        if config["favoriteId"] not in {item.option_id for item in options.favorites}:
            raise RussoundError(
                "Selected alarm favorite is not available on the controller"
            )
    elif config["type"] == "CHIME":
        if config["chimeId"] not in {item.option_id for item in options.chimes}:
            raise RussoundError(
                "Selected alarm chime is not available on the controller"
            )
        if not any(
            item.option_id == config["sourceId"] and item.chime_support is True
            for item in options.sources
        ):
            raise RussoundError(
                "Selected alarm source does not advertise chime support"
            )
    else:
        raise RussoundError("Selected alarm sound type is unsupported")
