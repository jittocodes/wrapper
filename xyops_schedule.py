"""Turn ordinary five-field cron strings into xyOps schedule triggers."""

import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def schedule_trigger(cron: str, timezone: str, enabled: bool) -> dict:
    if timezone == "UTC":
        timezone = "Etc/UTC"
    try:
        ZoneInfo(timezone)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Unknown timezone: {timezone}") from exc

    parts = cron.split()
    if len(parts) != 5:
        raise ValueError("Use a five-field cron expression")
    if parts[2] != "*" and parts[4] != "*":
        raise ValueError("Restrict either day-of-month or weekday; xyOps combines both with AND")

    trigger = {"id": "schedule", "type": "schedule", "enabled": enabled, "timezone": timezone}
    bounds = [("minutes", 0, 59), ("hours", 0, 23), ("days", 1, 31),
              ("months", 1, 12), ("weekdays", 0, 7)]
    for part, (name, low, high) in zip(parts, bounds):
        if part != "*":
            values = parse_field(part, low, high)
            trigger[name] = sorted({value % 7 for value in values} if name == "weekdays" else values)
    return trigger


def parse_field(expression: str, low: int, high: int) -> set[int]:
    """Expand numeric lists, ranges and steps into the values xyOps expects."""
    values = set()
    for item in expression.split(","):
        match = re.fullmatch(r"(\*|[0-9]{1,2})(?:-([0-9]{1,2}))?(?:/([0-9]{1,2}))?", item)
        if not match:
            raise ValueError(f"Invalid cron field: {item}")
        start, end, step = match.groups()
        if (start == "*" and end) or (step and start != "*" and not end):
            raise ValueError(f"Unsupported cron field: {item}")
        first = low if start == "*" else int(start)
        last = high if start == "*" else int(end or start)
        increment = int(step or 1)
        if not low <= first <= last <= high or increment < 1:
            raise ValueError(f"Out of range cron field: {item}")
        values.update(range(first, last + 1, increment))
    return values
