from datetime import datetime, timezone
from typing import Union


def window_start_utc(event_time: Union[str, datetime]) -> str:
    """Converts a timezone-aware ISO-8601 timestamp to UTC and floors it to a 1-minute window.

    Output format: YYYY-MM-DDTHH:MM:00Z

    Raises:
        ValueError: If event_time is naive (lacks timezone) or malformed.
    """
    if isinstance(event_time, str):
        raw = event_time.strip()
        if not raw:
            raise ValueError("Malformed ISO-8601 timestamp: empty string")
        if raw.endswith(("Z", "z")):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(f"Malformed ISO-8601 timestamp '{event_time}': {exc}") from exc
    elif isinstance(event_time, datetime):
        dt = event_time
    else:
        raise ValueError(f"Unsupported event_time type: {type(event_time).__name__}")

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Timestamp is timezone-naive (missing Z or offset): {event_time}")

    dt_utc = dt.astimezone(timezone.utc).replace(second=0, microsecond=0)
    return dt_utc.strftime("%Y-%m-%dT%H:%M:00Z")
