from datetime import datetime, timezone
from typing import Optional


def _parse_event_date(event_time: Optional[str]) -> Optional[str]:
    """Parses an ISO-8601 timestamp and returns its UTC date (YYYY-MM-DD).

    Returns None when the value is missing, malformed, or has no timezone
    (a naive timestamp cannot be mapped to a UTC date deterministically).
    """
    if not isinstance(event_time, str) or not event_time.strip():
        return None

    raw = event_time.strip()
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None

    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%d")


def build_s3_key(
    topic: str,
    partition: int,
    offset: int,
    event_time: Optional[str] = None,
) -> str:
    """Builds deterministic S3 object key according to data contract:

    raw/topic=<topic>/dt=<UTC-event-date>/partition=<partition>/offset=<zero-padded-offset>.json
    If event_time is missing or invalid, stores under raw/invalid/ prefix:
    raw/invalid/topic=<topic>/partition=<partition>/offset=<zero-padded-offset>.json
    """
    padded_offset = f"{int(offset):020d}"
    event_date = _parse_event_date(event_time)

    if event_date is None:
        return f"raw/invalid/topic={topic}/partition={int(partition)}/offset={padded_offset}.json"

    return f"raw/topic={topic}/dt={event_date}/partition={int(partition)}/offset={padded_offset}.json"
