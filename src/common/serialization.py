import json
from typing import Any, Dict


def serialize_event(event_data: Dict[str, Any]) -> bytes:
    """Serialize dictionary event to UTF-8 encoded JSON bytes.

    Ensures Vietnamese / Unicode characters are preserved correctly without ascii escaping.
    """
    return json.dumps(event_data, ensure_ascii=False).encode("utf-8")


def deserialize_event(raw_bytes: bytes) -> Dict[str, Any]:
    """Deserialize raw bytes into a Python dictionary.

    Raises:
        TypeError: If input is not bytes or bytearray.
        ValueError: If input is not valid UTF-8 or not valid JSON object.
    """
    if not isinstance(raw_bytes, (bytes, bytearray)):
        raise TypeError("raw_bytes must be bytes")

    try:
        decoded_str = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Invalid UTF-8 payload: {exc}") from exc

    try:
        payload = json.loads(decoded_str)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON format: {exc}") from exc

    if not isinstance(payload, dict):
        raise ValueError("Invalid JSON format: expected a JSON object")

    return payload
