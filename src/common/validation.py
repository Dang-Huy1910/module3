from datetime import datetime
import json
from pathlib import Path
from typing import Any, Dict
import jsonschema


class ValidationError(Exception):
    """Custom exception raised when an event violates schema or business logic."""

    def __init__(self, message: str, error_type: str = "VALIDATION_ERROR"):
        super().__init__(message)
        self.error_type = error_type


_SCHEMA_CACHE: Dict[str, Dict[str, Any]] = {}


def load_schema(schema_name: str) -> Dict[str, Any]:
    """Loads and caches a JSON schema from the contracts directory."""
    if schema_name not in _SCHEMA_CACHE:
        current_dir = Path(__file__).resolve().parent
        repo_root = current_dir.parent.parent
        schema_path = repo_root / "contracts" / schema_name

        if not schema_path.exists():
            raise FileNotFoundError(f"Schema not found at {schema_path}")

        with open(schema_path, "r", encoding="utf-8") as f:
            _SCHEMA_CACHE[schema_name] = json.load(f)

    return _SCHEMA_CACHE[schema_name]


def _validate_against_schema(event: Dict[str, Any], schema_name: str) -> None:
    """Validates an event dict against the named JSON schema."""
    if not isinstance(event, dict):
        raise ValidationError("Event payload must be a JSON object", error_type="SCHEMA_VIOLATION")

    schema = load_schema(schema_name)
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        raise ValidationError(f"Schema validation failed: {exc.message}", error_type="SCHEMA_VIOLATION") from exc


def _validate_utc_timestamp(event_time: Any) -> None:
    """Validates that event_time is a timezone-aware ISO-8601 timestamp."""
    if not isinstance(event_time, str) or not event_time.strip():
        raise ValidationError("Invalid event_time: must be a non-empty ISO-8601 string", error_type="INVARIANT_VIOLATION")

    raw = event_time.strip()
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValidationError(f"Invalid ISO-8601 event_time '{event_time}': {exc}", error_type="INVARIANT_VIOLATION") from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValidationError(
            f"Business invariant failed: event_time '{event_time}' must include UTC/timezone offset",
            error_type="INVARIANT_VIOLATION",
        )


def validate_order_created(event: Dict[str, Any]) -> None:
    """Validates an OrderCreated event against both JSON Schema and business invariants.

    Business Invariants:
    1. Boolean values must not be accepted for integer fields.
    2. total_amount must exactly equal sum(item['quantity'] * item['unit_price']).
    3. event_time must be a valid ISO-8601 UTC timestamp.
    """
    _validate_against_schema(event, "order_created.schema.json")

    if isinstance(event.get("event_version"), bool) or isinstance(event.get("total_amount"), bool):
        raise ValidationError(
            "Business invariant failed: boolean values are not allowed in integer fields",
            error_type="INVARIANT_VIOLATION",
        )

    for idx, item in enumerate(event["items"]):
        if isinstance(item.get("quantity"), bool) or isinstance(item.get("unit_price"), bool):
            raise ValidationError(
                f"Business invariant failed: boolean value in item[{idx}] integer field",
                error_type="INVARIANT_VIOLATION",
            )

    _validate_utc_timestamp(event["event_time"])

    calculated_total = sum(item["quantity"] * item["unit_price"] for item in event["items"])
    if event["total_amount"] != calculated_total:
        raise ValidationError(
            f"Business invariant failed: total_amount ({event['total_amount']}) "
            f"does not equal sum of items ({calculated_total})",
            error_type="INVARIANT_VIOLATION",
        )


def validate_product_viewed(event: Dict[str, Any]) -> None:
    """Validates a ProductViewed event against JSON Schema and UTC timestamp rule."""
    _validate_against_schema(event, "product_viewed.schema.json")

    if isinstance(event.get("event_version"), bool):
        raise ValidationError(
            "Business invariant failed: boolean values are not allowed in integer fields",
            error_type="INVARIANT_VIOLATION",
        )

    _validate_utc_timestamp(event["event_time"])
