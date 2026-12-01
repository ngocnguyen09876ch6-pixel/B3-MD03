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


def validate_order_created(event: Dict[str, Any]) -> None:
    """Validates an OrderCreated event against both JSON Schema and business invariants.

    Business Invariants:
    1. Boolean values must not be accepted for integer fields.
    2. total_amount must exactly equal sum(item['quantity'] * item['unit_price']).
    3. event_time must be a valid ISO-8601 UTC timestamp.
    """
    # TODO: Học viên hoàn thiện 2 tầng validation:
    # 1. Dùng jsonschema.validate() với schema 'order_created.schema.json'
    # 2. Kiểm tra Business Invariant: total_amount == sum(quantity * unit_price)
    # 3. Kiểm tra không chấp nhận kiểu boolean trong các trường số
    # 4. Kiểm tra timestamp UTC

    schema = load_schema("order_created.schema.json")
    for item in event["items"]:
        if isinstance(item["quantity"],bool):
            raise ValidationError(
                "items is not to be boolean"
            )
        if isinstance(item["unit_price"],bool):
            raise ValidationError(
                "unit_price is not to be boolean"
            )
    if isinstance(event["total_amount"],bool):
        raise ValidationError(
            "Total_amount is not to be boolean"
        )
    if isinstance(event["event_version"], bool):
        raise ValidationError(
            "event_version is not to be boolean"
        )
    jsonschema.validate(
        instance=event,
        schema=schema
    )
    calculated_total = sum(
            item["quantity"] * item["unit_price"]
            for item in event["items"]
        )
    if calculated_total != event["total_amount"]:
            raise ValidationError(
                "Business invariant failed",
                error_type="INVARIANT_VIOLATION"
            )
    event_time = datetime.fromisoformat(
    event["event_time"].replace("Z","+00:00")
    )
    if event_time.utcoffset() is None:
        raise ValidationError(
            "missing UTC"
        )
    if event_time.utcoffset().total_seconds() != 0 :
        raise ValidationError(
            "invalid offset time"
        )

def validate_product_viewed(event: Dict[str, Any]) -> None:
    """Validates a ProductViewed event against JSON Schema and UTC timestamp rule."""
    # TODO: Học viên hoàn thiện validation cho ProductViewed event
    schema = load_schema("product_viewed.schema.json")
    jsonschema.validate(
        instance=event,
        schema=schema
    )
    event_time = datetime.fromisoformat(
        event["event_time"].replace("Z","+00:00")
    )
    if event_time.utcoffset() is None:
        raise ValidationError(
            "missing UTC"
        )
    if event_time.utcoffset().total_seconds() != 0 :
            raise ValidationError(
                "invalid offset time"
        )

