
"""Validate and normalize incoming LANL host events."""

from datetime import datetime, timezone


def normalize_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Timestamp must be an ISO 8601 string")

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        raise ValueError("Timestamp must contain a timezone")

    return (
        parsed.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def normalize_lanl_event(event):
    if not isinstance(event, dict):
        raise ValueError("Event must be a JSON object")

    if event.get("dataset") != "lanl":
        raise ValueError("Expected a LANL event")

    host = event.get("host")

    if not isinstance(host, str) or not host.strip():
        raise ValueError("Missing host")

    return {
        **event,
        "host": host.strip(),
        "timestamp": normalize_timestamp(event.get("timestamp")),
        "orig_timestamp": normalize_timestamp(
            event.get("orig_timestamp")
        ),
    }
