import hashlib
import hmac
from datetime import datetime

REQUIRED_FIELDS = ["event_id", "member_id", "name", "email", "event_type", "event_time"]
EVENT_TYPES = {"login", "logout", "view_page", "update_profile", "purchase"}


def validate(event):
    """Return a list of problems. An empty list means the event is valid."""
    errors = []
    for field in REQUIRED_FIELDS:
        if event.get(field) in (None, ""):
            errors.append(f"missing {field}")
    if errors:
        return errors

    if not isinstance(event["member_id"], int):
        errors.append("member_id must be an integer")
    if "@" not in event["email"]:
        errors.append("email is not valid")
    if event["event_type"] not in EVENT_TYPES:
        errors.append(f"unknown event_type {event['event_type']}")
    try:
        datetime.fromisoformat(event["event_time"])
    except (TypeError, ValueError):
        errors.append("event_time is not a valid timestamp")
    return errors


def hash_email(email, salt):
    normalized = email.strip().lower()
    return hmac.new(salt.encode(), normalized.encode(), hashlib.sha256).hexdigest()


def mask_name(name):
    return " ".join(part[0].upper() + "." for part in name.split())


def mask_event(event, salt):
    return {
        "event_id": event["event_id"],
        "member_id": event["member_id"],
        "email_hash": hash_email(event["email"], salt),
        "email_domain": event["email"].rsplit("@", 1)[1].lower(),
        "name_masked": mask_name(event["name"]),
        "city": event.get("city"),
        "country": event.get("country"),
        "event_type": event["event_type"],
        "event_time": event["event_time"],
    }