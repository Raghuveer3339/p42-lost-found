"""Input validation. Every rule is reported back to the caller as a 400 with field-level details."""
import re
from datetime import date, datetime, timedelta, timezone

from common import ApiError

CATEGORIES = ("electronics", "wallet", "bag", "keys", "documents", "clothing", "jewellery", "books", "other")

_IDEMPOTENCY_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def validate_idempotency_key(value):
    if value is None:
        return None
    if not _IDEMPOTENCY_RE.match(value):
        raise ApiError(400, "Invalid Idempotency-Key", [
            {"field": "Idempotency-Key", "message": "must be 1-64 characters: letters, digits, '_' or '-'"}])
    return value


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate_item(body):
    """Validate and normalise a lost/found report. Returns a clean dict or raises ApiError(400)."""
    if not isinstance(body, dict):
        raise ApiError(400, "Request body must be a JSON object")

    errors = []

    def text(field, required, lo, hi):
        value = body.get(field)
        if value is None or (isinstance(value, str) and value.strip() == ""):
            if required:
                errors.append({"field": field, "message": "is required"})
            return None
        if not isinstance(value, str):
            errors.append({"field": field, "message": "must be a string"})
            return None
        value = value.strip()
        if len(value) < lo or len(value) > hi:
            errors.append({"field": field, "message": "must be %d-%d characters" % (lo, hi)})
            return None
        return value

    category = text("category", True, 2, 30)
    if category is not None:
        category = category.lower()
        if category not in CATEGORIES:
            errors.append({"field": "category", "message": "must be one of: " + ", ".join(CATEGORIES)})
            category = None

    title = text("title", True, 3, 100)
    description = text("description", False, 1, 1000)
    color = text("color", False, 1, 30)
    brand = text("brand", False, 1, 50)
    location_text = text("locationText", True, 2, 200)

    lat, lon = body.get("latitude"), body.get("longitude")
    if (lat is None) != (lon is None):
        errors.append({"field": "latitude/longitude", "message": "provide both or neither"})
    elif lat is not None:
        if not (_is_number(lat) and -90 <= lat <= 90):
            errors.append({"field": "latitude", "message": "must be a number between -90 and 90"})
        if not (_is_number(lon) and -180 <= lon <= 180):
            errors.append({"field": "longitude", "message": "must be a number between -180 and 180"})

    event_date = body.get("eventDate")
    if event_date is None:
        errors.append({"field": "eventDate", "message": "is required"})
    elif not isinstance(event_date, str) or not _DATE_RE.match(event_date):
        errors.append({"field": "eventDate", "message": "must be a date in YYYY-MM-DD format"})
    else:
        try:
            parsed = date.fromisoformat(event_date)
        except ValueError:
            errors.append({"field": "eventDate", "message": "must be a real calendar date"})
        else:
            # one day of tolerance so users ahead of UTC (for example India) can report "today"
            if parsed > datetime.now(timezone.utc).date() + timedelta(days=1):
                errors.append({"field": "eventDate", "message": "cannot be in the future"})

    if errors:
        raise ApiError(400, "Validation failed", errors)

    clean = {
        "category": category,
        "title": title,
        "description": description or "",
        "locationText": location_text,
        "eventDate": event_date,
    }
    if color:
        clean["color"] = color.lower()
    if brand:
        clean["brand"] = brand
    if lat is not None:
        clean["latitude"] = lat
        clean["longitude"] = lon
    return clean
