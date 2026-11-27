"""Shared helpers: logger, time, JSON encoding, API error type."""
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from aws_lambda_powertools import Logger

logger = Logger(service="p42-lost-found")


class ApiError(Exception):
    """An error returned to the caller as JSON with the given HTTP status."""

    def __init__(self, status, message, details=None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.details = details


def now_dt():
    return datetime.now(timezone.utc)


def to_iso(dt):
    """UTC timestamp with milliseconds; sorts correctly as a string."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def now_iso():
    return to_iso(now_dt())


def iso_in(seconds):
    return to_iso(now_dt() + timedelta(seconds=seconds))


def from_iso(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def millis_between(start_iso, end_iso):
    return (from_iso(end_iso) - from_iso(start_iso)).total_seconds() * 1000.0


def to_ddb(value):
    """DynamoDB does not accept floats; convert them to Decimal."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: to_ddb(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_ddb(v) for v in value]
    return value


def json_default(value):
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    raise TypeError("not JSON serializable: %r" % (value,))


def dumps(obj):
    return json.dumps(obj, default=json_default)
