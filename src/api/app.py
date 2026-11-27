"""P42 REST API: reporting, reads, status changes and admin tools (all under /v1)."""
import os
import re

from aws_lambda_powertools.event_handler import APIGatewayHttpResolver, Response, content_types

import admin
import items
from common import ApiError, dumps, logger, now_iso
from validation import validate_idempotency_key, validate_item

app = APIGatewayHttpResolver()


# ---------------- helpers ----------------
def _json(status, body, headers=None):
    return Response(status_code=status, content_type=content_types.APPLICATION_JSON,
                    body=dumps(body), headers=headers)


def _claims():
    ctx = app.current_event.raw_event.get("requestContext", {})
    claims = ctx.get("authorizer", {}).get("jwt", {}).get("claims")
    if not claims or "sub" not in claims:
        raise ApiError(401, "Unauthorized")
    return claims


def _groups(claims):
    """HTTP API passes array claims as a string such as '[admin user]'."""
    raw = claims.get("cognito:groups")
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(g) for g in raw]
    return [g for g in re.split(r"[\s,\[\]]+", str(raw)) if g]


def _require_role(claims, allowed):
    if not set(_groups(claims)) & set(allowed):
        logger.warning("access denied", extra={"action": "authorize", "outcome": "forbidden"})
        raise ApiError(403, "Forbidden: your account has no permission for this action")


def _is_admin(claims):
    return "admin" in _groups(claims)


def _load_item_for(claims, item_id):
    """Fetch an item and enforce ownership: only the reporter or an admin may see it."""
    item = items.get_item(item_id)
    if item is None:
        raise ApiError(404, "Item not found")
    if item["reporterId"] != claims["sub"] and not _is_admin(claims):
        logger.warning("access denied", extra={"action": "authorize", "outcome": "forbidden", "itemId": item_id})
        raise ApiError(403, "Forbidden: this item belongs to another user")
    return item


def _body():
    try:
        return app.current_event.json_body
    except Exception:
        raise ApiError(400, "Request body is not valid JSON")


def _request_id():
    return app.current_event.request_context.request_id


def _report(item_type):
    claims = _claims()
    _require_role(claims, ("user", "admin"))
    headers = app.current_event.headers
    key = validate_idempotency_key(headers.get("Idempotency-Key"))
    data = validate_item(_body())
    # Controlled failure experiment F5: only admins, only when fault injection is enabled
    skip_publish = (os.environ.get("FAULT_INJECTION") == "true" and _is_admin(claims) and
                    (headers.get("X-Fail-Publish") or "") == "true")
    result, status = items.create_report(claims, item_type, data, key, _request_id(), skip_publish)
    headers = {"Idempotent-Replayed": "true"} if result["idempotentReplay"] else None
    return _json(status, result, headers)


# ---------------- public / identity ----------------
@app.get("/v1/health")
def health():
    return _json(200, {"status": "ok", "service": "p42-lost-found", "time": now_iso()})


@app.get("/v1/whoami")
def whoami():
    claims = _claims()
    groups = _groups(claims)
    return _json(200, {"userId": claims.get("sub"), "email": claims.get("email"),
                       "groups": groups, "isAdmin": "admin" in groups})


# ---------------- items ----------------
@app.post("/v1/items/lost")
def report_lost():
    return _report("LOST")


@app.post("/v1/items/found")
def report_found():
    return _report("FOUND")


@app.get("/v1/items")
def list_my_items():
    claims = _claims()
    raw_limit = app.current_event.get_query_string_value("limit", default_value="20")
    try:
        limit = int(raw_limit)
        if not 1 <= limit <= 50:
            raise ValueError
    except ValueError:
        raise ApiError(400, "limit must be an integer between 1 and 50")
    token = app.current_event.get_query_string_value("nextToken", default_value=None)
    found, next_token = items.list_items(claims["sub"], limit, token)
    body = {"items": found}
    if next_token:
        body["nextToken"] = next_token
    return _json(200, body)


@app.get("/v1/items/<item_id>")
def get_item(item_id):
    return _json(200, _load_item_for(_claims(), item_id))


@app.get("/v1/items/<item_id>/matches")
def get_item_matches(item_id):
    item = _load_item_for(_claims(), item_id)
    return _json(200, {"itemId": item_id, "matches": items.list_matches(item)})


@app.get("/v1/items/<item_id>/events")
def get_item_events(item_id):
    _load_item_for(_claims(), item_id)
    return _json(200, {"itemId": item_id, "events": items.list_events(item_id)})


@app.patch("/v1/items/<item_id>/status")
def patch_status(item_id):
    claims = _claims()
    item = _load_item_for(claims, item_id)
    body = _body()
    new_status = body.get("status") if isinstance(body, dict) else None
    if new_status not in ("CLAIMED", "CLOSED"):
        raise ApiError(400, "Validation failed", [{"field": "status", "message": "must be CLAIMED or CLOSED"}])
    return _json(200, items.change_status(item, new_status, _request_id()))


# ---------------- admin ----------------
@app.get("/v1/admin/metrics")
def admin_metrics():
    _require_role(_claims(), ("admin",))
    return _json(200, admin.metrics())


@app.get("/v1/admin/events")
def admin_events():
    _require_role(_claims(), ("admin",))
    status = app.current_event.get_query_string_value("status", default_value="FAILED")
    return _json(200, {"status": status, "events": admin.list_events_by_status(status)})


@app.post("/v1/admin/events/replay")
def admin_replay():
    claims = _claims()
    _require_role(claims, ("admin",))
    n = admin.replay_dead_letters()
    logger.info("admin replay", extra={"action": "admin_replay", "outcome": "ok", "replayed": n,
                                       "admin": claims["sub"]})
    return _json(200, {"replayed": n})


@app.post("/v1/admin/events/sweep")
def admin_sweep():
    claims = _claims()
    _require_role(claims, ("admin",))
    return _json(200, admin.sweep())


# ---------------- error handling ----------------
@app.exception_handler(ApiError)
def handle_api_error(exc):
    body = {"error": exc.message}
    if exc.details:
        body["details"] = exc.details
    return _json(exc.status, body)


@app.not_found
def handle_not_found(exc):
    return _json(404, {"error": "not found"})


@app.exception_handler(Exception)
def handle_unexpected(exc):
    logger.exception("unhandled error", extra={"action": "api_request", "outcome": "error"})
    return _json(500, {"error": "internal server error"})


@logger.inject_lambda_context(correlation_id_path="requestContext.requestId")
def lambda_handler(event, context):
    return app.resolve(event, context)
