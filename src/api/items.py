"""Item reporting logic: transactional outbox write, idempotency, status changes, reads."""
import base64
import hashlib
import json
import os
import uuid

from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError

import aws
import outbox
from common import ApiError, logger, now_iso, to_ddb

EVENT_TYPES = {"LOST": "ITEM_LOST_REPORTED", "FOUND": "ITEM_FOUND_REPORTED"}
TRANSITIONS = {"OPEN": {"CLAIMED", "CLOSED"}, "MATCHED": {"CLAIMED", "CLOSED"}, "CLAIMED": {"CLOSED"}, "CLOSED": set()}
_serializer = TypeSerializer()


def _serialize(item):
    return {k: _serializer.serialize(to_ddb(v)) for k, v in item.items()}


def _ids(reporter_id, idempotency_key):
    """With an Idempotency-Key the IDs are deterministic, so a repeated request maps to the same records."""
    if idempotency_key:
        item_id = str(uuid.uuid5(uuid.NAMESPACE_URL, "p42:item:%s:%s" % (reporter_id, idempotency_key)))
        event_id = "evt-" + str(uuid.uuid5(uuid.NAMESPACE_URL, "p42:event:%s:%s" % (reporter_id, idempotency_key)))
    else:
        item_id = str(uuid.uuid4())
        event_id = "evt-" + str(uuid.uuid4())
    return item_id, event_id


def _payload_hash(item_type, data):
    raw = json.dumps({"type": item_type, **data}, sort_keys=True)
    return hashlib.sha256(raw.encode()).hexdigest()


def _result(item_id, event_id, item_type, status, replay):
    return {
        "itemId": item_id,
        "eventId": event_id,
        "eventType": EVENT_TYPES[item_type],
        "eventStatus": status,
        "idempotentReplay": replay,
        "message": "Report accepted. Matching runs asynchronously.",
    }


def create_report(claims, item_type, data, idempotency_key, request_id, skip_publish=False):
    """Store the item and its event in ONE transaction (outbox), then publish the event.

    Returns (result_dict, http_status): 202 for a new report, 200 for an idempotent replay.
    skip_publish simulates a publish failure (used only for the controlled failure experiment F5).
    """
    reporter_id = claims["sub"]
    item_id, event_id = _ids(reporter_id, idempotency_key)
    now = now_iso()
    payload_hash = _payload_hash(item_type, data)

    item = {
        "itemId": item_id,
        "type": item_type,
        "category": data["category"],
        "categoryType": "%s#%s" % (data["category"], item_type),
        "title": data["title"],
        "description": data["description"],
        "locationText": data["locationText"],
        "eventDate": data["eventDate"],
        "reporterId": reporter_id,
        "contactEmail": claims.get("email", ""),
        "status": "OPEN",
        "version": 1,
        "createdAt": now,
        "updatedAt": now,
    }
    for optional in ("color", "brand", "latitude", "longitude"):
        if optional in data:
            item[optional] = data[optional]

    event = {
        "eventId": event_id,
        "eventType": EVENT_TYPES[item_type],
        "itemId": item_id,
        "itemType": item_type,
        "reporterId": reporter_id,
        "status": "PENDING_PUBLISH",
        "attempts": 0,
        "correlationId": request_id,
        "payloadHash": payload_hash,
        "createdAt": now,
    }

    try:
        aws.ddb_client().transact_write_items(TransactItems=[
            {"Put": {"TableName": os.environ["ITEMS_TABLE"], "Item": _serialize(item),
                     "ConditionExpression": "attribute_not_exists(itemId)"}},
            {"Put": {"TableName": os.environ["EVENTS_TABLE"], "Item": _serialize(event),
                     "ConditionExpression": "attribute_not_exists(eventId)"}},
        ])
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "TransactionCanceledException" and idempotency_key:
            return _replay(item_id, event_id, item_type, payload_hash)
        raise

    logger.info("item and event stored", extra={"action": "create_report", "outcome": "ok",
                                                "itemId": item_id, "eventId": event_id, "type": item_type})
    published = False if skip_publish else outbox.try_publish(event)
    status = "PUBLISHED" if published else "PENDING_PUBLISH"
    return _result(item_id, event_id, item_type, status, False), 202


def _replay(item_id, event_id, item_type, payload_hash):
    """The same Idempotency-Key was used before: return the original result and create nothing new."""
    existing = aws.table("EVENTS_TABLE").get_item(Key={"eventId": event_id}).get("Item")
    if existing is None:
        raise ApiError(409, "A request with this Idempotency-Key is still being processed; retry shortly")
    if existing.get("payloadHash") != payload_hash:
        raise ApiError(409, "This Idempotency-Key was already used with a different request")
    status = existing["status"]
    if status == "PENDING_PUBLISH" and outbox.try_publish(existing):
        status = "PUBLISHED"
    logger.info("duplicate request ignored", extra={"action": "create_report", "outcome": "idempotent_replay",
                                                    "itemId": item_id, "eventId": event_id})
    try:
        from stats import bump
        bump("duplicatesPrevented")
    except Exception:  # counters must never break a request
        logger.warning("could not update duplicate counter")
    return _result(item_id, event_id, item_type, status, True), 200


def change_status(item, new_status, request_id):
    """Change an item's status and store an ITEM_STATUS_CHANGED event in one transaction, then publish it."""
    current = item["status"]
    if new_status not in TRANSITIONS.get(current, set()):
        raise ApiError(409, "Cannot change status from %s to %s" % (current, new_status))
    now = now_iso()
    event_id = "evt-" + str(uuid.uuid4())
    event = {
        "eventId": event_id,
        "eventType": "ITEM_STATUS_CHANGED",
        "itemId": item["itemId"],
        "itemType": item["type"],
        "reporterId": item["reporterId"],
        "newStatus": new_status,
        "status": "PENDING_PUBLISH",
        "attempts": 0,
        "correlationId": request_id,
        "createdAt": now,
    }
    try:
        aws.ddb_client().transact_write_items(TransactItems=[
            {"Update": {
                "TableName": os.environ["ITEMS_TABLE"],
                "Key": {"itemId": {"S": item["itemId"]}},
                "UpdateExpression": "SET #s = :new, updatedAt = :t, version = version + :one",
                "ConditionExpression": "#s = :cur AND version = :v",
                "ExpressionAttributeNames": {"#s": "status"},
                "ExpressionAttributeValues": {":new": {"S": new_status}, ":t": {"S": now}, ":one": {"N": "1"},
                                              ":cur": {"S": current}, ":v": {"N": str(int(item["version"]))}},
            }},
            {"Put": {"TableName": os.environ["EVENTS_TABLE"], "Item": _serialize(event),
                     "ConditionExpression": "attribute_not_exists(eventId)"}},
        ])
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "TransactionCanceledException":
            raise ApiError(409, "The item was changed by another request; reload and retry")
        raise
    published = outbox.try_publish(event)
    logger.info("item status changed", extra={"action": "change_status", "outcome": "ok",
                                              "itemId": item["itemId"], "newStatus": new_status})
    return {"itemId": item["itemId"], "status": new_status, "eventId": event_id,
            "eventStatus": "PUBLISHED" if published else "PENDING_PUBLISH"}


def get_item(item_id):
    return aws.table("ITEMS_TABLE").get_item(Key={"itemId": item_id}).get("Item")


def _encode_token(key):
    return base64.urlsafe_b64encode(json.dumps(key).encode()).decode()


def _decode_token(token, reporter_id):
    try:
        key = json.loads(base64.urlsafe_b64decode(token.encode()).decode())
        if not isinstance(key, dict) or set(key) != {"itemId", "reporterId", "createdAt"}:
            raise ValueError("bad key")
        if key["reporterId"] != reporter_id:
            raise ValueError("token belongs to another user")
        return key
    except Exception:
        raise ApiError(400, "Invalid nextToken")


def list_items(reporter_id, limit, next_token):
    """The caller's own items, newest first."""
    kwargs = {"IndexName": "reporter-index", "KeyConditionExpression": Key("reporterId").eq(reporter_id),
              "ScanIndexForward": False, "Limit": limit}
    if next_token:
        kwargs["ExclusiveStartKey"] = _decode_token(next_token, reporter_id)
    resp = aws.table("ITEMS_TABLE").query(**kwargs)
    token = _encode_token(resp["LastEvaluatedKey"]) if resp.get("LastEvaluatedKey") else None
    return resp.get("Items", []), token


def list_events(item_id):
    """Event history of one item, oldest first."""
    resp = aws.table("EVENTS_TABLE").query(IndexName="item-index", KeyConditionExpression=Key("itemId").eq(item_id),
                                           ScanIndexForward=True, Limit=100)
    events = resp.get("Items", [])
    for e in events:
        e.pop("payloadHash", None)  # internal field
    return events


def list_matches(item):
    """Matches of one item with a short summary of the other item (never its contact details)."""
    index = "lost-index" if item["type"] == "LOST" else "found-index"
    attr = "lostItemId" if item["type"] == "LOST" else "foundItemId"
    other_attr = "foundItemId" if item["type"] == "LOST" else "lostItemId"
    resp = aws.table("MATCHES_TABLE").query(IndexName=index, KeyConditionExpression=Key(attr).eq(item["itemId"]),
                                            ScanIndexForward=False, Limit=20)
    out = []
    for m in resp.get("Items", []):
        other = get_item(m[other_attr]) or {}
        out.append({
            "matchId": m["matchId"],
            "score": m["score"],
            "scoreBreakdown": m.get("scoreBreakdown", {}),
            "notificationStatus": m["notificationStatus"],
            "createdAt": m["createdAt"],
            "notifiedAt": m.get("notifiedAt"),
            "notifyAttempts": m.get("notifyAttempts", 0),
            "otherItem": {k: other.get(k) for k in ("itemId", "type", "category", "title", "locationText",
                                                   "eventDate", "status")},
        })
    return out
