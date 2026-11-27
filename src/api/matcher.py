"""Matcher: consumes event messages from SQS, claims each event exactly once, creates matches.

Reliability features (each is demonstrated in the failure experiments):
  * conditional claim with a lease      -> duplicate or concurrent deliveries do nothing
  * partial batch failure               -> one bad message never blocks the others
  * FAILED / DEAD_LETTERED bookkeeping  -> failures are visible in the event history
  * deterministic match IDs             -> the same pair is never stored twice
"""
import json
import os
import re

from aws_lambda_powertools import Metrics
from aws_lambda_powertools.metrics import MetricUnit
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

import aws
import matching
import stats
from common import iso_in, logger, millis_between, now_iso, to_ddb

metrics = Metrics(namespace="P42LostFound", service="p42-lost-found")
MAX_RECEIVE = 3
LEASE_SECONDS = 60
ACTIVE_ITEM_STATUSES = ("OPEN", "MATCHED")
_FAULT_RE = re.compile(r"\[\[FAIL:(\d+)\]\]")


def _is_conditional_failure(exc):
    return exc.response["Error"]["Code"] == "ConditionalCheckFailedException"


def maybe_inject_failure(item, event):
    """Controlled failure experiment: a title containing [[FAIL:n]] makes the first n attempts fail."""
    if os.environ.get("FAULT_INJECTION") != "true":
        return
    m = _FAULT_RE.search(item.get("title", ""))
    if m and int(event.get("attempts", 0)) <= int(m.group(1)):
        raise RuntimeError("injected failure on attempt %d" % int(event.get("attempts", 0)))


def claim_event(event_id):
    """Atomically claim the event. Returns the event, or None if it was already handled (duplicate)."""
    now = now_iso()
    try:
        resp = aws.table("EVENTS_TABLE").update_item(
            Key={"eventId": event_id},
            UpdateExpression="SET #s = :processing, leaseExpiresAt = :lease, startedAt = :now ADD attempts :one",
            ConditionExpression="attribute_exists(eventId) AND (#s IN (:pp, :pub, :failed, :replayed) "
                                "OR (#s = :processing AND leaseExpiresAt < :now))",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":processing": "PROCESSING", ":lease": iso_in(LEASE_SECONDS), ":now": now,
                                       ":one": 1, ":pp": "PENDING_PUBLISH", ":pub": "PUBLISHED",
                                       ":failed": "FAILED", ":replayed": "REPLAYED"},
            ReturnValues="ALL_NEW")
        return resp["Attributes"]
    except ClientError as exc:
        if not _is_conditional_failure(exc):
            raise
    existing = aws.table("EVENTS_TABLE").get_item(Key={"eventId": event_id}).get("Item")
    if existing is None:
        raise RuntimeError("event %s not found" % event_id)  # retried by SQS
    stats.bump("duplicatesPrevented")
    metrics.add_metric(name="DuplicatesPrevented", unit=MetricUnit.Count, value=1)
    logger.info("duplicate event ignored", extra={"action": "claim_event", "outcome": "duplicate",
                                                  "eventId": event_id, "currentStatus": existing.get("status")})
    return None


def _mark_items_matched(*item_ids):
    for item_id in item_ids:
        try:
            aws.table("ITEMS_TABLE").update_item(
                Key={"itemId": item_id}, UpdateExpression="SET #s = :m, updatedAt = :t, version = version + :one",
                ConditionExpression="#s = :open", ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":m": "MATCHED", ":open": "OPEN", ":t": now_iso(), ":one": 1})
        except ClientError as exc:
            if not _is_conditional_failure(exc):
                raise


def _send_notification(match_id):
    aws.sqs_client().send_message(QueueUrl=os.environ["NOTIFICATION_QUEUE_URL"],
                                  MessageBody=json.dumps({"matchId": match_id}))


def create_match(lost, found, scored):
    """Store a match once (deterministic ID) and make sure its notification is queued."""
    match_id = "%s#%s" % (lost["itemId"], found["itemId"])
    record = {
        "matchId": match_id, "lostItemId": lost["itemId"], "foundItemId": found["itemId"],
        "lostReporterId": lost["reporterId"], "foundReporterId": found["reporterId"],
        "score": scored["score"], "scoreBreakdown": scored["breakdown"],
        "notificationStatus": "PENDING", "notifyAttempts": 0, "createdAt": now_iso(),
    }
    created = True
    try:
        aws.table("MATCHES_TABLE").put_item(Item=to_ddb(record), ConditionExpression="attribute_not_exists(matchId)")
    except ClientError as exc:
        if not _is_conditional_failure(exc):
            raise
        created = False
        record = aws.table("MATCHES_TABLE").get_item(Key={"matchId": match_id})["Item"]
    if created:
        _mark_items_matched(lost["itemId"], found["itemId"])
        metrics.add_metric(name="MatchesCreated", unit=MetricUnit.Count, value=1)
        logger.info("match created", extra={"action": "create_match", "outcome": "created", "matchId": match_id,
                                            "score": scored["score"]})
    else:
        stats.bump("duplicatesPrevented")
        metrics.add_metric(name="DuplicatesPrevented", unit=MetricUnit.Count, value=1)
        logger.info("match already exists", extra={"action": "create_match", "outcome": "duplicate",
                                                   "matchId": match_id})
    if record.get("notificationStatus") == "PENDING":
        _send_notification(match_id)  # harmless if repeated: the notifier is idempotent
    return created


def match_item(event):
    item = aws.table("ITEMS_TABLE").get_item(Key={"itemId": event["itemId"]}).get("Item")
    if item is None:
        raise RuntimeError("item %s not found" % event["itemId"])
    maybe_inject_failure(item, event)
    if item["status"] not in ACTIVE_ITEM_STATUSES:
        return {"status": "SKIPPED", "reason": "item is %s" % item["status"]}

    cfg = matching.config()
    opposite = "FOUND" if item["type"] == "LOST" else "LOST"
    candidates = aws.table("ITEMS_TABLE").query(
        IndexName="category-type-index",
        KeyConditionExpression=Key("categoryType").eq("%s#%s" % (item["category"], opposite)),
        ScanIndexForward=False, Limit=100).get("Items", [])

    considered = created = 0
    for cand in candidates:
        if cand["itemId"] == item["itemId"] or cand["status"] not in ACTIVE_ITEM_STATUSES:
            continue
        lost, found = (item, cand) if item["type"] == "LOST" else (cand, item)
        scored = matching.score_pair(lost, found, cfg)
        considered += 1
        if scored and scored["score"] >= cfg["threshold"]:
            created += 1 if create_match(lost, found, scored) else 0
    return {"candidates": considered, "matchesCreated": created}


def cancel_pending_notifications(event):
    """Item was claimed or closed: cancel notifications that were not sent yet."""
    item = aws.table("ITEMS_TABLE").get_item(Key={"itemId": event["itemId"]}).get("Item")
    if item is None or item["status"] not in ("CLAIMED", "CLOSED"):
        return {"cancelled": 0}
    index, attr = ("lost-index", "lostItemId") if item["type"] == "LOST" else ("found-index", "foundItemId")
    matches = aws.table("MATCHES_TABLE").query(IndexName=index, KeyConditionExpression=Key(attr).eq(item["itemId"]),
                                               Limit=100).get("Items", [])
    cancelled = 0
    for m in matches:
        try:
            aws.table("MATCHES_TABLE").update_item(
                Key={"matchId": m["matchId"]}, UpdateExpression="SET notificationStatus = :c, cancelledAt = :t",
                ConditionExpression="notificationStatus = :p", 
                ExpressionAttributeValues={":c": "CANCELLED", ":p": "PENDING", ":t": now_iso()})
            cancelled += 1
        except ClientError as exc:
            if not _is_conditional_failure(exc):
                raise
    return {"cancelled": cancelled}


def mark_processed(event, result):
    status = result.pop("status", "PROCESSED")
    done = now_iso()
    try:
        aws.table("EVENTS_TABLE").update_item(
            Key={"eventId": event["eventId"]},
            UpdateExpression="SET #s = :s, processedAt = :t, #r = :r REMOVE leaseExpiresAt, lastError",
            ConditionExpression="#s = :processing",
            ExpressionAttributeNames={"#s": "status", "#r": "result"},
            ExpressionAttributeValues={":s": status, ":t": done, ":r": result, ":processing": "PROCESSING"})
    except ClientError as exc:
        if not _is_conditional_failure(exc):
            raise
        logger.warning("event no longer PROCESSING; result not stored", extra={"eventId": event["eventId"]})
        return
    if event.get("createdAt"):
        metrics.add_metric(name="EventProcessingLatencyMs", unit=MetricUnit.Milliseconds,
                           value=millis_between(event["createdAt"], done))
    logger.info("event processed", extra={"action": "process_event", "outcome": status.lower(),
                                          "eventId": event["eventId"], "result": result})


def process_record(record):
    event_id = json.loads(record["body"])["eventId"]
    event = claim_event(event_id)
    if event is None:
        return
    etype = event["eventType"]
    if etype in ("ITEM_LOST_REPORTED", "ITEM_FOUND_REPORTED"):
        result = match_item(event)
    elif etype == "ITEM_STATUS_CHANGED":
        result = cancel_pending_notifications(event)
    else:
        result = {"status": "SKIPPED", "reason": "unknown event type"}
    mark_processed(event, result)


def record_failure(record, exc):
    """Make the failure visible in the event history. The third failure is marked DEAD_LETTERED."""
    metrics.add_metric(name="EventFailures", unit=MetricUnit.Count, value=1)
    try:
        event_id = json.loads(record["body"])["eventId"]
        receives = int(record.get("attributes", {}).get("ApproximateReceiveCount", "1"))
        status = "DEAD_LETTERED" if receives >= MAX_RECEIVE else "FAILED"
        aws.table("EVENTS_TABLE").update_item(
            Key={"eventId": event_id}, UpdateExpression="SET #s = :s, lastError = :e, failedAt = :t REMOVE leaseExpiresAt",
            ConditionExpression="attribute_exists(eventId)", ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":s": status, ":e": str(exc)[:300], ":t": now_iso()})
    except Exception:
        logger.exception("could not record failure")


@logger.inject_lambda_context(clear_state=True)
@metrics.log_metrics
def lambda_handler(event, context):
    failures = []
    for record in event.get("Records", []):
        try:
            process_record(record)
        except Exception as exc:
            logger.exception("event processing failed", extra={"action": "process_event", "outcome": "failed",
                                                               "messageId": record.get("messageId")})
            record_failure(record, exc)
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}
