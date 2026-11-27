"""Notifier: sends each match notification once.

State machine on the match record:  PENDING -> SENDING -> SENT   (or CANCELLED / FAILED)
Only the worker that wins the conditional PENDING->SENDING transition may send, so duplicate
messages can never produce duplicate emails.
"""
import json
import os
import re

from aws_lambda_powertools import Metrics
from aws_lambda_powertools.metrics import MetricUnit
from botocore.exceptions import ClientError

import aws
import stats
from common import iso_in, logger, millis_between, now_iso

metrics = Metrics(namespace="P42LostFound", service="p42-lost-found")
MAX_RECEIVE = 3
LEASE_SECONDS = 60
_FAULT_RE = re.compile(r"\[\[NOTIFYFAIL:(\d+)\]\]")


def _is_conditional_failure(exc):
    return exc.response["Error"]["Code"] == "ConditionalCheckFailedException"


def claim_match(match_id):
    """Returns the match if this worker may send it, otherwise None."""
    now = now_iso()
    try:
        resp = aws.table("MATCHES_TABLE").update_item(
            Key={"matchId": match_id},
            UpdateExpression="SET notificationStatus = :sending, sendingLeaseExpiresAt = :lease ADD notifyAttempts :one",
            ConditionExpression="attribute_exists(matchId) AND (notificationStatus = :pending OR "
                                "(notificationStatus = :sending AND sendingLeaseExpiresAt < :now))",
            ExpressionAttributeValues={":sending": "SENDING", ":pending": "PENDING", ":lease": iso_in(LEASE_SECONDS),
                                       ":now": now, ":one": 1},
            ReturnValues="ALL_NEW")
        return resp["Attributes"]
    except ClientError as exc:
        if not _is_conditional_failure(exc):
            raise
    existing = aws.table("MATCHES_TABLE").get_item(Key={"matchId": match_id}).get("Item")
    if existing is None:
        raise RuntimeError("match %s not found" % match_id)  # retried by SQS
    stats.bump("duplicatesPrevented")
    metrics.add_metric(name="DuplicatesPrevented", unit=MetricUnit.Count, value=1)
    logger.info("duplicate notification ignored", extra={"action": "notify", "outcome": "duplicate",
                                                         "matchId": match_id,
                                                         "currentStatus": existing.get("notificationStatus")})
    return None


def build_message(lost, found, match):
    pct = int(round(float(match["score"]) * 100))
    subject = "Possible match found for your lost item: %s" % lost["title"]
    body = ("Hello,\n\nA found item may match your lost item \"%s\".\n\nFound item: %s\nWhere: %s\nDate: %s\n"
            "Match score: %d%%\n\nPlease sign in to review the match. Contact details are shared only after you "
            "claim the item.\n\nP42 Lost-and-Found" % (lost["title"], found["title"], found["locationText"],
                                                        found["eventDate"], pct))
    return subject, body


def send_email(to_address, subject, body):
    sender = os.environ.get("SENDER_EMAIL", "")
    if not sender:
        logger.info("DRY RUN: email not sent (SENDER_EMAIL not configured)",
                    extra={"action": "send_email", "outcome": "dry_run", "to": to_address, "subject": subject})
        return "dry-run"
    aws.ses_client().send_email(Source=sender, Destination={"ToAddresses": [to_address]},
                                Message={"Subject": {"Data": subject}, "Body": {"Text": {"Data": body}}})
    return "ses"


def _record_event(event_id, event_type, item_id, match_id, status, extra=None):
    """Write a history event once (conditional put, so repeats are harmless)."""
    now = now_iso()
    item = {"eventId": event_id, "eventType": event_type, "itemId": item_id, "matchId": match_id,
            "status": status, "attempts": 1, "createdAt": now, "processedAt": now}
    item.update(extra or {})
    try:
        aws.table("EVENTS_TABLE").put_item(Item=item, ConditionExpression="attribute_not_exists(eventId)")
    except ClientError as exc:
        if not _is_conditional_failure(exc):
            raise


def process_record(record):
    match_id = json.loads(record["body"])["matchId"]
    match = claim_match(match_id)
    if match is None:
        return
    lost = aws.table("ITEMS_TABLE").get_item(Key={"itemId": match["lostItemId"]})["Item"]
    found = aws.table("ITEMS_TABLE").get_item(Key={"itemId": match["foundItemId"]})["Item"]

    if os.environ.get("FAULT_INJECTION") == "true":
        m = _FAULT_RE.search(lost.get("title", ""))
        if m and int(match.get("notifyAttempts", 0)) <= int(m.group(1)):
            raise RuntimeError("injected notification failure on attempt %d" % int(match.get("notifyAttempts", 0)))

    subject, body = build_message(lost, found, match)
    channel = send_email(lost["contactEmail"], subject, body)

    done = now_iso()
    try:
        aws.table("MATCHES_TABLE").update_item(
            Key={"matchId": match_id}, UpdateExpression="SET notificationStatus = :sent, notifiedAt = :t "
                                                        "REMOVE sendingLeaseExpiresAt, lastError",
            ConditionExpression="notificationStatus = :sending",
            ExpressionAttributeValues={":sent": "SENT", ":sending": "SENDING", ":t": done})
    except ClientError as exc:
        if not _is_conditional_failure(exc):
            raise
    _record_event("notif-" + match_id, "NOTIFICATION_SENT", match["lostItemId"], match_id, "PROCESSED",
                  {"channel": channel})
    metrics.add_metric(name="NotificationsSent", unit=MetricUnit.Count, value=1)
    metrics.add_metric(name="NotificationLatencyMs", unit=MetricUnit.Milliseconds,
                       value=millis_between(match["createdAt"], done))
    logger.info("notification sent", extra={"action": "notify", "outcome": "sent", "matchId": match_id,
                                            "channel": channel})


def record_failure(record, exc):
    """Back to PENDING so a retry can claim it; after the last allowed attempt mark it FAILED."""
    metrics.add_metric(name="NotificationFailures", unit=MetricUnit.Count, value=1)
    try:
        match_id = json.loads(record["body"])["matchId"]
        receives = int(record.get("attributes", {}).get("ApproximateReceiveCount", "1"))
        final = receives >= MAX_RECEIVE
        aws.table("MATCHES_TABLE").update_item(
            Key={"matchId": match_id},
            UpdateExpression="SET notificationStatus = :s, lastError = :e REMOVE sendingLeaseExpiresAt",
            ConditionExpression="attribute_exists(matchId) AND notificationStatus <> :sent",
            ExpressionAttributeValues={":s": "FAILED" if final else "PENDING", ":e": str(exc)[:300], ":sent": "SENT"})
        if final:
            match = aws.table("MATCHES_TABLE").get_item(Key={"matchId": match_id})["Item"]
            _record_event("notiffail-" + match_id, "NOTIFICATION_FAILED", match["lostItemId"], match_id, "FAILED",
                          {"lastError": str(exc)[:300]})
    except Exception:
        logger.exception("could not record notification failure")


@logger.inject_lambda_context(clear_state=True)
@metrics.log_metrics
def lambda_handler(event, context):
    failures = []
    for record in event.get("Records", []):
        try:
            process_record(record)
        except Exception as exc:
            logger.exception("notification failed", extra={"action": "notify", "outcome": "failed",
                                                           "messageId": record.get("messageId")})
            record_failure(record, exc)
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}
