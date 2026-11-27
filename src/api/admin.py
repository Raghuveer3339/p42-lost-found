"""Admin operations: metrics, failed-event view, DLQ replay, outbox sweep."""
import json
import os

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

import aws
import outbox
import stats
from common import ApiError, iso_in, logger, millis_between, now_iso

EVENT_STATUSES = ("PENDING_PUBLISH", "PUBLISHED", "PROCESSING", "PROCESSED", "FAILED", "DEAD_LETTERED",
                  "REPLAYED", "SKIPPED")


def list_events_by_status(status, limit=50):
    if status not in EVENT_STATUSES:
        raise ApiError(400, "status must be one of: " + ", ".join(EVENT_STATUSES))
    resp = aws.table("EVENTS_TABLE").query(IndexName="status-index", KeyConditionExpression=Key("status").eq(status),
                                           ScanIndexForward=False, Limit=limit)
    events = resp.get("Items", [])
    for e in events:
        e.pop("payloadHash", None)
    return events


def _count(status):
    total, kwargs = 0, {"IndexName": "status-index", "KeyConditionExpression": Key("status").eq(status),
                        "Select": "COUNT"}
    for _ in range(20):
        resp = aws.table("EVENTS_TABLE").query(**kwargs)
        total += resp["Count"]
        if not resp.get("LastEvaluatedKey"):
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return total


def _percentile(sorted_values, p):
    if not sorted_values:
        return None
    rank = max(1, int(round(p / 100.0 * len(sorted_values))))
    return round(sorted_values[min(rank, len(sorted_values)) - 1], 1)


def _queue_depths():
    out = {}
    for label, env in (("eventsQueue", "EVENTS_QUEUE_URL"), ("eventsDlq", "EVENTS_DLQ_URL"),
                       ("notificationQueue", "NOTIFICATION_QUEUE_URL"), ("notificationDlq", "NOTIFICATION_DLQ_URL")):
        url = os.environ.get(env)
        if not url:
            continue
        a = aws.sqs_client().get_queue_attributes(
            QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible",
                                          "ApproximateNumberOfMessagesDelayed"])["Attributes"]
        out[label] = {"waiting": int(a["ApproximateNumberOfMessages"]),
                      "inFlight": int(a["ApproximateNumberOfMessagesNotVisible"]),
                      "delayed": int(a["ApproximateNumberOfMessagesDelayed"])}
    return out


def metrics():
    by_status = {s: _count(s) for s in EVENT_STATUSES}
    total = sum(by_status.values())
    failed = by_status["FAILED"] + by_status["DEAD_LETTERED"]

    processed = aws.table("EVENTS_TABLE").query(
        IndexName="status-index", KeyConditionExpression=Key("status").eq("PROCESSED"),
        ScanIndexForward=False, Limit=200).get("Items", [])
    latencies = sorted(millis_between(e["createdAt"], e["processedAt"]) for e in processed
                       if e.get("createdAt") and e.get("processedAt"))
    s = stats.read()
    return {
        "eventsByStatus": by_status,
        "totalEvents": total,
        "failureRatePercent": round(100.0 * failed / total, 2) if total else 0.0,
        "duplicatesPrevented": int(s.get("duplicatesPrevented", 0)),
        "reportToProcessedLatencyMs": {"samples": len(latencies), "p50": _percentile(latencies, 50),
                                       "p95": _percentile(latencies, 95), "p99": _percentile(latencies, 99)},
        "queues": _queue_depths(),
        "generatedAt": now_iso(),
    }


def replay_dead_letters(max_messages=100):
    """Move messages from the events DLQ back to the events queue (safe: consumers are idempotent)."""
    dlq, queue = os.environ["EVENTS_DLQ_URL"], os.environ["EVENTS_QUEUE_URL"]
    sqs, table = aws.sqs_client(), aws.table("EVENTS_TABLE")
    replayed = 0
    while replayed < max_messages:
        msgs = sqs.receive_message(QueueUrl=dlq, MaxNumberOfMessages=10, WaitTimeSeconds=0,
                                   VisibilityTimeout=60).get("Messages", [])
        if not msgs:
            break
        for m in msgs:
            event_id = json.loads(m["Body"]).get("eventId")
            try:
                table.update_item(
                    Key={"eventId": event_id}, UpdateExpression="SET #s = :r, replayedAt = :t",
                    ConditionExpression="#s IN (:f, :d)", ExpressionAttributeNames={"#s": "status"},
                    ExpressionAttributeValues={":r": "REPLAYED", ":t": now_iso(), ":f": "FAILED", ":d": "DEAD_LETTERED"})
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
            sqs.send_message(QueueUrl=queue, MessageBody=m["Body"])
            sqs.delete_message(QueueUrl=dlq, ReceiptHandle=m["ReceiptHandle"])
            replayed += 1
            logger.info("dead-lettered event replayed", extra={"action": "replay", "outcome": "ok",
                                                               "eventId": event_id})
    return replayed


def sweep(min_age_seconds=None):
    """Republish events that were saved but never published (outbox recovery)."""
    if min_age_seconds is None:
        min_age_seconds = int(os.environ.get("SWEEP_MIN_AGE_SECONDS", "60"))
    cutoff = iso_in(-min_age_seconds)
    resp = aws.table("EVENTS_TABLE").query(
        IndexName="status-index",
        KeyConditionExpression=Key("status").eq("PENDING_PUBLISH") & Key("createdAt").lt(cutoff), Limit=100)
    found = resp.get("Items", [])
    republished = sum(1 for e in found if outbox.try_publish(e))
    logger.info("outbox sweep finished", extra={"action": "sweep", "outcome": "ok", "found": len(found),
                                                "republished": republished})
    return {"found": len(found), "republished": republished}
