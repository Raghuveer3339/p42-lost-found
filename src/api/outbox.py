"""Outbox publisher.

An event is first stored in DynamoDB with status PENDING_PUBLISH (in the same transaction as the item).
Only afterwards is it sent to SQS and marked PUBLISHED. If sending fails, the event simply stays
PENDING_PUBLISH and the sweeper republishes it later, so an event is never lost.
"""
import json
import os

from botocore.exceptions import BotoCoreError, ClientError

import aws
from common import logger, now_iso


def _send(event):
    body = json.dumps({
        "eventId": event["eventId"],
        "eventType": event["eventType"],
        "itemId": event["itemId"],
        "correlationId": event.get("correlationId"),
    })
    aws.sqs_client().send_message(QueueUrl=os.environ["EVENTS_QUEUE_URL"], MessageBody=body)


def _mark_published(event_id):
    try:
        aws.table("EVENTS_TABLE").update_item(
            Key={"eventId": event_id},
            UpdateExpression="SET #s = :published, publishedAt = :t",
            ConditionExpression="#s = :pending",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":published": "PUBLISHED", ":pending": "PENDING_PUBLISH", ":t": now_iso()},
        )
    except ClientError as exc:
        # already moved on (for example the consumer processed it first); that is fine
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def try_publish(event):
    """Send an event to SQS and mark it PUBLISHED. Returns True only if both steps succeeded."""
    try:
        _send(event)
    except (ClientError, BotoCoreError, KeyError) as exc:
        logger.error("publish failed; event stays PENDING_PUBLISH",
                     extra={"action": "publish_event", "outcome": "failed", "eventId": event["eventId"],
                            "error": str(exc)})
        return False
    try:
        _mark_published(event["eventId"])
    except (ClientError, BotoCoreError) as exc:
        logger.error("message sent but event could not be marked PUBLISHED",
                     extra={"action": "mark_published", "outcome": "failed", "eventId": event["eventId"],
                            "error": str(exc)})
        return False
    logger.info("event published", extra={"action": "publish_event", "outcome": "ok",
                                          "eventId": event["eventId"], "itemId": event["itemId"]})
    return True
