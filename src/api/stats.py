"""Global counters kept in one special record of the Events table (atomic ADD)."""
import aws

STATS_KEY = "stats#global"


def bump(counter, amount=1):
    aws.table("EVENTS_TABLE").update_item(
        Key={"eventId": STATS_KEY},
        UpdateExpression="ADD #c :n",
        ExpressionAttributeNames={"#c": counter},
        ExpressionAttributeValues={":n": amount},
    )


def read():
    item = aws.table("EVENTS_TABLE").get_item(Key={"eventId": STATS_KEY}).get("Item") or {}
    return {k: v for k, v in item.items() if k != "eventId"}
