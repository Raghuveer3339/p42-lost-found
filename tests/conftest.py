"""Shared test setup: a fake AWS (moto) with the same tables and queues as the real stack."""
import json
import os
import sys
from dataclasses import dataclass

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "api"))

import app as api_app  # noqa: E402
import aws  # noqa: E402
import matcher  # noqa: E402
import notifier  # noqa: E402
import sweeper  # noqa: E402

USER_A = {"sub": "user-a", "email": "a@example.com", "cognito:groups": "[user]"}
USER_B = {"sub": "user-b", "email": "b@example.com", "cognito:groups": "[user]"}
ADMIN = {"sub": "admin-1", "email": "admin@example.com", "cognito:groups": "[admin user]"}
NO_GROUP = {"sub": "user-x", "email": "x@example.com"}


@dataclass
class FakeContext:
    function_name: str = "test"
    memory_limit_in_mb: int = 128
    invoked_function_arn: str = "arn:aws:lambda:ap-south-1:123456789012:function:test"
    aws_request_id: str = "req-1"


def _gsi(name, hash_key, range_key):
    return {"IndexName": name, "KeySchema": [{"AttributeName": hash_key, "KeyType": "HASH"},
                                            {"AttributeName": range_key, "KeyType": "RANGE"}],
            "Projection": {"ProjectionType": "ALL"}}


def _table(ddb, name, key, attrs, gsis):
    ddb.create_table(
        TableName=name, BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": a, "AttributeType": "S"} for a in attrs],
        KeySchema=[{"AttributeName": key, "KeyType": "HASH"}], GlobalSecondaryIndexes=gsis)


@pytest.fixture
def env(monkeypatch):
    for k, v in {"AWS_DEFAULT_REGION": "ap-south-1", "AWS_ACCESS_KEY_ID": "testing",
                 "AWS_SECRET_ACCESS_KEY": "testing", "AWS_SESSION_TOKEN": "testing",
                 "ITEMS_TABLE": "items", "EVENTS_TABLE": "events", "MATCHES_TABLE": "matches",
                 "FAULT_INJECTION": "true", "SWEEP_MIN_AGE_SECONDS": "0",
                 "POWERTOOLS_METRICS_NAMESPACE": "P42LostFound"}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("SENDER_EMAIL", raising=False)
    with mock_aws():
        aws.reset()
        ddb = boto3.client("dynamodb")
        _table(ddb, "items", "itemId", ["itemId", "categoryType", "reporterId", "createdAt"],
               [_gsi("category-type-index", "categoryType", "createdAt"), _gsi("reporter-index", "reporterId", "createdAt")])
        _table(ddb, "events", "eventId", ["eventId", "itemId", "status", "createdAt"],
               [_gsi("item-index", "itemId", "createdAt"), _gsi("status-index", "status", "createdAt")])
        _table(ddb, "matches", "matchId", ["matchId", "lostItemId", "foundItemId", "createdAt"],
               [_gsi("lost-index", "lostItemId", "createdAt"), _gsi("found-index", "foundItemId", "createdAt")])
        sqs = boto3.client("sqs")

        def queue(name, dlq_arn=None):
            attrs = {"VisibilityTimeout": "0"}  # failed messages become visible again immediately in tests
            if dlq_arn:
                attrs["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 3})
            url = sqs.create_queue(QueueName=name, Attributes=attrs)["QueueUrl"]
            arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
            return url, arn

        events_dlq, events_dlq_arn = queue("events-dlq")
        events_q, _ = queue("events", events_dlq_arn)
        notif_dlq, notif_dlq_arn = queue("notif-dlq")
        notif_q, _ = queue("notif", notif_dlq_arn)
        monkeypatch.setenv("EVENTS_QUEUE_URL", events_q)
        monkeypatch.setenv("EVENTS_DLQ_URL", events_dlq)
        monkeypatch.setenv("NOTIFICATION_QUEUE_URL", notif_q)
        monkeypatch.setenv("NOTIFICATION_DLQ_URL", notif_dlq)
        yield {"sqs": sqs, "ddb": boto3.resource("dynamodb"), "events_q": events_q, "events_dlq": events_dlq,
               "notif_q": notif_q, "notif_dlq": notif_dlq}
        aws.reset()


def make_event(method, path, claims=None, body=None, headers=None, query=None):
    h = {"content-type": "application/json"}
    h.update({k.lower(): v for k, v in (headers or {}).items()})
    ctx = {"accountId": "123456789012", "apiId": "api", "domainName": "x.example.com", "domainPrefix": "x",
           "http": {"method": method, "path": path, "protocol": "HTTP/1.1", "sourceIp": "1.1.1.1", "userAgent": "t"},
           "requestId": "req-1", "routeKey": "$default", "stage": "$default", "time": "", "timeEpoch": 0}
    if claims is not None:
        ctx["authorizer"] = {"jwt": {"claims": claims, "scopes": None}}
    return {"version": "2.0", "routeKey": "$default", "rawPath": path,
            "rawQueryString": "&".join("%s=%s" % kv for kv in (query or {}).items()), "headers": h,
            "queryStringParameters": query, "requestContext": ctx,
            "body": json.dumps(body) if body is not None else None, "isBase64Encoded": False}


def call(method, path, claims=None, body=None, headers=None, query=None):
    """Invoke the API handler like API Gateway would. Returns (status, json_body, headers)."""
    res = api_app.lambda_handler(make_event(method, path, claims, body, headers, query), FakeContext())
    return res["statusCode"], json.loads(res["body"]), res.get("headers", {})


def _sqs_event(msgs):
    return {"Records": [{"messageId": m["MessageId"], "receiptHandle": m["ReceiptHandle"], "body": m["Body"],
                         "attributes": {"ApproximateReceiveCount": m["Attributes"]["ApproximateReceiveCount"]}}
                        for m in msgs]}


def _drain(env, queue_url, handler):
    """Behave like the Lambda SQS trigger: deliver messages, delete the ones that succeeded."""
    sqs, total = env["sqs"], 0
    for _ in range(30):
        msgs = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, AttributeNames=["All"],
                                   VisibilityTimeout=0).get("Messages", [])
        if not msgs:
            return total
        failed = {f["itemIdentifier"] for f in handler.lambda_handler(_sqs_event(msgs), FakeContext())["batchItemFailures"]}
        for m in msgs:
            if m["MessageId"] not in failed:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
        total += len(msgs)
    return total


def pump(env, rounds=6):
    """Run the matcher and notifier over everything currently queued (like the real triggers would)."""
    for _ in range(rounds):
        n = _drain(env, env["events_q"], matcher) + _drain(env, env["notif_q"], notifier)
        if n == 0:
            break


def queue_count(env, key):
    a = env["sqs"].get_queue_attributes(QueueUrl=env[key], AttributeNames=["ApproximateNumberOfMessages"])
    return int(a["Attributes"]["ApproximateNumberOfMessages"])


def lost_body(**kw):
    b = {"category": "wallet", "title": "Black leather wallet", "description": "Contains student ID card",
         "color": "black", "locationText": "Library UPES Dehradun", "eventDate": "2026-10-10"}
    b.update(kw)
    return b


def found_body(**kw):
    b = {"category": "wallet", "title": "Black wallet found", "description": "Leather wallet with ID card",
         "color": "black", "locationText": "Library UPES Dehradun", "eventDate": "2026-10-11"}
    b.update(kw)
    return b


def run_sweeper():
    return sweeper.lambda_handler({}, FakeContext())
