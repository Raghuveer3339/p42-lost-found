#!/usr/bin/env python3
"""Run the whole demo on your laptop against a FAKE AWS (no cost, no deployment needed).

    python scripts/local_demo.py

It starts a fake DynamoDB/SQS/SES (moto), an HTTP server that behaves like API Gateway in front of the real
Lambda code, and a background worker that behaves like the SQS triggers. Then it runs scripts/demo.py against it.
Use it to rehearse before the real demo.
"""
import json
import os
import sys
import threading
import time
import urllib.parse
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(ROOT, "src", "api"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import boto3  # noqa: E402
from moto import mock_aws  # noqa: E402

ENV = {"AWS_DEFAULT_REGION": "ap-south-1", "AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing",
       "AWS_SESSION_TOKEN": "testing", "ITEMS_TABLE": "items", "EVENTS_TABLE": "events", "MATCHES_TABLE": "matches",
       "FAULT_INJECTION": "true", "SWEEP_MIN_AGE_SECONDS": "2", "POWERTOOLS_METRICS_NAMESPACE": "P42LostFound",
       "POWERTOOLS_LOG_LEVEL": "ERROR"}
os.environ.update(ENV)

LOCK = threading.Lock()
CLAIMS = {
    "local-admin": {"sub": "local-admin-1", "email": "admin@example.com", "cognito:groups": "[admin user]"},
    "local-user": {"sub": "local-user-1", "email": "user@example.com", "cognito:groups": "[user]"},
}


@dataclass
class Ctx:
    function_name: str = "local"
    memory_limit_in_mb: int = 128
    invoked_function_arn: str = "arn:aws:lambda:ap-south-1:123456789012:function:local"
    aws_request_id: str = "local-req"


def gsi(name, h, r):
    return {"IndexName": name, "KeySchema": [{"AttributeName": h, "KeyType": "HASH"}, {"AttributeName": r, "KeyType": "RANGE"}],
            "Projection": {"ProjectionType": "ALL"}}


def table(ddb, name, key, attrs, gsis):
    ddb.create_table(TableName=name, BillingMode="PAY_PER_REQUEST",
                     AttributeDefinitions=[{"AttributeName": a, "AttributeType": "S"} for a in attrs],
                     KeySchema=[{"AttributeName": key, "KeyType": "HASH"}], GlobalSecondaryIndexes=gsis)


def setup_fake_aws():
    ddb = boto3.client("dynamodb")
    table(ddb, "items", "itemId", ["itemId", "categoryType", "reporterId", "createdAt"],
          [gsi("category-type-index", "categoryType", "createdAt"), gsi("reporter-index", "reporterId", "createdAt")])
    table(ddb, "events", "eventId", ["eventId", "itemId", "status", "createdAt"],
          [gsi("item-index", "itemId", "createdAt"), gsi("status-index", "status", "createdAt")])
    table(ddb, "matches", "matchId", ["matchId", "lostItemId", "foundItemId", "createdAt"],
          [gsi("lost-index", "lostItemId", "createdAt"), gsi("found-index", "foundItemId", "createdAt")])
    sqs = boto3.client("sqs")

    def queue(name, dlq_arn=None):
        attrs = {"VisibilityTimeout": "1"}
        if dlq_arn:
            attrs["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 3})
        url = sqs.create_queue(QueueName=name, Attributes=attrs)["QueueUrl"]
        arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        return url, arn

    edlq, edlq_arn = queue("events-dlq")
    eq, _ = queue("events", edlq_arn)
    ndlq, ndlq_arn = queue("notif-dlq")
    nq, _ = queue("notif", ndlq_arn)
    os.environ.update({"EVENTS_QUEUE_URL": eq, "EVENTS_DLQ_URL": edlq, "NOTIFICATION_QUEUE_URL": nq,
                       "NOTIFICATION_DLQ_URL": ndlq})
    return sqs, eq, nq


def make_handler(app_module):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _serve(self):
            parsed = urllib.parse.urlparse(self.path)
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length).decode() if length else None
            headers = {k.lower(): v for k, v in self.headers.items()}
            auth = headers.get("authorization", "")
            token = auth.replace("Bearer ", "") if auth else ""
            claims = CLAIMS.get(token)
            if parsed.path != "/v1/health" and claims is None:
                return self._send(401, {"Content-Type": "application/json"}, json.dumps({"message": "Unauthorized"}))
            query = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()} or None
            ctx = {"accountId": "1", "apiId": "a", "domainName": "x", "domainPrefix": "x",
                   "http": {"method": self.command, "path": parsed.path, "protocol": "HTTP/1.1", "sourceIp": "1.1.1.1",
                            "userAgent": "t"}, "requestId": "local-%d" % int(time.time() * 1000),
                   "routeKey": "$default", "stage": "$default", "time": "", "timeEpoch": 0}
            if claims:
                ctx["authorizer"] = {"jwt": {"claims": claims, "scopes": None}}
            event = {"version": "2.0", "routeKey": "$default", "rawPath": parsed.path, "rawQueryString": parsed.query,
                     "headers": headers, "queryStringParameters": query, "requestContext": ctx, "body": body,
                     "isBase64Encoded": False}
            with LOCK:
                res = app_module.lambda_handler(event, Ctx())
            self._send(res["statusCode"], res.get("headers", {}), res["body"])

        def _send(self, status, headers, body):
            data = body.encode()
            self.send_response(status)
            for k, v in headers.items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = do_PATCH = _serve

    return Handler


def start_pump(sqs, eq, nq, matcher, notifier, stop):
    def sqs_event(msgs):
        return {"Records": [{"messageId": m["MessageId"], "receiptHandle": m["ReceiptHandle"], "body": m["Body"],
                             "attributes": {"ApproximateReceiveCount": m["Attributes"]["ApproximateReceiveCount"]}}
                            for m in msgs]}

    def drain(url, handler):
        msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=5, AttributeNames=["All"],
                                   VisibilityTimeout=1).get("Messages", [])
        if not msgs:
            return
        failed = {f["itemIdentifier"] for f in handler.lambda_handler(sqs_event(msgs), Ctx())["batchItemFailures"]}
        for m in msgs:
            if m["MessageId"] not in failed:
                sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])

    def loop():
        while not stop.is_set():
            with LOCK:
                drain(eq, matcher)
                drain(nq, notifier)
            time.sleep(0.3)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    return t


def main():
    with mock_aws():
        sqs, eq, nq = setup_fake_aws()
        import app, matcher, notifier, demo  # noqa: E401  (imported after the environment is set)
        stop = threading.Event()
        start_pump(sqs, eq, nq, matcher, notifier, stop)
        server = HTTPServer(("127.0.0.1", 0), make_handler(app))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = "http://127.0.0.1:%d" % server.server_address[1]
        print("Fake AWS ready. Running the demo against %s\n" % url)
        argv = ["--api", url, "--token", "local-admin", "--fast", "--out", os.path.join(ROOT, "local_demo_results.json")]
        argv += sys.argv[1:]
        code = demo.main(argv)
        stop.set()
        server.shutdown()
        return code


if __name__ == "__main__":
    sys.exit(main())
