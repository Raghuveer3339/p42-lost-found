"""End-to-end behaviour of the event pipeline, including the five failure experiments (F1-F5)."""
import json

import boto3

import notifier
from conftest import ADMIN, USER_A, USER_B, call, found_body, lost_body, pump, queue_count, run_sweeper


def _events(env):
    return {e["eventId"]: e for e in env["ddb"].Table("events").scan()["Items"] if not e["eventId"].startswith("stats#")}


def _matches(env):
    return env["ddb"].Table("matches").scan()["Items"]


def _stats(env):
    return env["ddb"].Table("events").get_item(Key={"eventId": "stats#global"}).get("Item", {})


def _report(kind, claims, body, key=None, headers=None):
    h = dict(headers or {})
    if key:
        h["Idempotency-Key"] = key
    status, res, _ = call("POST", "/v1/items/" + kind, claims, body, h)
    assert status in (200, 202), res
    return res


def test_lost_then_found_creates_one_match_and_one_notification(env):
    lost = _report("lost", USER_A, lost_body())
    found = _report("found", USER_B, found_body())
    pump(env)
    matches = _matches(env)
    assert len(matches) == 1
    m = matches[0]
    assert m["matchId"] == "%s#%s" % (lost["itemId"], found["itemId"])
    assert m["notificationStatus"] == "SENT" and m["score"] >= 0.6
    events = _events(env)
    assert events[lost["eventId"]]["status"] == "PROCESSED" and events[found["eventId"]]["status"] == "PROCESSED"
    assert any(e["eventType"] == "NOTIFICATION_SENT" for e in events.values())
    items = {i["itemId"]: i for i in env["ddb"].Table("items").scan()["Items"]}
    assert items[lost["itemId"]]["status"] == "MATCHED" and items[found["itemId"]]["status"] == "MATCHED"


def test_matches_endpoint_shows_other_item_without_contact_details(env):
    lost = _report("lost", USER_A, lost_body())
    _report("found", USER_B, found_body())
    pump(env)
    status, body, _ = call("GET", "/v1/items/%s/matches" % lost["itemId"], USER_A)
    assert status == 200 and len(body["matches"]) == 1
    other = body["matches"][0]["otherItem"]
    assert other["title"] == "Black wallet found" and "contactEmail" not in other and "reporterId" not in other


def test_non_matching_items_create_no_match(env):
    _report("lost", USER_A, lost_body())
    _report("found", USER_B, found_body(category="bag"))
    _report("found", USER_B, found_body(title="Red umbrella", description="folding umbrella", color="red",
                                        locationText="Cafeteria"))
    pump(env)
    assert _matches(env) == []


def test_F2_duplicate_burst_produces_one_match_and_one_notification(env, monkeypatch):
    sent = []
    monkeypatch.setattr(notifier, "send_email", lambda to, s, b: sent.append(to) or "test")
    _report("lost", USER_A, lost_body())
    found = _report("found", USER_B, found_body())
    # the same event message delivered 20 more times (SQS is at-least-once)
    body = json.dumps({"eventId": found["eventId"], "eventType": "ITEM_FOUND_REPORTED", "itemId": found["itemId"]})
    for _ in range(20):
        env["sqs"].send_message(QueueUrl=env["events_q"], MessageBody=body)
    pump(env)
    assert len(_matches(env)) == 1 and len(sent) == 1
    assert int(_stats(env)["duplicatesPrevented"]) >= 20


def test_F2b_duplicate_notification_messages_send_one_email(env, monkeypatch):
    sent = []
    monkeypatch.setattr(notifier, "send_email", lambda to, s, b: sent.append(to) or "test")
    _report("lost", USER_A, lost_body())
    _report("found", USER_B, found_body())
    pump(env)
    match_id = _matches(env)[0]["matchId"]
    for _ in range(10):
        env["sqs"].send_message(QueueUrl=env["notif_q"], MessageBody=json.dumps({"matchId": match_id}))
    pump(env)
    assert len(sent) == 1 and _matches(env)[0]["notificationStatus"] == "SENT"


def test_F3_found_before_lost_still_matches(env):
    _report("found", USER_B, found_body())
    pump(env)
    assert _matches(env) == []
    _report("lost", USER_A, lost_body())
    pump(env)
    assert len(_matches(env)) == 1 and _matches(env)[0]["notificationStatus"] == "SENT"


def test_F1_poison_event_does_not_block_others_goes_to_dlq_and_replays(env):
    poison = _report("lost", USER_A, lost_body(title="Black wallet [[FAIL:3]]"))
    good_lost = _report("lost", USER_A, lost_body(category="keys", title="House keys", description="two keys",
                                                  color="silver", locationText="Hostel"))
    good_found = _report("found", USER_B, found_body(category="keys", title="Keys found", description="two house keys",
                                                     color="silver", locationText="Hostel"))
    pump(env)
    events = _events(env)
    # healthy events were processed while the poison one failed
    assert events[good_lost["eventId"]]["status"] == "PROCESSED"
    assert events[good_found["eventId"]]["status"] == "PROCESSED"
    assert events[poison["eventId"]]["status"] == "DEAD_LETTERED"
    assert "injected failure" in events[poison["eventId"]]["lastError"]
    assert any(m["notificationStatus"] == "SENT" for m in _matches(env))
    assert queue_count(env, "events_dlq") == 1
    # admin can see it and replay it
    status, body, _ = call("GET", "/v1/admin/events", ADMIN, query={"status": "DEAD_LETTERED"})
    assert status == 200 and [e["eventId"] for e in body["events"]] == [poison["eventId"]]
    status, body, _ = call("POST", "/v1/admin/events/replay", ADMIN)
    assert status == 200 and body["replayed"] == 1
    assert _events(env)[poison["eventId"]]["status"] == "REPLAYED"
    pump(env)
    assert _events(env)[poison["eventId"]]["status"] == "PROCESSED"
    assert queue_count(env, "events_dlq") == 0


def test_F4_notifier_outage_retries_and_sends_exactly_once(env, monkeypatch):
    sent = []
    monkeypatch.setattr(notifier, "send_email", lambda to, s, b: sent.append(to) or "test")
    _report("lost", USER_A, lost_body(title="Black wallet [[NOTIFYFAIL:2]]"))
    _report("found", USER_B, found_body())
    pump(env)
    m = _matches(env)[0]
    assert m["notificationStatus"] == "SENT" and int(m["notifyAttempts"]) == 3
    assert len(sent) == 1


def test_F4b_notification_that_always_fails_is_marked_failed_and_dead_lettered(env):
    _report("lost", USER_A, lost_body(title="Black wallet [[NOTIFYFAIL:99]]"))
    _report("found", USER_B, found_body())
    pump(env)
    assert _matches(env)[0]["notificationStatus"] == "FAILED"
    assert queue_count(env, "notif_dlq") == 1
    assert any(e["eventType"] == "NOTIFICATION_FAILED" for e in _events(env).values())


def test_F5_unpublished_event_is_recovered_by_the_sweeper(env):
    lost = _report("lost", USER_A, lost_body())
    found = _report("found", ADMIN, found_body(), headers={"X-Fail-Publish": "true"})
    assert found["eventStatus"] == "PENDING_PUBLISH"
    pump(env)
    # the found event was never published, so it is still waiting; the lost event is done
    assert _events(env)[found["eventId"]]["status"] == "PENDING_PUBLISH"
    assert _events(env)[lost["eventId"]]["status"] == "PROCESSED"
    result = run_sweeper()
    assert result == {"found": 1, "republished": 1}
    pump(env)
    assert _events(env)[found["eventId"]]["status"] == "PROCESSED"  # nothing was lost
    assert len(_matches(env)) == 1 and _matches(env)[0]["notificationStatus"] == "SENT"
    assert run_sweeper() == {"found": 0, "republished": 0}


def test_publish_failure_header_is_ignored_for_normal_users(env):
    res = _report("lost", USER_A, lost_body(), headers={"X-Fail-Publish": "true"})
    assert res["eventStatus"] == "PUBLISHED"


def test_closing_an_item_cancels_pending_notifications(env):
    lost = _report("lost", USER_A, lost_body())
    _report("found", USER_B, found_body())
    # run only the matcher so the notification stays queued
    from conftest import _drain
    import matcher
    _drain(env, env["events_q"], matcher)
    assert _matches(env)[0]["notificationStatus"] == "PENDING"
    status, _, _ = call("PATCH", "/v1/items/%s/status" % lost["itemId"], USER_A, {"status": "CLOSED"})
    assert status == 200
    pump(env)
    assert _matches(env)[0]["notificationStatus"] == "CANCELLED"


def test_closed_items_are_not_matched(env):
    lost = _report("lost", USER_A, lost_body())
    pump(env)
    call("PATCH", "/v1/items/%s/status" % lost["itemId"], USER_A, {"status": "CLOSED"})
    pump(env)
    _report("found", USER_B, found_body())
    pump(env)
    assert _matches(env) == []


def test_admin_metrics_reflect_the_run(env):
    _report("lost", USER_A, lost_body())
    _report("found", USER_B, found_body())
    pump(env)
    status, body, _ = call("GET", "/v1/admin/metrics", ADMIN)
    assert status == 200
    assert body["eventsByStatus"]["PROCESSED"] >= 2 and body["failureRatePercent"] == 0.0
    assert body["reportToProcessedLatencyMs"]["samples"] >= 2
    assert set(body["queues"]) == {"eventsQueue", "eventsDlq", "notificationQueue", "notificationDlq"}


def test_ses_path_sends_real_email_through_ses(env, monkeypatch):
    ses = boto3.client("ses")
    ses.verify_email_identity(EmailAddress="sender@example.com")
    monkeypatch.setenv("SENDER_EMAIL", "sender@example.com")
    _report("lost", USER_A, lost_body())
    _report("found", USER_B, found_body())
    pump(env)
    assert _matches(env)[0]["notificationStatus"] == "SENT"
    from moto.ses import ses_backends
    sent = ses_backends["123456789012"]["ap-south-1"].sent_messages
    assert len(sent) == 1 and sent[0].destinations["ToAddresses"] == ["a@example.com"]
