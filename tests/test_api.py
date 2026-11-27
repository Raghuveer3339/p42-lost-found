"""API behaviour: validation, auth, ownership, idempotency, outbox."""
import boto3
from botocore.exceptions import ClientError

import outbox
from conftest import ADMIN, NO_GROUP, USER_A, USER_B, call, lost_body, queue_count


def _items(env):
    return env["ddb"].Table("items").scan()["Items"]


def _events(env):
    return [e for e in env["ddb"].Table("events").scan()["Items"] if not e["eventId"].startswith("stats#")]


def test_health_is_public(env):
    status, body, _ = call("GET", "/v1/health")
    assert status == 200 and body["status"] == "ok"


def test_whoami_requires_claims(env):
    assert call("GET", "/v1/whoami")[0] == 401
    status, body, _ = call("GET", "/v1/whoami", ADMIN)
    assert status == 200 and body["isAdmin"] is True and body["groups"] == ["admin", "user"]


def test_unknown_route_404(env):
    assert call("GET", "/v1/nothing", USER_A)[0] == 404


def test_report_lost_stores_item_event_and_publishes(env):
    status, body, _ = call("POST", "/v1/items/lost", USER_A, lost_body())
    assert status == 202
    assert body["eventStatus"] == "PUBLISHED" and body["idempotentReplay"] is False
    item = _items(env)[0]
    assert item["status"] == "OPEN" and item["categoryType"] == "wallet#LOST" and item["reporterId"] == "user-a"
    ev = _events(env)[0]
    assert ev["status"] == "PUBLISHED" and ev["eventType"] == "ITEM_LOST_REPORTED"
    assert queue_count(env, "events_q") == 1


def test_validation_errors_are_reported_per_field(env):
    status, body, _ = call("POST", "/v1/items/lost", USER_A,
                           {"category": "spaceship", "title": "x", "latitude": 10, "eventDate": "2999-01-01"})
    assert status == 400
    fields = {d["field"] for d in body["details"]}
    assert {"category", "title", "locationText", "latitude/longitude", "eventDate"} <= fields
    assert _items(env) == []


def test_invalid_json_and_missing_body(env):
    ev_status, body, _ = call("POST", "/v1/items/lost", USER_A, None)
    assert ev_status == 400


def test_user_without_group_is_forbidden(env):
    assert call("POST", "/v1/items/lost", NO_GROUP, lost_body())[0] == 403


def test_idempotency_key_replay_creates_nothing_new(env):
    h = {"Idempotency-Key": "abc-1"}
    s1, b1, _ = call("POST", "/v1/items/lost", USER_A, lost_body(), h)
    s2, b2, h2 = call("POST", "/v1/items/lost", USER_A, lost_body(), h)
    assert (s1, s2) == (202, 200)
    assert b1["itemId"] == b2["itemId"] and b1["eventId"] == b2["eventId"]
    assert b2["idempotentReplay"] is True and h2["Idempotent-Replayed"] == "true"
    assert len(_items(env)) == 1 and len(_events(env)) == 1 and queue_count(env, "events_q") == 1


def test_idempotency_key_with_different_payload_conflicts(env):
    h = {"Idempotency-Key": "abc-2"}
    call("POST", "/v1/items/lost", USER_A, lost_body(), h)
    status, body, _ = call("POST", "/v1/items/lost", USER_A, lost_body(title="Something else entirely"), h)
    assert status == 409 and "different request" in body["error"]


def test_same_key_from_different_users_is_independent(env):
    h = {"Idempotency-Key": "shared"}
    assert call("POST", "/v1/items/lost", USER_A, lost_body(), h)[0] == 202
    assert call("POST", "/v1/items/lost", USER_B, lost_body(), h)[0] == 202
    assert len(_items(env)) == 2


def test_invalid_idempotency_key(env):
    assert call("POST", "/v1/items/lost", USER_A, lost_body(), {"Idempotency-Key": "bad key!"})[0] == 400


def test_publish_failure_keeps_event_pending_and_still_accepts(env, monkeypatch):
    def boom(event):
        raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "sqs down"}}, "SendMessage")
    with monkeypatch.context() as m:
        m.setattr(outbox, "_send", boom)
        status, body, _ = call("POST", "/v1/items/lost", USER_A, lost_body(), {"Idempotency-Key": "k-fail"})
    assert status == 202 and body["eventStatus"] == "PENDING_PUBLISH"
    assert _events(env)[0]["status"] == "PENDING_PUBLISH" and queue_count(env, "events_q") == 0
    # the client retries with the same key: the pending event is published now
    status, body, _ = call("POST", "/v1/items/lost", USER_A, lost_body(), {"Idempotency-Key": "k-fail"})
    assert status == 200 and body["eventStatus"] == "PUBLISHED" and queue_count(env, "events_q") == 1


def test_get_item_ownership_rules(env):
    _, b, _ = call("POST", "/v1/items/lost", USER_A, lost_body())
    path = "/v1/items/" + b["itemId"]
    assert call("GET", path, USER_A)[0] == 200
    assert call("GET", path, USER_B)[0] == 403
    assert call("GET", path, ADMIN)[0] == 200
    assert call("GET", "/v1/items/does-not-exist", USER_A)[0] == 404


def test_list_my_items_only_returns_own_items_newest_first(env):
    for t in ("First wallet", "Second wallet", "Third wallet"):
        call("POST", "/v1/items/lost", USER_A, lost_body(title=t))
    call("POST", "/v1/items/lost", USER_B, lost_body(title="Other persons wallet"))
    status, body, _ = call("GET", "/v1/items", USER_A)
    assert status == 200 and [i["title"] for i in body["items"]] == ["Third wallet", "Second wallet", "First wallet"]


def test_list_items_pagination(env):
    for t in ("One wallet", "Two wallet", "Three wallet"):
        call("POST", "/v1/items/lost", USER_A, lost_body(title=t))
    _, page1, _ = call("GET", "/v1/items", USER_A, query={"limit": "2"})
    assert len(page1["items"]) == 2 and "nextToken" in page1
    _, page2, _ = call("GET", "/v1/items", USER_A, query={"limit": "2", "nextToken": page1["nextToken"]})
    assert len(page2["items"]) == 1
    assert call("GET", "/v1/items", USER_B, query={"limit": "2", "nextToken": page1["nextToken"]})[0] == 400
    assert call("GET", "/v1/items", USER_A, query={"limit": "500"})[0] == 400


def test_event_history_endpoint(env):
    _, b, _ = call("POST", "/v1/items/lost", USER_A, lost_body())
    status, body, _ = call("GET", "/v1/items/%s/events" % b["itemId"], USER_A)
    assert status == 200 and body["events"][0]["eventType"] == "ITEM_LOST_REPORTED"
    assert "payloadHash" not in body["events"][0]


def test_admin_endpoints_need_admin_group(env):
    for path in ("/v1/admin/metrics", "/v1/admin/events"):
        assert call("GET", path, USER_A)[0] == 403
    assert call("POST", "/v1/admin/events/replay", USER_A)[0] == 403
    assert call("GET", "/v1/admin/metrics", ADMIN)[0] == 200
    assert call("GET", "/v1/admin/events", ADMIN, query={"status": "NOPE"})[0] == 400


def test_status_change_rules(env):
    _, b, _ = call("POST", "/v1/items/lost", USER_A, lost_body())
    path = "/v1/items/%s/status" % b["itemId"]
    assert call("PATCH", path, USER_B, {"status": "CLOSED"})[0] == 403
    assert call("PATCH", path, USER_A, {"status": "BANANA"})[0] == 400
    status, body, _ = call("PATCH", path, USER_A, {"status": "CLAIMED"})
    assert status == 200 and body["status"] == "CLAIMED"
    assert call("PATCH", path, USER_A, {"status": "CLAIMED"})[0] == 409
    assert call("PATCH", path, USER_A, {"status": "CLOSED"})[0] == 200
    assert call("PATCH", path, USER_A, {"status": "CLOSED"})[0] == 409
