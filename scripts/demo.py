#!/usr/bin/env python3
"""One-command demo and evidence runner for P42.

    python scripts/demo.py --email you@example.com            (asks for your password)
    python scripts/demo.py --email you@example.com --only s1,f2,f3
    python scripts/demo.py --email you@example.com --skip-slow  (skips F1 and F4, which take a few minutes)

It reads the API URL from your deployed stack, signs in, and runs the scenarios below. Every check prints
PASS or FAIL, and a JSON file with all results is saved so you can put it in your report.

  s1  basic flow: report lost, report found, match, one notification, idempotent replay, validation, auth
  f2  duplicate burst: the same request sent 25 times -> one item, one match, one notification
  f3  out-of-order: found is reported before lost -> still matches
  f5  publish failure: event saved but not published -> recovered by the outbox sweeper
  f1  poison event: fails 3 times, lands in the dead-letter queue, healthy events keep flowing, admin replays it
  f4  notifier outage: notification fails twice, then succeeds -> exactly one send
"""
import argparse
import getpass
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import date

sys.path.insert(0, os.path.dirname(__file__))

WORDS = {"wallet": "leather wallet", "keys": "house keys", "books": "physics books", "bag": "travel backpack",
         "documents": "passport folder", "electronics": "wireless headphones", "clothing": "winter jacket"}


class Api:
    def __init__(self, base, token):
        self.base, self.token = base.rstrip("/"), token

    def request(self, method, path, body=None, headers=None, auth=True):
        data = json.dumps(body).encode() if body is not None else None
        h = {"Content-Type": "application/json"}
        if auth:
            h["Authorization"] = "Bearer " + self.token
        h.update(headers or {})
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                raw, status, rh = r.read().decode(), r.status, r.headers
        except urllib.error.HTTPError as e:
            raw, status, rh = e.read().decode(), e.code, e.headers
        try:
            js = json.loads(raw) if raw else None
        except ValueError:
            js = {"raw": raw}
        return status, js, rh


class Runner:
    def __init__(self, api, run_id, fast):
        self.api, self.run, self.fast = api, run_id, fast
        self.results = []

    def say(self, text=""):
        print(text, flush=True)

    def check(self, name, ok, detail=""):
        self.results.append({"check": name, "passed": bool(ok), "detail": str(detail)})
        self.say("  [%s] %s%s" % ("PASS" if ok else "FAIL", name, (" - " + str(detail)) if detail else ""))
        return ok

    def wait_for(self, fn, timeout, interval=3):
        end = time.time() + timeout
        while True:
            try:
                value = fn()
            except Exception:
                value = None
            if value:
                return value
            if time.time() > end:
                return None
            time.sleep(interval)

    # ---- request helpers ----
    def body(self, cat, tag, extra_title="", **kw):
        # description and location contain only the unique tag, so items from other runs never match each other
        b = {"category": cat, "title": ("%s %s %s" % (WORDS[cat], tag, extra_title)).strip(),
             "description": tag, "locationText": "Zone " + tag, "eventDate": date.today().isoformat()}
        b.update(kw)
        return b

    def report(self, kind, body, key=None, headers=None):
        h = dict(headers or {})
        if key:
            h["Idempotency-Key"] = key
        return self.api.request("POST", "/v1/items/" + kind, body, h)

    def matches(self, item_id):
        s, b, _ = self.api.request("GET", "/v1/items/%s/matches" % item_id)
        return b["matches"] if s == 200 else []

    def event(self, item_id, event_id):
        s, b, _ = self.api.request("GET", "/v1/items/%s/events" % item_id)
        if s != 200:
            return None
        return next((e for e in b["events"] if e["eventId"] == event_id), None)

    def sent_match(self, item_id):
        return next((m for m in self.matches(item_id) if m["notificationStatus"] == "SENT"), None)

    def metrics(self):
        s, b, _ = self.api.request("GET", "/v1/admin/metrics")
        return b if s == 200 else {}

    def tag(self, letter):
        return "r%s%s" % (self.run, letter)

    # ---- scenarios ----
    def kickoff_slow(self, only):
        """Start the slow experiments first so they run in the background while the quick ones execute."""
        state = {}
        if "f5" in only:
            tag = self.tag("e")
            s, b, _ = self.report("found", self.body("documents", tag), key=self.run + "-f5",
                                  headers={"X-Fail-Publish": "true"})
            state["f5"] = {"tag": tag, "status": s, "res": b, "t0": time.time()}
        if "f1" in only:
            tag, tag2 = self.tag("c"), self.tag("d")
            s, b, _ = self.report("lost", self.body("bag", tag, "[[FAIL:3]]"), key=self.run + "-f1-poison")
            s2, lb, _ = self.report("lost", self.body("clothing", tag2), key=self.run + "-f1-good-lost")
            s3, fb, _ = self.report("found", self.body("clothing", tag2), key=self.run + "-f1-good-found")
            state["f1"] = {"tag": tag, "poison": b, "good_lost": lb, "good_found": fb, "t0": time.time(),
                           "ok": s == 202 and s2 == 202 and s3 == 202}
        if "f4" in only:
            tag = self.tag("f")
            s, lb, _ = self.report("lost", self.body("electronics", tag, "[[NOTIFYFAIL:2]]"), key=self.run + "-f4-lost")
            s2, fb, _ = self.report("found", self.body("electronics", tag), key=self.run + "-f4-found")
            state["f4"] = {"lost": lb, "ok": s == 202 and s2 == 202, "t0": time.time()}
        return state

    def s1(self):
        self.say("\n=== S1  Basic flow, idempotency, validation, security ===")
        tag = self.tag("a")
        s, b, _ = self.api.request("GET", "/v1/health", auth=False)
        self.check("health endpoint is public (200)", s == 200)
        s, b, _ = self.api.request("GET", "/v1/items", auth=False)
        self.check("request without a token is rejected (401)", s == 401, "status %s" % s)
        s, b, _ = self.report("lost", {"category": "spaceship", "title": "x"})
        self.check("invalid report is rejected with field details (400)", s == 400 and b.get("details"),
                   "status %s" % s)

        key = self.run + "-s1-lost"
        s, lost, _ = self.report("lost", self.body("wallet", tag), key=key)
        self.check("report lost item is accepted (202) and event PUBLISHED",
                   s == 202 and lost.get("eventStatus") == "PUBLISHED", "status %s" % s)
        if s != 202:
            return
        s2, again, h2 = self.report("lost", self.body("wallet", tag), key=key)
        self.check("same Idempotency-Key returns the original result (200, same IDs)",
                   s2 == 200 and again["itemId"] == lost["itemId"] and again["eventId"] == lost["eventId"]
                   and again["idempotentReplay"] is True)
        s3, b3, _ = self.report("lost", self.body("wallet", tag, "different"), key=key)
        self.check("same key with a different body is rejected (409)", s3 == 409, "status %s" % s3)

        s, found, _ = self.report("found", self.body("wallet", tag), key=self.run + "-s1-found")
        self.check("report found item is accepted (202)", s == 202)
        self.say("  ... waiting for the matcher and notifier (up to 90 s)")
        m = self.wait_for(lambda: self.sent_match(lost["itemId"]), 90)
        self.check("a match is created and its notification is SENT", m is not None)
        allm = self.matches(lost["itemId"])
        self.check("exactly one match exists for the lost item", len(allm) == 1, "%d match(es)" % len(allm))
        if m:
            self.check("match score is at or above the threshold", float(m["score"]) >= 0.6, "score %s" % m["score"])
            self.say("      score breakdown: %s" % json.dumps(m["scoreBreakdown"]))
        ev = self.event(lost["itemId"], lost["eventId"])
        self.check("event history shows ITEM_LOST_REPORTED as PROCESSED", ev and ev["status"] == "PROCESSED",
                   ev and ev["status"])
        s, hist, _ = self.api.request("GET", "/v1/items/%s/events" % lost["itemId"])
        types = [e["eventType"] for e in hist["events"]] if s == 200 else []
        self.check("event history also contains NOTIFICATION_SENT", "NOTIFICATION_SENT" in types, types)
        s, item, _ = self.api.request("GET", "/v1/items/" + lost["itemId"])
        self.check("item status became MATCHED", s == 200 and item["status"] == "MATCHED")

    def f2(self):
        self.say("\n=== F2  Duplicate burst: same request sent 25 times ===")
        tag = self.tag("b")
        before = int(self.metrics().get("duplicatesPrevented", 0))
        s, lost, _ = self.report("lost", self.body("books", tag), key=self.run + "-f2-lost")
        statuses, ids = [], set()
        for _ in range(25):
            s, b, _ = self.report("found", self.body("books", tag), key=self.run + "-f2-found")
            statuses.append(s)
            if b and "itemId" in b:
                ids.add(b["itemId"])
        self.check("first request 202, the other 24 are replays (200)", statuses.count(202) == 1 and
                   statuses.count(200) == 24, "202 x%d, 200 x%d" % (statuses.count(202), statuses.count(200)))
        self.check("all 25 requests point to ONE item", len(ids) == 1)
        self.say("  ... waiting for the match (up to 90 s)")
        m = self.wait_for(lambda: self.sent_match(lost["itemId"]), 90)
        self.check("one match with notification SENT", m is not None)
        self.check("exactly one match, no duplicates", len(self.matches(lost["itemId"])) == 1)
        after = int(self.metrics().get("duplicatesPrevented", 0))
        self.check("duplicatesPrevented counter increased by at least 24", after - before >= 24,
                   "before %d, after %d" % (before, after))

    def f3(self):
        self.say("\n=== F3  Out-of-order: found is reported before lost ===")
        tag = self.tag("g")
        s, found, _ = self.report("found", self.body("keys", tag), key=self.run + "-f3-found")
        time.sleep(4)
        self.check("no match yet (the lost report does not exist)", len(self.matches(found["itemId"])) == 0)
        s, lost, _ = self.report("lost", self.body("keys", tag), key=self.run + "-f3-lost")
        self.say("  ... waiting for the match (up to 90 s)")
        m = self.wait_for(lambda: self.sent_match(lost["itemId"]), 90)
        self.check("match is created when the second report arrives, notification SENT", m is not None)
        self.check("the found item sees the same match", len(self.matches(found["itemId"])) == 1)

    def f5(self, st):
        self.say("\n=== F5  Publish failure recovered by the outbox sweeper ===")
        if not st or st["status"] != 202:
            return self.check("setup (needs an admin user and FaultInjection=true)", False, st and st["res"])
        res = st["res"]
        self.check("event was saved but NOT published (PENDING_PUBLISH)", res["eventStatus"] == "PENDING_PUBLISH")
        ev = self.event(res["itemId"], res["eventId"])
        self.check("event history confirms PENDING_PUBLISH", ev and ev["status"] == "PENDING_PUBLISH", ev and ev["status"])
        wait = 3 if self.fast else 65
        left = wait - (time.time() - st["t0"])
        if left > 0:
            self.say("  ... waiting %d s so the event is old enough for the sweeper" % left)
            time.sleep(left)
        s, sw, _ = self.api.request("POST", "/v1/admin/events/sweep")
        self.say("      sweep result: %s" % json.dumps(sw))
        ev = self.wait_for(lambda: (lambda e: e if e and e["status"] in ("PROCESSED", "SKIPPED") else None)(
            self.event(res["itemId"], res["eventId"])), 120)
        self.check("the stuck event was republished and PROCESSED (nothing lost)", ev is not None,
                   ev and ev["status"])

    def f1(self, st):
        self.say("\n=== F1  Poison event: retries, dead-letter queue, replay; others keep flowing ===")
        if not st or not st["ok"]:
            return self.check("setup (needs FaultInjection=true)", False)
        poison, good = st["poison"], st["good_lost"]
        self.say("  ... waiting for the healthy pair to be matched while the poison event keeps failing")
        m = self.wait_for(lambda: self.sent_match(good["itemId"]), 120)
        self.check("healthy events are processed and notified while the poison event fails", m is not None)
        ev = self.event(poison["itemId"], poison["eventId"])
        self.check("poison event is not processed (status %s)" % (ev and ev["status"]),
                   ev and ev["status"] in ("FAILED", "PROCESSING", "DEAD_LETTERED", "PUBLISHED"))
        limit = 60 if self.fast else 480
        self.say("  ... waiting for it to be retried 3 times and dead-lettered (about 3-4 minutes)")
        ev = self.wait_for(lambda: (lambda e: e if e and e["status"] == "DEAD_LETTERED" else None)(
            self.event(poison["itemId"], poison["eventId"])), limit, 5)
        self.check("poison event is DEAD_LETTERED after 3 attempts", ev is not None, ev and ev.get("lastError"))
        if ev:
            self.say("      attempts: %s, lastError: %s" % (ev.get("attempts"), ev.get("lastError")))
        s, lst, _ = self.api.request("GET", "/v1/admin/events?status=DEAD_LETTERED")
        self.check("admin can see it in GET /v1/admin/events?status=DEAD_LETTERED",
                   s == 200 and any(e["eventId"] == poison["eventId"] for e in lst["events"]))
        self.say("  ... waiting for the message to appear in the dead-letter queue")
        dlq = self.wait_for(lambda: self.metrics().get("queues", {}).get("eventsDlq", {}).get("waiting", 0) >= 1, 150, 5)
        self.check("the message is in the events dead-letter queue", bool(dlq))
        s, rep, _ = self.api.request("POST", "/v1/admin/events/replay")
        self.check("admin replay moves it back to the queue", s == 200 and rep["replayed"] >= 1, rep)
        ev = self.wait_for(lambda: (lambda e: e if e and e["status"] in ("PROCESSED", "SKIPPED") else None)(
            self.event(poison["itemId"], poison["eventId"])), 120)
        self.check("after replay the event reaches PROCESSED", ev is not None, ev and ev["status"])

    def f4(self, st):
        self.say("\n=== F4  Notifier outage: fails twice, then exactly one send ===")
        if not st or not st["ok"]:
            return self.check("setup (needs FaultInjection=true)", False)
        lost = st["lost"]
        self.say("  ... waiting for retries (about 2-3 minutes)")
        m = self.wait_for(lambda: self.sent_match(lost["itemId"]), 90 if self.fast else 420, 5)
        self.check("notification is eventually SENT", m is not None)
        if m:
            self.check("it took 3 attempts (2 failures, 1 success)", int(m.get("notifyAttempts", 0)) == 3,
                       "notifyAttempts=%s" % m.get("notifyAttempts"))
        s, hist, _ = self.api.request("GET", "/v1/items/%s/events" % lost["itemId"])
        sent = [e for e in hist["events"] if e["eventType"] == "NOTIFICATION_SENT"] if s == 200 else []
        self.check("exactly one NOTIFICATION_SENT event (no duplicate email)", len(sent) == 1, "%d event(s)" % len(sent))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--email")
    ap.add_argument("--password")
    ap.add_argument("--api", help="API base URL (default: read from the deployed stack)")
    ap.add_argument("--token", help="ID token (default: sign in with --email/--password)")
    ap.add_argument("--stack", default="p42-lost-found")
    ap.add_argument("--only", default="s1,f2,f3,f5,f1,f4", help="comma list of scenarios to run")
    ap.add_argument("--skip-slow", action="store_true", help="skip f1 and f4")
    ap.add_argument("--fast", action="store_true", help="short waits (only for the local fake AWS)")
    ap.add_argument("--out", default=None, help="results JSON file")
    args = ap.parse_args(argv)

    only = [s.strip().lower() for s in args.only.split(",") if s.strip()]
    if args.skip_slow:
        only = [s for s in only if s not in ("f1", "f4")]

    api_url, token = args.api, args.token
    if not api_url or not token:
        import awscli
        outputs = awscli.stack_outputs(args.stack)
        api_url = api_url or outputs["ApiUrl"]
        if not token:
            if not args.email:
                sys.exit("Give --email (and --password) or --token")
            password = args.password or getpass.getpass("Password for %s: " % args.email)
            token = awscli.get_token(outputs["UserPoolClientId"], args.email, password)

    run_id = str(int(time.time()))
    r = Runner(Api(api_url, token), run_id, args.fast)
    r.say("P42 demo run %s against %s" % (run_id, api_url))
    s, who, _ = r.api.request("GET", "/v1/whoami")
    if s != 200:
        sys.exit("Sign-in failed (whoami returned %s)" % s)
    r.say("signed in as %s, groups %s" % (who["email"], who["groups"]))
    if "admin" not in who["groups"] and set(only) & {"f1", "f2", "f3", "f4", "f5"}:
        r.say("WARNING: the failure experiments need an admin user (python scripts/create_user.py)")

    started = time.time()
    state = r.kickoff_slow(only)
    if "s1" in only:
        r.s1()
    if "f2" in only:
        r.f2()
    if "f3" in only:
        r.f3()
    if "f5" in only:
        r.f5(state.get("f5"))
    if "f4" in only:
        r.f4(state.get("f4"))
    if "f1" in only:
        r.f1(state.get("f1"))

    r.say("\n=== Admin metrics (for your report) ===")
    metrics = r.metrics()
    r.say(json.dumps(metrics, indent=2))

    passed = sum(1 for x in r.results if x["passed"])
    r.say("\n=== SUMMARY: %d/%d checks passed in %.0f s ===" % (passed, len(r.results), time.time() - started))
    for x in r.results:
        if not x["passed"]:
            r.say("  FAILED: %s %s" % (x["check"], x["detail"]))
    out = args.out or "demo_results_%s.json" % run_id
    with open(out, "w") as fh:
        json.dump({"runId": run_id, "api": api_url, "results": r.results, "metrics": metrics}, fh, indent=2)
    r.say("results saved to %s" % out)
    return 0 if passed == len(r.results) else 1


if __name__ == "__main__":
    sys.exit(main())
