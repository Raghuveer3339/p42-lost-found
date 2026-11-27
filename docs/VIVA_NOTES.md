# Viva notes - P42 Event-Driven Lost-and-Found Matching System

Read these until you can explain every answer in your own words.

## The 60-second explanation
People report lost or found items through a secured REST API. Each report is saved together with an event in one
database transaction, then published to a queue. A matcher function reads events from the queue, scores lost/found
pairs and stores matches. A notifier function sends one notification per match. Because queues deliver at least once,
every consumer is idempotent, failures are retried and then dead-lettered, and one bad message never blocks the rest.

## Likely questions

**Why serverless and event-driven?** The work is bursty and independent per report. Lambda scales with queue depth and
costs nothing when idle. The queue decouples the API (fast response, 202) from matching (slower work).

**Why DynamoDB and not SQL?** Access patterns are known and key-based. Conditional writes make idempotent claims atomic,
transactions support the outbox, and it scales with Lambda without connection pools. Trade-off: no ad-hoc queries, so
candidate lookup uses an index on category and type.

**What is the outbox pattern and why use it?** Saving to the database and sending to a queue are two systems, so one can
fail. We save the item and the event in ONE transaction (status PENDING_PUBLISH), then publish and mark PUBLISHED. If
publishing fails, the event stays PENDING_PUBLISH and the sweeper republishes it. No event is lost. (`items.py`,
`outbox.py`, `admin.sweep`)

**How do you stop duplicate notifications?** Four layers: (1) Idempotency-Key makes IDs deterministic so a repeated API
call creates nothing new; (2) the matcher claims each event with a conditional update, so a duplicate message finds it
already handled; (3) the match ID is `lostId#foundId` with `attribute_not_exists`, so a pair is stored once; (4) the
notification state machine PENDING -> SENDING -> SENT lets only the worker that wins the conditional update send.

**What happens when an event keeps failing?** SQS redelivers it. The matcher returns a partial batch failure for that
message only, records FAILED with the error, and marks it DEAD_LETTERED on the third failure. SQS then moves it to the
dead-letter queue (maxReceiveCount 3) and an alarm fires. An admin replays it with `POST /v1/admin/events/replay`.

**How is one failed event kept from blocking others?** Each message in a batch is processed separately. Only failed
message IDs are returned (ReportBatchItemFailures), so successful ones are deleted and never retried.

**What if a worker crashes halfway?** The claim carries a lease (60 s). After it expires, another delivery can reclaim the
event. The notifier has the same lease on SENDING.

**Delayed or out-of-order events?** Matching is symmetric: whichever report arrives second finds the first in the table.
Events for closed items are SKIPPED. (Experiment F3.)

**Is it really exactly-once?** Delivery is at-least-once; the effect is once, because the consumers are idempotent. One narrow
window remains: if the notifier crashes after sending the email but before saving SENT, a retry could send again. That is
documented in the proposal; SES-level de-duplication would be the next step.

**How does the matching score work?** `score = 0.40*text + 0.25*location + 0.20*date + 0.15*attributes`. Hard filters first:
same category, found date not before lost date, within 30 days. Threshold 0.60. The breakdown is stored with each match.
(`matching.py`)

**How is it secured?** Cognito JWT validated by API Gateway; groups `user` and `admin`; ownership checks (403 for other
people's items); admin-only endpoints; separate least-privilege IAM policy per function (no deletes, no wildcard tables);
input validation; HTTPS only; notifications omit contact details.

**How do you know it works under load?** k6 at 10, 50 and 200 req/s for 5 minutes. Targets: zero duplicate notifications,
zero lost events (every event ends PROCESSED, SKIPPED or DEAD_LETTERED), error rate under 1% at low and medium. Results are in
the report.

**What metrics do you collect?** Report-to-processed latency (p50/p95/p99), matcher duration, duplicates prevented, failure rate
and DLQ depth, queue depth and oldest message age. (CloudWatch dashboard and `GET /v1/admin/metrics`.)

## Live-modification drills (practise each one)

| Task | Where | What to change |
|---|---|---|
| Change a weight or the threshold | `template.yaml` Globals (`W_TEXT`, `MATCH_THRESHOLD`) or `matching.config()` defaults | edit the value, `sam build`, `sam deploy` |
| Add a new matching rule (for example same brand adds bonus) | `matching.score_pair()` | add a term and weight, update the unit test |
| Change the retry limit | `template.yaml` `maxReceiveCount` and `MAX_RECEIVE` in `matcher.py`/`notifier.py` | keep both equal |
| Add a category | `validation.CATEGORIES` | add the name |
| Change the date window | `DATE_WINDOW_DAYS` env var (default 30) | set it in the template |
| Add a new metric | `matcher.py` | `metrics.add_metric(name="X", unit=MetricUnit.Count, value=1)` |
| Add a new endpoint | `app.py` plus an Events entry in `template.yaml` | copy `get_item_events` as a pattern |
| Make notifications skip low scores | `matcher.create_match()` | check `scored["score"]` before `_send_notification` |
| Show where an event is stuck | `GET /v1/admin/events?status=PENDING_PUBLISH` | already built |

Always finish a modification by running `py -3.12 -m pytest -q tests`.
