# P42 - Event-Driven Lost-and-Found Matching System

Serverless, event-driven lost-and-found matching on AWS.
Course: Cloud Application and Development - Student: Raghuveer Singh (500122561), Batch-4 (CCVT).

People report lost or found items through a REST API. Each report becomes an **event**, processed
**asynchronously** (SQS + Lambda). A matcher scores lost/found pairs and the owner is notified **exactly once**,
even when events are duplicated, delayed or fail. Everything is deployed from one SAM template in `ap-south-1`.

```
User -> API Gateway (Cognito JWT) -> Lambda API --transaction--> DynamoDB (Items + Events)
                                          |
                                          +--publish--> SQS Events queue (+DLQ) --> Lambda Matcher --> DynamoDB (Matches)
                                                                                          |
                                      EventBridge sweeper (republishes unpublished events)  +--> SQS Notification queue (+DLQ)
                                                                                                    --> Lambda Notifier --> SES
CloudWatch: structured logs, custom metrics, dashboard, alarms
```

## 1. Deploy (about 10 minutes)

Prerequisites: Python 3.12, Git, AWS CLI v2 (`aws configure` done, region ap-south-1), AWS SAM CLI.

```
py -3.12 -m pip install -r requirements-dev.txt
py -3.12 -m pytest -q tests          # 41 tests must pass
sam build
sam deploy                           # answer y to "Deploy this changeset?"
```

If you still have the Phase 1 stack, delete it first so you start clean:
`sam delete --stack-name p42-lost-found --region ap-south-1`

If `sam build` complains about Python 3.12, make sure Python 3.12 is first on your PATH (as in Phase 1).

## 2. Create your user (user + admin groups)

```
py -3.12 scripts/create_user.py --email Raghuveer.122561@stu.upes.ac.in
```

## 3. Rehearse locally (free, no AWS needed)

```
py -3.12 scripts/local_demo.py
```

Runs the full demo against a fake AWS in about 20 seconds. All checks should print PASS.

## 4. Run the real demo (about 5 to 6 minutes)

```
py -3.12 scripts/demo.py --email Raghuveer.122561@stu.upes.ac.in
```

It reads the API URL from your stack, signs in, and runs six scenarios (basic flow, duplicate burst, out-of-order,
publish failure, poison event with DLQ replay, notifier outage). Each check prints PASS or FAIL, and the results are
saved to `demo_results_<id>.json` for your report. Options: `--only s1,f2,f3` and `--skip-slow` (skips the two
scenarios that take a few minutes).

## 5. Load test (low, medium, high)

Install k6 once (`winget install k6`). Then, one level at a time (try `-e DURATION=1m` first):

```
k6 run -e LEVEL=low    -e API_URL=<ApiUrl> -e CLIENT_ID=<UserPoolClientId> -e EMAIL=<email> -e PASSWORD=<password> --summary-export=results_low.json scripts/loadtest.js
k6 run -e LEVEL=medium -e API_URL=<ApiUrl> -e CLIENT_ID=<UserPoolClientId> -e EMAIL=<email> -e PASSWORD=<password> --summary-export=results_medium.json scripts/loadtest.js
k6 run -e LEVEL=high   -e API_URL=<ApiUrl> -e CLIENT_ID=<UserPoolClientId> -e EMAIL=<email> -e PASSWORD=<password> --summary-export=results_high.json scripts/loadtest.js
```

`<ApiUrl>` and `<UserPoolClientId>` are shown by `sam deploy` (Outputs). Levels: low 10 req/s, medium 50 req/s,
high 200 req/s. After each run, wait a minute for the queue to drain, then save the pipeline numbers:

```
py -3.12 scripts/demo.py --email <email> --only none --out metrics_low.json
```

## 6. Where to take screenshots (AWS console, region Mumbai)

- CloudFormation: stack `p42-lost-found` (CREATE_COMPLETE)
- CloudWatch > Dashboards > `P42-LostFound-dev` (pipeline outcomes, latency, queue depth, DLQ, API, Lambda)
- CloudWatch > Alarms (DLQ alarms fire during experiment F1 and F4)
- CloudWatch > Log groups > the Matcher/Notifier/API groups (structured JSON logs with correlationId, eventId, itemId)
- DynamoDB tables `p42-items-dev`, `p42-events-dev` (status PROCESSED / DEAD_LETTERED), `p42-matches-dev`
- SQS queues and their dead-letter queues (messages available)

## 7. Optional: real emails through SES

By default notifications run in dry-run mode (logged, not emailed). For real emails: SES console > Verified
identities > create an identity for your email and click the link in the verification mail, then:

```
sam deploy --parameter-overrides SenderEmail=<your verified email>
```

(SES starts in sandbox mode, so both the sender and the receiving address must be verified. Using the same
address as your test user works.)

## 8. Clean up (stops all cost)

```
sam delete --stack-name p42-lost-found --region ap-south-1
```

## Controlled failure experiments

Enabled by the template parameter `FaultInjection` (default true; set false for production).
A lost item whose title contains `[[FAIL:3]]` makes the matcher fail its first 3 attempts, `[[NOTIFYFAIL:2]]` makes the
notifier fail twice, and an admin can send the header `X-Fail-Publish: true` to simulate a publish failure.

## Git commit plan (one logical change per commit)

```
git add .gitignore samconfig.toml requirements-dev.txt README.md        && git commit -m "chore: project scaffold and documentation"
git add template.yaml                                                   && git commit -m "feat: infrastructure template (Cognito, DynamoDB, SQS with DLQs, API, functions, alarms, dashboard)"
git add src/api/common.py src/api/aws.py src/api/validation.py src/api/requirements.txt && git commit -m "feat: shared helpers and input validation"
git add src/api/outbox.py src/api/stats.py                              && git commit -m "feat: transactional outbox publisher and counters"
git add src/api/items.py                                                && git commit -m "feat: item reporting with idempotency, status changes and reads"
git add src/api/app.py                                                  && git commit -m "feat: REST API routes, authorization and error handling"
git add src/api/matching.py                                             && git commit -m "feat: weighted matching model"
git add src/api/matcher.py                                              && git commit -m "feat: matcher with conditional claim, lease and dead-letter bookkeeping"
git add src/api/notifier.py                                             && git commit -m "feat: notifier with exactly-once state machine"
git add src/api/admin.py src/api/sweeper.py                             && git commit -m "feat: admin metrics, DLQ replay and outbox sweeper"
git add tests/conftest.py tests/test_matching.py                        && git commit -m "test: fixtures and unit tests for the matching model"
git add tests/test_api.py tests/test_pipeline.py                        && git commit -m "test: API and pipeline tests including failure experiments F1-F5"
git add scripts/awscli.py scripts/create_user.py scripts/demo.py scripts/local_demo.py && git commit -m "feat: demo runner, user setup and local fake-AWS rehearsal"
git add scripts/loadtest.js                                             && git commit -m "feat: k6 load test for low, medium and high levels"
git add docs                                                            && git commit -m "docs: OpenAPI specification and viva notes"
```

Later: commit your results (`demo_results_*.json`, `results_*.json`) and the final report.

## Layout

```
template.yaml            infrastructure (SAM)
src/api/app.py           REST API routes          src/api/items.py     report/read logic, outbox write, idempotency
src/api/matcher.py       event consumer           src/api/matching.py  scoring model (pure functions)
src/api/notifier.py      notification sender      src/api/admin.py     metrics, replay, sweep
src/api/sweeper.py       scheduled outbox sweeper src/api/outbox.py    publish to SQS
src/api/validation.py    input rules              src/api/common.py    logger, time, errors
tests/                   41 automated tests       scripts/             demo, load test, user setup
docs/openapi.yaml        API documentation        docs/VIVA_NOTES.md   questions and live-modification drills
```
