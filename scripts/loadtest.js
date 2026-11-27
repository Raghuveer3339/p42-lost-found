// k6 load test for P42 at three workload levels.
//
//   k6 run -e LEVEL=low    -e API_URL=<ApiUrl> -e CLIENT_ID=<UserPoolClientId> -e EMAIL=<email> -e PASSWORD=<pw> scripts/loadtest.js
//   k6 run -e LEVEL=medium ... scripts/loadtest.js
//   k6 run -e LEVEL=high   ... scripts/loadtest.js
//   add  -e DURATION=1m  for a short trial run (default is 5m)
//   add  --summary-export=results_low.json  to save the numbers for your report
//
// Workload per request: 60% item reports (a lost item, later its matching found item; 5% of reports are
// re-sent with the same Idempotency-Key to prove duplicate handling), 30% reads (GET /v1/items),
// 10% status changes (PATCH ... CLOSED).
import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const LEVELS = {
  low:    { rate: 10,  vus: 20,  maxVus: 60 },
  medium: { rate: 50,  vus: 60,  maxVus: 200 },
  high:   { rate: 200, vus: 200, maxVus: 600 },
};
const level = __ENV.LEVEL || 'low';
const cfg = LEVELS[level];
if (!cfg) { throw new Error('LEVEL must be low, medium or high'); }
const REGION = __ENV.REGION || 'ap-south-1';

// 200/201/202 and 409 (expected when closing an already closed item) are not failures
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409));

const reportLatency = new Trend('report_latency_ms', true);
const readLatency = new Trend('read_latency_ms', true);
const resends = new Counter('duplicate_resends');
const resendsOk = new Counter('duplicate_resends_replayed');

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      rate: cfg.rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '5m',
      preAllocatedVUs: cfg.vus,
      maxVUs: cfg.maxVus,
    },
  },
  thresholds: {
    http_req_failed: [{ threshold: 'rate<0.01', abortOnFail: false }],
    http_req_duration: [{ threshold: 'p(95)<2000', abortOnFail: false }],
  },
};

const CATEGORIES = ['wallet', 'keys', 'bag', 'books', 'documents', 'electronics', 'clothing'];
const WORDS = { wallet: 'leather wallet', keys: 'house keys', bag: 'travel backpack', books: 'physics books',
                documents: 'passport folder', electronics: 'wireless headphones', clothing: 'winter jacket' };

export function setup() {
  let token = __ENV.TOKEN;
  if (!token) {
    const res = http.post('https://cognito-idp.' + REGION + '.amazonaws.com/', JSON.stringify({
      AuthFlow: 'USER_PASSWORD_AUTH', ClientId: __ENV.CLIENT_ID,
      AuthParameters: { USERNAME: __ENV.EMAIL, PASSWORD: __ENV.PASSWORD },
    }), { headers: { 'Content-Type': 'application/x-amz-json-1.1',
                     'X-Amz-Target': 'AWSCognitoIdentityProviderService.InitiateAuth' } });
    if (res.status !== 200) { throw new Error('Cognito sign-in failed: ' + res.status + ' ' + res.body); }
    token = res.json('AuthenticationResult.IdToken');
  }
  return { token: token, run: String(Date.now()) };
}

// each virtual user keeps its own small state (k6 gives every VU its own copy of these variables)
let pendingLost = [];   // lost items waiting for their matching found report
let createdIds = [];    // item ids this VU created (used for status changes)

function body(cat, tag) {
  const d = new Date().toISOString().slice(0, 10);
  return JSON.stringify({ category: cat, title: WORDS[cat] + ' ' + tag, description: tag,
                          locationText: 'Zone ' + tag, eventDate: d });
}

export default function (data) {
  const headers = { Authorization: 'Bearer ' + data.token, 'Content-Type': 'application/json' };
  const r = Math.random();

  if (r < 0.60) {
    let kind = 'lost', tag, cat;
    if (pendingLost.length > 0 && Math.random() < 0.5) {
      const p = pendingLost.shift();
      kind = 'found'; tag = p.tag; cat = p.cat;
    } else {
      tag = 't' + data.run + 'v' + __VU + 'i' + __ITER;
      cat = CATEGORIES[(__VU + __ITER) % CATEGORIES.length];
    }
    const key = data.run + '-' + __VU + '-' + __ITER;
    const payload = body(cat, tag);
    const res = http.post(__ENV.API_URL + '/v1/items/' + kind, payload,
                          { headers: Object.assign({ 'Idempotency-Key': key }, headers), tags: { name: 'POST report' } });
    reportLatency.add(res.timings.duration);
    const ok = check(res, { 'report accepted (202)': (x) => x.status === 202 });
    if (ok) {
      if (kind === 'lost') { pendingLost.push({ tag: tag, cat: cat }); createdIds.push(res.json('itemId')); }
      if (Math.random() < 0.05) {
        resends.add(1);
        const again = http.post(__ENV.API_URL + '/v1/items/' + kind, payload,
                                { headers: Object.assign({ 'Idempotency-Key': key }, headers), tags: { name: 'POST resend' } });
        if (check(again, { 'resend replayed (200)': (x) => x.status === 200 })) { resendsOk.add(1); }
      }
    }
  } else if (r < 0.90) {
    const res = http.get(__ENV.API_URL + '/v1/items?limit=20', { headers: headers, tags: { name: 'GET items' } });
    readLatency.add(res.timings.duration);
    check(res, { 'list ok (200)': (x) => x.status === 200 });
  } else if (createdIds.length > 0) {
    const id = createdIds.pop();
    const res = http.patch(__ENV.API_URL + '/v1/items/' + id + '/status', JSON.stringify({ status: 'CLOSED' }),
                           { headers: headers, tags: { name: 'PATCH status' } });
    check(res, { 'status change ok (200 or 409)': (x) => x.status === 200 || x.status === 409 });
  }
}
