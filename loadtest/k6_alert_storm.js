import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8016').replace(/\/+$/, '');
const WEBHOOK_SECRET =
  __ENV.ALERTMANAGER_WEBHOOK_SECRET || 'dev-alertmanager-webhook-secret';
const SELECTED_SCENARIO = (__ENV.SCENARIO || 'all').toLowerCase();

const createdIncidents = new Counter('aiops_webhook_created_incidents');
const deduplicatedAlerts = new Counter('aiops_webhook_deduplicated_alerts');

const FIXED_FINGERPRINTS = [
  'k6-dedup-fp-001',
  'k6-dedup-fp-002',
  'k6-dedup-fp-003',
  'k6-dedup-fp-004',
  'k6-dedup-fp-005',
];

const scenarios = {};
if (SELECTED_SCENARIO === 'all' || SELECTED_SCENARIO === 'dedup') {
  scenarios.dedup_storm = {
    executor: 'constant-vus',
    exec: 'dedupStorm',
    vus: Number(__ENV.DEDUP_VUS || 20),
    duration: __ENV.DEDUP_DURATION || '15s',
    tags: { scenario: 'dedup_storm' },
  };
}
if (SELECTED_SCENARIO === 'all' || SELECTED_SCENARIO === 'unique') {
  scenarios.unique_storm = {
    executor: 'ramping-vus',
    exec: 'uniqueStorm',
    startVUs: 5,
    stages: [
      { duration: __ENV.RAMP_UP || '10s', target: Number(__ENV.UNIQUE_VUS_MID || 20) },
      { duration: __ENV.RAMP_PEAK || '15s', target: Number(__ENV.UNIQUE_VUS_PEAK || 50) },
      { duration: __ENV.RAMP_DOWN || '5s', target: 0 },
    ],
    tags: { scenario: 'unique_storm' },
  };
}

export const options = {
  scenarios,
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
  },
};

function sendAlert(fingerprint, faultType, serviceName, summary) {
  const payload = JSON.stringify({
    version: '4',
    status: 'firing',
    receiver: 'k6-alert-storm',
    alerts: [
      {
        status: 'firing',
        fingerprint,
        labels: {
          alertname: 'K6AlertStormSynthetic',
          severity: 'critical',
          service: serviceName,
          fault_type: faultType,
        },
        annotations: {
          summary,
        },
      },
    ],
  });

  const res = http.post(`${BASE_URL}/api/v1/webhooks/alertmanager`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${WEBHOOK_SECRET}`,
    },
    timeout: '5s',
  });

  const ok = check(res, {
    'HTTP 200 (zero 500s)': (r) => r.status === 200,
    'valid JSON response': (r) => {
      try {
        const body = r.json();
        return body && body.status === 'ok' && Array.isArray(body.results);
      } catch (_) {
        return false;
      }
    },
  });

  if (ok) {
    try {
      const action = res.json().results[0]?.action;
      if (action === 'created') createdIncidents.add(1);
      if (action === 'deduplicated') deduplicatedAlerts.add(1);
    } catch (_) {
      // ignore parse error already accounted for in checks
    }
  }
}

export function dedupStorm() {
  const fp = FIXED_FINGERPRINTS[__ITER % FIXED_FINGERPRINTS.length];
  sendAlert(
    fp,
    'db_connection_pool_exhausted',
    'payment-core',
    `k6 dedup storm on fixed fingerprint ${fp}`
  );
  sleep(0.05);
}

export function uniqueStorm() {
  const fp = `k6-unique-${__VU}-${__ITER}-${Date.now()}`;
  const faults = [
    ['db_connection_pool_exhausted', 'payment-core'],
    ['slow_sql_lock_contention', 'order-ledger'],
    ['redis_hotkey_cache_breakdown', 'catalog-gateway'],
  ];
  const [faultType, serviceName] = faults[(__VU + __ITER) % faults.length];
  sendAlert(fp, faultType, serviceName, `k6 unique alert storm ${fp}`);
  sleep(0.1);
}
