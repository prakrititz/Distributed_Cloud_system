// Load on the web front end: a fixed number of page requests per second,
// held for a few minutes, so the autoscaler has to add web pods to keep their
// CPU use under 60% (k8s/autoscaling.yaml).
//
// Run it with scripts/load-test.sh web [RATE] [DURATION].
//
// A fixed arrival rate, not a fixed number of users: the load stays the same
// however fast the answers come, so more pods mean less CPU per pod, which is
// what the autoscaler aims for.
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || 'http://192.168.49.2';
const RATE = parseInt(__ENV.RATE || '300', 10);
const DURATION = __ENV.DURATION || '3m';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    pages: {
      executor: 'ramping-arrival-rate',
      startRate: 0,
      timeUnit: '1s',
      preAllocatedVUs: 50,
      maxVUs: 400,
      stages: [
        { target: RATE, duration: '30s' }, // ramp up
        { target: RATE, duration: DURATION }, // hold
        { target: 0, duration: '10s' }, // stop
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'], // under 1% errors while scaling
    http_req_duration: ['p(95)<500'], // 95% of answers within 0.5 s
  },
};

export default function () {
  const res = http.get(`${BASE}/`);
  check(res, { 'page served': (r) => r.status === 200 });
}
