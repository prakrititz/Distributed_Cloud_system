// Zero downtime: downloads keep running, each checked byte for byte, while
// pods are replaced. Not one may fail.
//
// Run it with scripts/load-test.sh rollout (which replaces web and the
// workers while this runs).
//
// setup() uploads one random 2 MB object (2 chunks, on different workers).
// Every download asks for it with "Cache-Control: no-cache", so every chunk is
// read from a worker, not from the controller's cache: a worker being replaced
// is noticed. teardown() deletes the object again.
import http from 'k6/http';
import crypto from 'k6/crypto';
import { check, fail } from 'k6';

const BASE = __ENV.BASE_URL || 'http://192.168.49.2';
const KEY = __ENV.OBJSTORE_KEY;
const SIZE = 2 * 1024 * 1024;
// Light on purpose: every download crosses the ingress, web, the controller and
// two workers, each checking SHA-256, and every request is logged to ELK. On a
// VM that is already busy, more load than this makes the VM itself stall.

export const options = {
  scenarios: {
    downloads: {
      executor: 'constant-arrival-rate',
      rate: parseInt(__ENV.RATE || '2', 10), // per second, under the 20/s rate limit of one client
      timeUnit: '1s',
      duration: __ENV.DURATION || '2m', // the rollout takes about 1 min
      preAllocatedVUs: 10,
      maxVUs: 40,
    },
  },
  thresholds: {
    http_req_failed: ['rate==0'], // no failed request at all
    checks: ['rate==1'], // and every download complete and intact
  },
};

const auth = { Authorization: `Bearer ${KEY}` };

export function setup() {
  if (!KEY) fail('OBJSTORE_KEY is not set');
  const res = http.post(`${BASE}/api/v1/objects?name=zero-downtime-${Date.now()}.bin`,
    crypto.randomBytes(SIZE),
    { headers: { ...auth, 'Content-Type': 'application/octet-stream' }, tags: { name: 'upload' } });
  if (res.status !== 201) fail(`the upload failed: ${res.status} ${res.body}`);
  const meta = res.json();
  return { id: meta.object_id, checksum: meta.checksum, size: meta.size };
}

export default function (obj) {
  const res = http.get(`${BASE}/api/v1/objects/${obj.id}`, {
    headers: { ...auth, 'Cache-Control': 'no-cache' },
    responseType: 'binary',
    tags: { name: 'download' },
  });
  if (res.status !== 200) {
    // the API's error says why (a busy controller, a chunk with no live copy, ...)
    console.warn(`${new Date().toISOString()} download failed: ${res.status} ${res.body ? String.fromCharCode(...new Uint8Array(res.body.slice(0, 300))) : res.error}`);
  }
  check(res, {
    'status 200': (r) => r.status === 200,
    'every byte arrived': (r) => r.body !== null && r.body.byteLength === obj.size,
    'same SHA-256 as uploaded': (r) => r.body !== null && crypto.sha256(r.body, 'hex') === obj.checksum,
  });
}

export function teardown(obj) {
  http.del(`${BASE}/api/v1/objects/${obj.id}`, null, { headers: auth, tags: { name: 'delete' } });
}
