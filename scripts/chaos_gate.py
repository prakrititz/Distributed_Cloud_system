#!/usr/bin/env python3
"""The chaos gate: right after a deploy, prove that the new version still
survives losing a storage worker. The pipeline runs it (ansible/chaos-gate.yml)
after the Deploy stage; if it fails, the deploy is rolled back
(ansible/rollback.yml).

    OBJSTORE_KEY=<an admin's key> scripts/chaos_gate.py --url http://192.168.49.2 --version 42-abc1234

What it does, each step timed and written to the report:

  1. the store answers with the expected version, and all its workers are alive
  2. it uploads a file of random bytes: several chunks, each on two workers,
     some of them on the last worker (worker-3), which it will take down
  3. it takes worker-3 down and keeps it down: the worker StatefulSet is
     scaled from 4 to 3 (so Kubernetes does not bring it back), and the pod is
     crashed (1 s to stop, then SIGKILL), not shut down tidily
  4. as soon as the pod is gone, it downloads the file: every byte must
     match (SHA-256), read from the workers, not from the controller's cache
  5. it keeps the worker down for 20 s (--hold): the controller must count it
     as down, and a download every few seconds must still match
  6. it scales the StatefulSet back to 4: the worker must come back with its
     disk, at the new version
  7. it waits until every chunk of the file has its two good copies again
     (the controller checks each copy's checksum on the worker's disk)
  8. it downloads once more, then deletes the file

20 s is well inside the controller's repair grace (a worker must be counted
down for 30 s before its chunks are copied elsewhere): the gate tests
failover, not repair. The worker count is put back whatever happens, even
when a step fails.

Any step that fails stops the gate with exit status 1. The file is deleted
whatever happens.

--drill fails the gate on purpose, for a real reason: it kills BOTH workers
that hold the file's first chunk (Kubernetes restarts them, there is no
hold), so the download in step 4 cannot succeed.
It shows that the gate catches lost data and that the rollback works.

Needs only Python's standard library and kubectl. The key is read from the
environment (OBJSTORE_KEY) and never printed.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

FILE_SIZE = 2_621_440           # 2.5 MiB: three 1 MiB chunks
HTTP_TIMEOUT = 60
HOLD_SECONDS = 20               # how long the worker stays down
DOWNLOAD_EVERY = 5              # seconds between downloads while it is down
UPLOAD_TRIES = 5                # uploads until worker-3 holds a copy of the file


class GateFailed(Exception):
    """A check of the gate did not hold."""


class Store:
    """The object store's HTTP API, as an admin client."""

    def __init__(self, url, key):
        self.url = url.rstrip("/")
        self.key = key
        # straight to the Ingress, never through a proxy from the environment
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(self, method, path, data=None, headers=None, expect=(200,)):
        req = urllib.request.Request(self.url + path, data=data, method=method)
        req.add_header("Authorization", f"Bearer {self.key}")
        for name, value in (headers or {}).items():
            req.add_header(name, value)
        try:
            with self.opener.open(req, timeout=HTTP_TIMEOUT) as resp:
                status, body = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            status, body = e.code, e.read()
        except (urllib.error.URLError, OSError) as e:
            raise GateFailed(f"{method} {path}: no answer ({e})") from e
        if status not in expect:
            raise GateFailed(f"{method} {path}: HTTP {status}: {body[:200].decode('utf-8', 'replace')}")
        return status, body

    def json(self, method, path, **kwargs):
        return json.loads(self.request(method, path, **kwargs)[1] or b"null")

    def version(self):
        return self.json("GET", "/version").get("version")

    def nodes(self):
        return self.json("GET", "/api/v1/nodes")

    def upload(self, name, data):
        query = urllib.parse.urlencode({"name": name})
        return self.json("POST", f"/api/v1/objects?{query}", data=data,
                         headers={"Content-Type": "application/octet-stream"}, expect=(201,))

    def metadata(self, object_id):
        return self.json("GET", f"/api/v1/objects/{object_id}/metadata")

    def download(self, object_id):
        # no-cache: every chunk is read from a worker, not from the controller's memory
        return self.request("GET", f"/api/v1/objects/{object_id}",
                            headers={"Cache-Control": "no-cache"})[1]

    def replication(self):
        return self.json("GET", "/api/v1/replication")

    def delete(self, object_id):
        self.request("DELETE", f"/api/v1/objects/{object_id}", expect=(200, 204, 404))


class Cluster:
    """The few kubectl calls the gate needs."""

    def __init__(self, namespace, kubectl="kubectl"):
        self.namespace = namespace
        self.kubectl = kubectl

    def run(self, *args):
        r = subprocess.run([self.kubectl, "-n", self.namespace, *args],
                           capture_output=True, text=True, timeout=120, check=False)
        if r.returncode != 0:
            raise GateFailed(f"kubectl {' '.join(args)}: {r.stderr.strip() or r.stdout.strip()}")
        return r.stdout

    def pod(self, name):
        """(uid, ready) of a pod, or (None, False) if there is none."""
        try:
            pod = json.loads(self.run("get", "pod", name, "-o", "json"))
        except GateFailed:
            return None, False
        conditions = pod.get("status", {}).get("conditions", [])
        ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions)
        deleting = bool(pod.get("metadata", {}).get("deletionTimestamp"))
        return pod["metadata"]["uid"], ready and not deleting

    def kill(self, name):
        self.run("delete", "pod", name, "--grace-period=1", "--wait=false")

    def replicas(self, statefulset):
        return int(self.run("get", "statefulset", statefulset, "-o", "jsonpath={.spec.replicas}"))

    def scale(self, statefulset, replicas):
        self.run("scale", "statefulset", statefulset, f"--replicas={replicas}")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def wait_for(what, check, timeout, interval=2.0):
    """Call check() until it returns something true; give up after timeout s."""
    deadline = time.monotonic() + timeout
    last_error = None
    while True:
        try:
            result = check()
            if result:
                return result
        except GateFailed as e:
            last_error = e
        if time.monotonic() >= deadline:
            raise GateFailed(f"{what}: not within {timeout:.0f} s" + (f" (last error: {last_error})" if last_error else ""))
        time.sleep(interval)


def object_chunks_healthy(report, object_id, chunk_count):
    """Every chunk of the object has its full number of good copies."""
    chunks = [c for c in report.get("chunks", []) if c.get("object_id") == object_id]
    return len(chunks) == chunk_count and all(c.get("status") == "healthy" for c in chunks)


class Gate:
    def __init__(self, store, cluster, version, drill=False, size=FILE_SIZE, timeouts=None, out=sys.stdout,
                 hold=HOLD_SECONDS, statefulset="worker"):
        self.store, self.cluster, self.version, self.drill, self.size = store, cluster, version, drill, size
        self.hold, self.statefulset = hold, statefulset
        self.scaled_from = None          # the worker count to put back, while scaled down
        self.timeouts = {"workers": 120, "down": 30, "back": 300, "copies": 180, **(timeouts or {})}
        self.out = out
        self.steps = []
        self.report = {"version": version, "url": store.url, "drill": drill, "hold_seconds": hold,
                       "passed": False, "steps": self.steps}

    def say(self, line):
        print(line, file=self.out, flush=True)

    def step(self, name, action):
        """Run one step, time it and record it; a failure ends the gate."""
        started = time.monotonic()
        try:
            detail = action()
        except Exception as e:  # recorded, then the gate stops
            seconds = round(time.monotonic() - started, 1)
            self.steps.append({"step": name, "ok": False, "seconds": seconds, "detail": str(e)})
            self.say(f"  FAIL {name} ({seconds} s): {e}")
            raise GateFailed(f"{name}: {e}") from e
        seconds = round(time.monotonic() - started, 1)
        self.steps.append({"step": name, "ok": True, "seconds": seconds, "detail": detail})
        self.say(f"  ok   {name} ({seconds} s): {detail}")
        return detail

    def check_download(self, data, when):
        got = self.store.download(self.object_id)
        if len(got) != len(data) or sha256(got) != sha256(data):
            raise GateFailed(f"{when}: got {len(got)} bytes, sha256 {sha256(got)[:12]}…; "
                             f"expected {len(data)} bytes, sha256 {sha256(data)[:12]}…")
        return f"{len(got)} bytes, sha256 {sha256(got)[:12]}… matches"

    def restore_workers(self):
        """Put the worker count back if the gate scaled it down (also after a failure)."""
        if self.scaled_from is None:
            return
        try:
            self.cluster.scale(self.statefulset, self.scaled_from)
            self.say(f"  (worker StatefulSet back to {self.scaled_from} replicas)")
            self.scaled_from = None
        except GateFailed as e:
            self.say(f"  (COULD NOT scale the workers back to {self.scaled_from}: {e}; "
                     f"run: kubectl -n {self.cluster.namespace} scale statefulset {self.statefulset} "
                     f"--replicas={self.scaled_from})")
            self.report["error"] = (self.report.get("error", "") + f"; workers left at {self.scaled_from - 1}").lstrip("; ")
            self.report["passed"] = False

    def run(self):
        self.object_id = None
        started = time.monotonic()
        self.say(f"Chaos gate for {self.version} at {self.store.url}" + (" (DRILL: it will fail)" if self.drill else ""))
        try:
            self._run()
            self.report["passed"] = True
            self.say(f"PASSED: {self.version} kept every byte while a worker was down for {self.hold:g} s, "
                     "and healed itself")
        except GateFailed as e:
            self.report["error"] = str(e)
            self.say(f"FAILED: {e}")
        finally:
            self.restore_workers()
            if self.object_id:
                try:
                    self.store.delete(self.object_id)
                    self.say(f"  (test file {self.object_id} deleted)")
                except GateFailed as e:
                    self.say(f"  (could not delete the test file {self.object_id}: {e})")
            self.report["seconds"] = round(time.monotonic() - started, 1)
        return self.report["passed"]

    def _run(self):
        version, t = self.version, self.timeouts

        def ready():
            running = self.store.version()
            if running != version:
                raise GateFailed(f"the controller runs {running}, not {version}")
            nodes = wait_for("all workers alive at the new version",
                             lambda: (lambda n: n if n and all(w.get("alive") and w.get("version") == version
                                                               for w in n) else None)(self.store.nodes()),
                             t["workers"])
            self.workers = sorted(w["node"] for w in nodes)
            return f"controller and {len(nodes)} workers at {version}"
        self.step("store ready", ready)

        data = os.urandom(self.size)
        if self.drill:
            target = None
        else:
            self.workers_wanted = self.cluster.replicas(self.statefulset)
            target = f"{self.statefulset}-{self.workers_wanted - 1}"   # the one scaling down removes

        def upload():
            for attempt in range(1, UPLOAD_TRIES + 1):
                meta = self.store.upload(f"chaos-gate-{version}-{int(time.time())}.bin", data)
                self.object_id = meta["object_id"]
                meta = self.store.metadata(self.object_id)
                if target is None or any(target in c["replicas"] for c in meta["chunks"]):
                    break
                # none of its chunks is on the worker that will go down: try again
                self.store.delete(self.object_id)
                self.object_id = None
            else:
                raise GateFailed(f"{UPLOAD_TRIES} uploads and none had a copy on {target}")
            self.meta = meta
            self.report["object"] = {"object_id": self.object_id, "size": meta["size"],
                                     "chunks": meta["chunk_count"], "copies_per_chunk": meta["copies_per_chunk"],
                                     "uploads": attempt}
            if meta["checksum"] != sha256(data):
                raise GateFailed("the store recorded a different checksum than the file's")
            spread = {c["index"]: c["replicas"] for c in meta["chunks"]}
            if any(len(set(r)) < 2 for r in spread.values()):
                raise GateFailed(f"a chunk has fewer than two copies: {spread}")
            return f"{meta['size']} bytes in {meta['chunk_count']} chunks: {spread}"
        self.step("upload a test file", upload)

        victims = sorted(set(self.meta["chunks"][0]["replicas"])) if self.drill else [target]
        self.report["killed"] = victims
        before = {}

        def kill():
            if not self.drill:
                # fewer replicas first, so Kubernetes does not start it again
                self.scaled_from = self.workers_wanted
                self.cluster.scale(self.statefulset, self.workers_wanted - 1)
            for pod in victims:
                before[pod] = self.cluster.pod(pod)[0]
                self.cluster.kill(pod)
            # gone: the old pod no longer exists (in the drill, its replacement may be starting)
            for pod in victims:
                wait_for(f"pod {pod} stopped", lambda pod=pod: self.cluster.pod(pod)[0] != before[pod],
                         t["down"], interval=0.5)
            self.down_at = time.monotonic()
            if self.drill:
                return f"killed pod {', '.join(victims)} (drill: both copies of chunk 0)"
            held = sum(1 for c in self.meta["chunks"] if target in c["replicas"])
            return (f"{target} crashed and kept away (StatefulSet {self.workers_wanted} -> {self.workers_wanted - 1}); "
                    f"it held {held} of the file's {self.meta['chunk_count']} chunks")
        self.step("take a worker down", kill)

        self.step("download while the worker is gone",
                  lambda: self.check_download(data, "right after the crash"))

        def hold():
            wait_for("the controller counts it as down",
                     lambda: any(w["node"] in victims and not w.get("alive") for w in self.store.nodes()),
                     min(t["down"], self.hold), interval=1)
            noticed = round(time.monotonic() - self.down_at, 1)
            downloads = 1
            self.check_download(data, "while it was down")
            while time.monotonic() - self.down_at < self.hold:
                time.sleep(min(DOWNLOAD_EVERY, max(0.0, self.hold - (time.monotonic() - self.down_at))))
                if self.cluster.pod(target)[0] is not None:
                    raise GateFailed(f"{target} came back while it should have been held down")
                self.check_download(data, f"{time.monotonic() - self.down_at:.0f} s into the outage")
                downloads += 1
            return (f"{target} down {time.monotonic() - self.down_at:.0f} s; the controller counted it down after "
                    f"{noticed} s; {downloads} downloads, every byte matched")

        def seen_down():
            wait_for("the controller counts it as down",
                     lambda: any(w["node"] in victims and not w.get("alive") for w in self.store.nodes()),
                     t["down"], interval=1)
            return f"controller: {', '.join(victims)} down; " + self.check_download(data, "while it was down")

        if self.drill:
            self.step("download while the controller counts it down", seen_down)
        else:
            self.step(f"keep it down for {self.hold:g} s", hold)

        def back():
            if not self.drill:
                self.cluster.scale(self.statefulset, self.scaled_from)
                self.scaled_from = None
            for pod in victims:
                wait_for(f"pod {pod} recreated and ready",
                         lambda pod=pod: (lambda uid, ok: uid and uid != before[pod] and ok)(*self.cluster.pod(pod)),
                         t["back"])
            wait_for("the controller sees it alive at the new version",
                     lambda: all(w.get("alive") and w.get("version") == version
                                 for w in self.store.nodes() if w["node"] in victims),
                     t["back"])
            how = "recreated by Kubernetes" if self.drill else f"scaled back to {self.workers_wanted}, same disk"
            return f"{', '.join(victims)} {how}, registered again at {version}"
        self.step("the worker comes back", back)

        def copies():
            wait_for("every chunk has two good copies again",
                     lambda: object_chunks_healthy(self.store.replication(), self.object_id,
                                                   self.meta["chunk_count"]),
                     t["copies"])
            return f"all {self.meta['chunk_count']} chunks have {self.meta['copies_per_chunk']} good copies"
        self.step("both copies restored", copies)

        self.step("download after healing", lambda: self.check_download(data, "after healing"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--url", required=True, help="the store's address, e.g. http://192.168.49.2")
    parser.add_argument("--version", required=True, help="the build that must be running, e.g. 42-abc1234")
    parser.add_argument("--namespace", default="object-store")
    parser.add_argument("--kubectl", default=os.environ.get("KUBECTL", "kubectl"))
    parser.add_argument("--report", help="write the result as JSON here")
    parser.add_argument("--hold", type=float, default=HOLD_SECONDS,
                        help=f"seconds the worker stays down (default {HOLD_SECONDS}; keep it under the repair grace, 30)")
    parser.add_argument("--statefulset", default="worker", help="the workers' StatefulSet")
    parser.add_argument("--drill", action="store_true",
                        help="kill both copies of a chunk, so the gate fails (to try the rollback)")
    args = parser.parse_args(argv)

    key = os.environ.get("OBJSTORE_KEY", "")
    if not key:
        parser.error("set OBJSTORE_KEY to an admin's API key")

    gate = Gate(Store(args.url, key), Cluster(args.namespace, args.kubectl), args.version, drill=args.drill,
                hold=args.hold, statefulset=args.statefulset)
    passed = gate.run()
    if args.report:
        os.makedirs(os.path.dirname(os.path.abspath(args.report)), exist_ok=True)
        with open(args.report, "w", encoding="utf-8") as f:
            json.dump(gate.report, f, indent=2)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
