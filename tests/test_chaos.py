"""The chaos gate and the automatic rollback (phase 10): scripts/chaos_gate.py
against a fake store and a fake cluster, and the playbooks, the Jenkins
stage and the Kibana markers checked as files. No cluster needed.

The decisions they keep:
- the gate passes only if every byte comes back while a worker is gone, the
  worker returns at the new version, and every chunk has both copies again
- the test file is deleted whatever happens; the API key is never printed
- a drill fails the gate for a real reason (both copies of a chunk killed)
- a failed gate rolls back with `kubectl rollout undo`, only the workloads at
  the failed version, and checks the old version answers afterwards
- every deploy, gate and rollback is marked in Kibana, written with Logstash's
  own least-privileged user, and a marker that cannot be written never fails
  a deploy
"""
import hashlib
import importlib.util
import io
import json
import os
import re

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


spec = importlib.util.spec_from_file_location("chaos_gate", os.path.join(ROOT, "scripts", "chaos_gate.py"))
chaos = importlib.util.module_from_spec(spec)
spec.loader.exec_module(chaos)

VERSION = "42-abc1234"
KEY = "the-admin-key-never-printed"


# --- fakes -------------------------------------------------------------------

class FakeTime:
    """A clock that only moves when the gate sleeps."""

    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now

    def time(self):
        return 1797300000

    def sleep(self, seconds):
        self.now += seconds


class FakeCluster:
    """A worker StatefulSet of four pods. A killed pod is gone at once; it is
    recreated (new uid) `restart` seconds later, but only while its index is
    below the replica count (as Kubernetes does), and never if comes_back is
    False. Scaling back up starts the restart time again."""

    namespace = "object-store"

    def __init__(self, clock, store, restart=10.0, comes_back=True, scale_fails=False):
        self.clock, self.store, self.restart, self.comes_back = clock, store, restart, comes_back
        self.scale_fails = scale_fails
        self.uids = {f"worker-{i}": f"uid-{i}-0" for i in range(4)}
        self.gone_since = {}
        self.killed = []
        self.wanted = 4
        self.scaled = []           # (time, replicas)

    def pod(self, name):
        if name in self.gone_since:
            index = int(name.rsplit("-", 1)[1])
            if (not self.comes_back or index >= self.wanted
                    or self.clock.now < self.gone_since[name] + self.restart):
                return None, False
            del self.gone_since[name]
            n = int(self.uids[name].rsplit("-", 1)[1]) + 1
            self.uids[name] = self.uids[name].rsplit("-", 1)[0] + f"-{n}"
            self.store.down.discard(name)
        return self.uids[name], True

    def kill(self, name):
        self.killed.append(name)
        self.gone_since[name] = self.clock.now
        self.store.down.add(name)

    def replicas(self, statefulset):
        assert statefulset == "worker"
        return self.wanted

    def scale(self, statefulset, replicas):
        if self.scale_fails and replicas > self.wanted:
            raise chaos.GateFailed("kubectl scale statefulset worker: connection refused")
        self.scaled.append((self.clock.now, replicas))
        if replicas > self.wanted:
            for name in self.gone_since:
                self.gone_since[name] = self.clock.now
        self.wanted = replicas


class FakeStore:
    """The store: three chunks, two copies each. A chunk can be read while at
    least one of its copies is on a worker that is up."""

    url = "http://store"

    SPREAD = {0: ["worker-2", "worker-1"], 1: ["worker-3", "worker-0"], 2: ["worker-2", "worker-3"]}
    WITHOUT_WORKER_3 = {0: ["worker-2", "worker-1"], 1: ["worker-1", "worker-0"], 2: ["worker-2", "worker-0"]}

    def __init__(self, clock, heal=True, corrupt=False, version=VERSION, placements=None, notices_down=True):
        self.clock, self.heal, self.corrupt, self.running = clock, heal, corrupt, version
        self.notices_down = notices_down
        self.down = set()
        self.data = None
        self.deleted = []
        self.uploads = 0
        self.downloads = []        # times of the downloads
        self.placements = list(placements or [])
        self.replicas = self.SPREAD

    def version(self):
        return self.running

    def nodes(self):
        return [{"node": f"worker-{i}", "alive": f"worker-{i}" not in self.down or not self.notices_down,
                 "version": self.running} for i in range(4)]

    def upload(self, name, data):
        self.data = data
        self.uploads += 1
        self.replicas = self.placements.pop(0) if self.placements else self.SPREAD
        return {"object_id": f"obj-{self.uploads}"}

    def metadata(self, object_id):
        return {"object_id": object_id, "size": len(self.data), "chunk_count": 3, "copies_per_chunk": 2,
                "checksum": hashlib.sha256(self.data).hexdigest(),
                "chunks": [{"index": i, "replicas": r} for i, r in self.replicas.items()]}

    def download(self, object_id):
        self.downloads.append(self.clock.now)
        for i, replicas in self.replicas.items():
            if all(r in self.down for r in replicas):
                raise chaos.GateFailed(f"GET /api/v1/objects/{object_id}: HTTP 503: No good copy of chunk {i}")
        return self.data[:-1] + b"x" if self.corrupt else self.data

    def replication(self):
        healthy = self.heal and not self.down
        return {"chunks": [{"object_id": f"obj-{self.uploads}", "index": i, "status": "healthy" if healthy else "under_replicated"}
                           for i in range(3)]}

    def delete(self, object_id):
        self.deleted.append(object_id)


@pytest.fixture
def clock(monkeypatch):
    fake = FakeTime()
    monkeypatch.setattr(chaos, "time", fake)
    return fake


def run_gate(clock, store=None, cluster=None, **kwargs):
    store = store or FakeStore(clock)
    cluster = cluster or FakeCluster(clock, store)
    out = io.StringIO()
    gate = chaos.Gate(store, cluster, VERSION, size=3000, out=out, **kwargs)
    passed = gate.run()
    return passed, gate, store, cluster, out.getvalue()


# --- the gate ----------------------------------------------------------------

def test_a_healthy_store_passes_every_step(clock):
    passed, gate, store, cluster, out = run_gate(clock)
    assert passed, out
    assert [s["step"] for s in gate.steps] == [
        "store ready", "upload a test file", "take a worker down", "download while the worker is gone",
        "keep it down for 20 s", "the worker comes back", "both copies restored", "download after healing"]
    assert all(s["ok"] for s in gate.steps)
    assert gate.report["passed"] is True and "PASSED" in out


def test_it_takes_down_the_worker_that_scaling_down_removes(clock):
    _, gate, _, cluster, _ = run_gate(clock)
    assert cluster.killed == ["worker-3"]
    assert gate.report["killed"] == ["worker-3"]
    assert [n for _, n in cluster.scaled] == [3, 4]          # down to 3, then back to 4


def test_the_worker_is_held_down_for_20_seconds_while_every_download_matches(clock):
    store = FakeStore(clock)
    passed, gate, _, cluster, _ = run_gate(clock, store=store)
    assert passed
    (down_at, _), (up_at, _) = cluster.scaled
    assert up_at - down_at >= 20
    during = [t for t in store.downloads if down_at <= t < up_at]
    assert len(during) >= 5                  # right after the crash, then every 5 s
    assert "every byte matched" in gate.steps[4]["detail"]


def test_kubernetes_cannot_bring_it_back_during_the_hold(clock):
    # restart=0: Kubernetes would recreate a deleted pod at once, if the
    # StatefulSet still wanted it
    store = FakeStore(clock)
    passed, gate, _, _, out = run_gate(clock, store=store, cluster=FakeCluster(clock, store, restart=0))
    assert passed, out
    assert "came back while it should have been held down" not in out


def test_the_controller_must_notice_the_worker_is_down(clock):
    passed, gate, _, cluster, _ = run_gate(clock, store=FakeStore(clock, notices_down=False))
    assert not passed
    assert gate.steps[-1]["step"] == "keep it down for 20 s"
    assert cluster.wanted == 4                 # put back although the gate failed


def test_it_uploads_again_until_the_worker_to_take_down_holds_a_copy(clock):
    store = FakeStore(clock, placements=[FakeStore.WITHOUT_WORKER_3, FakeStore.WITHOUT_WORKER_3])
    passed, gate, _, _, out = run_gate(clock, store=store)
    assert passed, out
    assert store.uploads == 3 and gate.report["object"]["uploads"] == 3
    assert store.deleted == ["obj-1", "obj-2", "obj-3"]      # the two misses and the test file


def test_it_gives_up_when_no_upload_lands_on_that_worker(clock):
    store = FakeStore(clock, placements=[FakeStore.WITHOUT_WORKER_3] * 10)
    passed, gate, _, cluster, _ = run_gate(clock, store=store)
    assert not passed and gate.steps[-1]["step"] == "upload a test file"
    assert cluster.killed == [] and cluster.scaled == []


def test_the_workers_are_always_put_back(clock):
    for store in (FakeStore(clock, corrupt=True), FakeStore(clock, heal=False)):
        passed, _, _, cluster, _ = run_gate(clock, store=store)
        assert not passed
        assert cluster.wanted == 4 and cluster.scaled[-1][1] == 4


def test_a_failure_to_put_them_back_is_reported(clock):
    store = FakeStore(clock)
    passed, gate, _, cluster, out = run_gate(clock, store=store, cluster=FakeCluster(clock, store, scale_fails=True))
    assert not passed
    assert "COULD NOT scale the workers back to 4" in out
    assert "kubectl -n object-store scale statefulset worker --replicas=4" in out


def test_the_test_file_is_always_deleted(clock):
    for store in (FakeStore(clock), FakeStore(clock, corrupt=True)):
        run_gate(clock, store=store)
        assert store.deleted == ["obj-1"]


def test_a_byte_that_differs_fails_the_gate(clock):
    passed, gate, _, _, out = run_gate(clock, store=FakeStore(clock, corrupt=True))
    assert not passed
    assert gate.steps[-1] == {**gate.steps[-1], "step": "download while the worker is gone", "ok": False}
    assert "sha256" in gate.report["error"] and "FAILED" in out


def test_a_worker_that_never_comes_back_fails_the_gate(clock):
    store = FakeStore(clock)
    passed, gate, _, cluster, _ = run_gate(clock, store=store, cluster=FakeCluster(clock, store, comes_back=False))
    assert not passed
    assert gate.steps[-1]["step"] == "the worker comes back"
    assert "not within" in gate.report["error"]
    assert cluster.wanted == 4


def test_copies_that_are_not_restored_fail_the_gate(clock):
    passed, gate, _, _, _ = run_gate(clock, store=FakeStore(clock, heal=False))
    assert not passed
    assert gate.steps[-1]["step"] == "both copies restored"


def test_the_wrong_version_fails_before_anything_is_uploaded(clock):
    store = FakeStore(clock, version="41-old0000")
    passed, gate, _, cluster, _ = run_gate(clock, store=store)
    assert not passed
    assert [s["step"] for s in gate.steps] == ["store ready"]
    assert store.data is None and cluster.killed == []


def test_the_drill_fails_for_a_real_reason(clock):
    passed, gate, store, cluster, out = run_gate(clock, drill=True)
    assert not passed
    assert sorted(cluster.killed) == ["worker-1", "worker-2"]        # both copies of chunk 0
    assert cluster.scaled == []                                       # no hold in the drill
    assert gate.steps[-1]["step"] == "download while the worker is gone"
    assert "No good copy of chunk 0" in gate.report["error"]
    assert "DRILL" in out and store.deleted == ["obj-1"]


def test_object_chunks_healthy_needs_every_chunk_of_that_object():
    report = {"chunks": [{"object_id": "a", "status": "healthy"}, {"object_id": "a", "status": "healthy"},
                         {"object_id": "b", "status": "unavailable"}]}
    assert chaos.object_chunks_healthy(report, "a", 2)
    assert not chaos.object_chunks_healthy(report, "a", 3)
    report["chunks"][1]["status"] = "under_replicated"
    assert not chaos.object_chunks_healthy(report, "a", 2)


def test_the_key_is_read_from_the_environment_and_never_printed(monkeypatch, capsys, tmp_path):
    monkeypatch.delenv("OBJSTORE_KEY", raising=False)
    with pytest.raises(SystemExit):
        chaos.main(["--url", "http://store", "--version", VERSION])
    assert "OBJSTORE_KEY" in capsys.readouterr().err

    seen = {}

    class Recorder(chaos.Gate):
        def run(self):
            seen["key"] = self.store.key
            self.say("ran")
            return True

    monkeypatch.setenv("OBJSTORE_KEY", KEY)
    monkeypatch.setattr(chaos, "Gate", Recorder)
    report = tmp_path / "reports" / "chaos.json"
    assert chaos.main(["--url", "http://store", "--version", VERSION, "--report", str(report)]) == 0
    assert seen["key"] == KEY
    assert KEY not in capsys.readouterr().out
    assert KEY not in report.read_text()


def test_the_gate_needs_only_the_standard_library():
    imports = set(re.findall(r"^(?:import|from) (\w+)", read("scripts", "chaos_gate.py"), re.M))
    assert imports <= {"argparse", "hashlib", "json", "os", "subprocess", "sys", "time", "urllib"}


def test_the_kill_is_a_crash_not_a_tidy_stop():
    src = read("scripts", "chaos_gate.py")
    assert '"delete", "pod", name, "--grace-period=1"' in src
    assert "HOLD_SECONDS = 20" in src
    assert '"Cache-Control": "no-cache"' in src       # read from the workers, not the controller's cache


def test_the_script_is_executable():
    assert os.access(os.path.join(ROOT, "scripts", "chaos_gate.py"), os.X_OK)


# --- the playbooks ----------------------------------------------------------

def play(name):
    return yaml.safe_load(read("ansible", name))[0]


def tasks_by_name(p):
    return {t["name"]: t for t in p["tasks"]}


def test_the_gate_playbook_passes_the_key_only_through_the_environment():
    p = play("chaos-gate.yml")
    run = next(t for t in p["tasks"] if "ansible.builtin.command" in t)
    assert "OBJSTORE_KEY" in run["environment"]
    assert "api_keys" not in json.dumps(run["ansible.builtin.command"])
    assert "--drill" in json.dumps(run["ansible.builtin.command"])
    assert p["vars"]["chaos_drill"] is False


def test_the_hold_stays_under_the_repair_grace():
    hold = play("chaos-gate.yml")["vars"]["chaos_hold"]
    grace = yaml.safe_load(read("k8s", "config.yaml"))["data"]["AUTO_REPAIR_GRACE"]
    assert hold == 20 and hold < int(grace)
    assert "'--hold', chaos_hold | string" in read("ansible", "chaos-gate.yml")


def test_both_playbooks_put_every_worker_back():
    for name, prefix in (("chaos-gate.yml", "chaos"), ("rollback.yml", "rollback")):
        p = play(name)
        scale = next(t for t in p["tasks"] if "kubernetes.core.k8s_scale" in t)["kubernetes.core.k8s_scale"]
        assert scale["kind"] == "StatefulSet" and scale["name"] == "worker"
        assert scale["replicas"] == "{{ %s_workers | int }}" % prefix
        assert "k8s/worker.yaml" in p["vars"][f"{prefix}_workers"]


def test_the_gate_playbook_marks_the_result_then_fails():
    names = [t["name"] for t in play("chaos-gate.yml")["tasks"]]
    assert names.index("Mark the result in Kibana") < names.index("Stop if it failed (Jenkins then rolls back)")


def test_the_rollback_uses_rollout_undo_on_what_runs_the_failed_version():
    p = play("rollback.yml")
    text = read("ansible", "rollback.yml")
    undo = next(t for t in p["tasks"] if t["name"].startswith("Undo the rollout"))
    assert undo["ansible.builtin.command"]["argv"][3:5] == ["rollout", "undo"]
    assert undo["loop"] == "{{ rollback_workloads | default([]) }}"
    assert "== rollback_bad_tag" in text
    assert "kind: \"{{ item }}\"" in text and "[Deployment, StatefulSet]" in text


def test_the_rollback_waits_checks_and_marks():
    names = [t["name"] for t in play("rollback.yml")["tasks"]]
    order = ["Check there is a version to go back to", "Wait until each one has rolled back",
             "Check that the old version answers, with all its workers", "Record what runs now",
             "Mark the rollback in Kibana"]
    assert [n for n in names if n in order] == order
    verify = tasks_by_name(play("rollback.yml"))["Check that the old version answers, with all its workers"]
    assert verify["ansible.builtin.include_role"] == {"name": "object_store", "tasks_from": "verify.yml"}


def test_the_rollback_waits_for_the_killed_workers_before_undoing():
    # changing a StatefulSet while a worker the gate killed is being recreated
    # makes it loop at the old revision: wait first, bounded, then go on anyway
    p = play("rollback.yml")
    names = [t["name"] for t in p["tasks"]]
    settle = next(t for t in p["tasks"] if t["name"].startswith("Wait until every worker is back and ready"))
    undo = next(n for n in names if n.startswith("Undo the rollout"))
    assert names.index(settle["name"]) < names.index(undo)
    assert settle["kubernetes.core.k8s_info"]["kind"] == "Pod"
    assert settle["kubernetes.core.k8s_info"]["label_selectors"] == ["app.kubernetes.io/name=worker"]
    assert all("rollback_workers | int" in u for u in settle["until"])
    assert "deletionTimestamp" in settle["vars"]["rollback_ready"]
    assert settle["delay"] == 5 and "rollback_settle_timeout" in settle["retries"]
    assert settle["ignore_errors"] is True and settle["register"] == "rollback_worker_pods"
    assert int(p["vars"]["rollback_settle_timeout"]) < int(p["vars"]["rollback_timeout"])


def test_deploy_and_rollback_check_the_same_way():
    main = yaml.safe_load(read("ansible", "roles", "object_store", "tasks", "main.yml"))
    assert any(t.get("ansible.builtin.include_tasks") == "verify.yml" for t in main)
    verify = [t["name"] for t in yaml.safe_load(read("ansible", "roles", "object_store", "tasks", "verify.yml"))]
    assert "Check that all the workers are alive and run the new version" in verify


def test_every_deploy_is_marked():
    post = play("deploy.yml")["post_tasks"]
    assert post[0]["ansible.builtin.include_role"]["name"] == "deploy_marker"


# --- the markers ---------------------------------------------------------------

MARKER = yaml.safe_load(read("ansible", "roles", "deploy_marker", "tasks", "main.yml"))
MARKER_DEFAULTS = yaml.safe_load(read("ansible", "roles", "deploy_marker", "defaults", "main.yml"))


def test_markers_are_written_by_logstashs_own_user():
    assert MARKER_DEFAULTS["deploy_marker_user"] == "logstash_writer"
    assert MARKER_DEFAULTS["deploy_marker_password"] == "{{ elk_logstash_writer_password }}"
    assert MARKER_DEFAULTS["deploy_marker_index_prefix"] == "objstore-logs-"


def test_a_marker_never_fails_a_deploy():
    post = next(t for t in MARKER if "ansible.builtin.uri" in t)
    assert post["failed_when"] is False
    assert "password" not in json.dumps(post["ansible.builtin.uri"].get("body", {}))


def test_markers_look_like_the_services_log_lines():
    body = next(t for t in MARKER if "ansible.builtin.uri" in t)["ansible.builtin.uri"]["body"]
    assert {"@timestamp", "message", "app"} <= set(body)
    assert body["app"]["service"] == "pipeline"
    template = json.loads(read("elk", "elasticsearch", "index-template.json"))
    mapped = template["template"]["mappings"]["properties"]["app"]["properties"]
    assert set(body["app"]) <= set(mapped), set(body["app"]) - set(mapped)


def test_the_time_charts_show_the_markers():
    objects = [json.loads(line) for line in read("elk", "kibana", "dashboards.ndjson").splitlines()]
    charts = {o["id"]: o for o in objects if o["type"] == "lens"
              and o["attributes"]["visualizationType"] == "lnsXY"}
    marked = {i for i, o in charts.items()
              if any(layer["layerType"] == "annotations" for layer in o["attributes"]["state"]["visualization"]["layers"])}
    assert {"objstore-latency-p95", "objstore-versions", "objstore-worker-events"} <= marked
    for i in marked:
        names = [r["name"] for r in charts[i]["references"]]
        assert "xy-visualization-layer-markers" in names
        queries = json.dumps(charts[i]["attributes"]["state"]["visualization"]["layers"])
        for event in ("deploy.done", "chaos.passed", "chaos.failed", "deploy.rolled_back"):
            assert event in queries


# --- Jenkins ---------------------------------------------------------------------

JENKINSFILE = read("Jenkinsfile")


def stage_body(name):
    start = JENKINSFILE.index(f"stage('{name}')")
    following = JENKINSFILE.find("\n        stage('", start + 1)
    return JENKINSFILE[start:following if following > 0 else len(JENKINSFILE)]


def test_the_chaos_gate_runs_after_the_deploy():
    assert JENKINSFILE.index("stage('Deploy')") < JENKINSFILE.index("stage('Chaos gate')")


def test_a_failed_gate_rolls_back():
    body = stage_body("Chaos gate")
    assert "ansible-playbook chaos-gate.yml" in body
    failure = body[body.index("failure {"):]
    assert "ansible-playbook rollback.yml" in failure


def test_the_drill_is_off_unless_asked_for():
    assert re.search(r"booleanParam\(name: 'ROLLBACK_DRILL', defaultValue: false", JENKINSFILE)
    assert 'chaos_drill="$CHAOS_DRILL"' in stage_body("Chaos gate")


def test_a_failed_deploy_is_marked_as_a_rollback():
    assert '-e rolled_back_from="$IMAGE_TAG"' in stage_body("Deploy")
