"""Logs and versions: what the ELK stack and the deployment rely on.

- every log record is one JSON line (LOG_FORMAT=json) with the fields Kibana
  charts, or the familiar "[upload] ..." text line
- every request is logged with its route, status and time; health checks and
  heartbeats only at DEBUG
- security events (a wrong key, ...) are marked, and a key is never logged
- workers going down and coming back are events
- GET /version on the controller and the workers, and each worker's version
  in the controller's worker list
- in the image the controller runs under gunicorn and stops gracefully, and so
  does a worker
"""
import json
import logging
import os
import runpy
import signal
import subprocess
import sys
import time
import uuid

import pytest
import requests

from controller.access import KeyRing, RateLimiter
from helpers import log as objlog
from tests.cluster import REPO_ROOT, free_port, wait_until
from tests.util import TIMEOUT, upload_ok


def make_record(event="upload.done", message="'a.txt': 5 bytes", level=logging.INFO, exc_info=None, **fields):
    logger = logging.getLogger(objlog.LOGGER_NAME)
    return logger.makeRecord(logger.name, level, __file__, 1, message, (), exc_info,
                             extra={"event": event, "fields": fields})


@pytest.fixture
def as_controller():
    """The logging context of the controller, put back as it was afterwards
    (other tests import the worker's module, which sets its own)."""
    saved = dict(objlog._context)
    objlog._context.update(service="controller", node=None, prefix=None)
    yield
    objlog._context.clear()
    objlog._context.update(saved)


def events(caplog, name):
    return [r for r in caplog.records if getattr(r, "event", None) == name]


# ---------------------------------------------------------------------------
# the two formats
# ---------------------------------------------------------------------------
class TestFormats:
    def test_a_json_line_has_the_core_fields_and_the_events_own(self, as_controller):
        line = objlog.JsonFormatter().format(make_record(object_id="o1", bytes=5, client="alice"))
        entry = json.loads(line)
        assert entry["service"] == "controller"
        assert entry["event"] == "upload.done"
        assert entry["level"] == "info"
        assert entry["message"] == "'a.txt': 5 bytes"
        assert entry["version"]
        assert entry["@timestamp"].endswith("Z") and "T" in entry["@timestamp"]
        assert (entry["object_id"], entry["bytes"], entry["client"]) == ("o1", 5, "alice")
        assert "\n" not in line                                   # one event, one line

    def test_fields_that_are_none_are_left_out_and_cannot_overwrite_the_core_ones(self, as_controller):
        entry = json.loads(objlog.JsonFormatter().format(make_record(client=None, service="evil")))
        assert "client" not in entry
        assert entry["service"] == "controller"

    def test_an_exception_goes_into_the_error_field(self, as_controller):
        try:
            raise ValueError("boom")
        except ValueError:
            record = make_record(event="http.error", level=logging.ERROR, exc_info=sys.exc_info())
        entry = json.loads(objlog.JsonFormatter().format(record))
        assert "ValueError: boom" in entry["error"]

    def test_values_json_cannot_hold_are_written_as_text(self, as_controller):
        entry = json.loads(objlog.JsonFormatter().format(make_record(workers={"worker1"}, path=object())))
        assert entry["workers"] == "{'worker1'}"

    def test_text_looks_like_the_lines_the_project_always_printed(self, as_controller):
        assert objlog.TextFormatter().format(make_record()) == "[upload] 'a.txt': 5 bytes"

    def test_a_worker_writes_its_id_in_front(self):
        saved = dict(objlog._context)
        try:
            objlog._context.update(service="worker", node="worker2", prefix="worker2")
            assert objlog.TextFormatter().format(make_record(event="chunk.stored", message="stored x")) \
                == "[worker2] stored x"
            assert json.loads(objlog.JsonFormatter().format(make_record()))["node"] == "worker2"
        finally:
            objlog._context.update(saved)

    def test_a_librarys_record_is_named_after_its_logger(self, as_controller):
        record = logging.getLogger("waitress").makeRecord("waitress", logging.WARNING, __file__, 1, "x", (), None)
        assert json.loads(objlog.JsonFormatter().format(record))["event"] == "waitress"

    def test_log_format_chooses_the_formatter(self, monkeypatch):
        monkeypatch.setenv("LOG_FORMAT", "json")
        assert isinstance(objlog.formatter_from_env(), objlog.JsonFormatter)
        monkeypatch.setenv("LOG_FORMAT", "text")
        assert isinstance(objlog.formatter_from_env(), objlog.TextFormatter)
        monkeypatch.delenv("LOG_FORMAT")
        assert isinstance(objlog.formatter_from_env(), objlog.TextFormatter)

    def test_configuring_twice_leaves_one_handler(self):
        saved = dict(objlog._context)
        try:
            objlog.configure("controller")
            objlog.configure("controller")
            ours = [h for h in logging.getLogger().handlers if getattr(h, "_objstore", False)]
            assert len(ours) == 1
        finally:
            objlog._context.update(saved)

    def test_a_security_event_is_marked(self, caplog):
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            objlog.security_event("auth.failed", "wrong key", remote_addr="10.0.0.1")
        (record,) = events(caplog, "auth.failed")
        assert record.fields["security"] is True and record.levelno == logging.WARNING


# ---------------------------------------------------------------------------
# events from the distributor
# ---------------------------------------------------------------------------
class TestDistributorEvents:
    def test_a_worker_going_down_and_coming_back_is_logged_once_each(self, make_distributor, caplog):
        d, nodes = make_distributor(3)
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            d.auto_repair_check(1000)                    # everyone up: nothing
            d._mark_down("N1")
            d.auto_repair_check(1000)
            d.auto_repair_check(1000)                    # still down: not logged again
            d.record_heartbeat("N1", 10 ** 9, 0, 10 ** 9, 0)
            d.auto_repair_check(1000)
        assert [r.fields["worker"] for r in events(caplog, "worker.down")] == ["N1"]
        assert [r.fields["worker"] for r in events(caplog, "worker.up")] == ["N1"]

    def test_an_upload_logs_where_every_chunk_went_and_a_summary(self, make_distributor, caplog):
        d, _ = make_distributor(4, chunk_size=100)
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            oid = d.upload("a.bin", b"x" * 250, client_id="alice")
        chunks = events(caplog, "upload.chunk_stored")
        assert sorted(r.fields["index"] for r in chunks) == [0, 1, 2]
        assert all(len(r.fields["workers"]) == 2 for r in chunks)
        (done,) = events(caplog, "upload.done")
        assert (done.fields["object_id"], done.fields["bytes"], done.fields["chunks"], done.fields["client"]) \
            == (oid, 250, 3, "alice")
        assert done.fields["duration_ms"] >= 0

    def test_a_corrupt_copy_is_a_security_event(self, make_distributor, caplog):
        d, nodes = make_distributor(4, chunk_size=100)
        oid = d.upload("a.bin", b"x" * 50)
        info = d.get_object(oid).chunks[0]
        holder = next(n for n in nodes if n.node_id == info.replicas[0])
        holder.damage(info.chunk_id)
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            assert d._fetch_chunk(info, use_cache=False) == b"x" * 50     # the good copy
        corrupt = events(caplog, "chunk.corrupt")
        assert corrupt and corrupt[0].fields["security"] is True and corrupt[0].fields["worker"] == holder.node_id


# ---------------------------------------------------------------------------
# the real API: access log, security events, versions
# ---------------------------------------------------------------------------
KEYS = {"alice": "alice-key-0001", "admin": "admin-key-0003"}


class TestApi:
    def test_every_request_is_logged_with_its_route_status_and_time(self, cluster, caplog):
        missing = str(uuid.uuid4())
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            r = requests.get(f"{cluster.api}/objects/{missing}/metadata", timeout=TIMEOUT)
        assert r.status_code == 404
        assert wait_until(lambda: any(rec.fields["path"].endswith(missing + "/metadata")
                                      for rec in events(caplog, "http.request")), 5)
        rec = next(rec for rec in events(caplog, "http.request") if rec.fields["path"].endswith("/metadata"))
        assert rec.fields["route"] == "/api/v1/objects/<object_id>/metadata"
        assert rec.fields["status"] == 404 and rec.fields["method"] == "GET"
        assert rec.fields["duration_ms"] >= 0
        assert rec.levelno == logging.WARNING                    # 4xx: a warning, 5xx: an error

    def test_a_download_is_logged_once_it_has_been_sent(self, cluster, caplog):
        oid = upload_ok(cluster, "a.bin", b"y" * 3000)["object_id"]
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            r = requests.get(f"{cluster.api}/objects/{oid}", timeout=TIMEOUT)
            assert r.content == b"y" * 3000
            assert wait_until(lambda: any(rec.fields["path"] == f"/api/v1/objects/{oid}"
                                          for rec in events(caplog, "http.request")), 5)
        rec = next(rec for rec in events(caplog, "http.request") if rec.fields["path"] == f"/api/v1/objects/{oid}")
        assert rec.fields["status"] == 200 and rec.fields["bytes_out"] == 3000

    def test_health_checks_and_heartbeats_are_not_logged_at_info(self, cluster, caplog):
        with caplog.at_level(logging.INFO, logger=objlog.LOGGER_NAME):
            requests.get(f"{cluster.root}/health", timeout=TIMEOUT)
            time.sleep(1.2)                                     # a few heartbeats arrive meanwhile
        paths = {rec.fields["path"] for rec in events(caplog, "http.request")}
        assert "/health" not in paths and "/internal/workers/heartbeat" not in paths

    def test_a_wrong_key_is_a_security_event_and_no_key_is_ever_logged(self, cluster, caplog, monkeypatch):
        monkeypatch.setattr(cluster.app_module, "keyring", KeyRing(KEYS, ["admin"]))
        monkeypatch.setattr(cluster.app_module, "rate_limiter", RateLimiter(0, 1))
        secret = "guess-" + uuid.uuid4().hex
        with caplog.at_level(logging.DEBUG, logger=objlog.LOGGER_NAME):
            r = requests.get(f"{cluster.api}/objects", headers={"Authorization": f"Bearer {secret}"},
                             timeout=TIMEOUT)
            ok = requests.get(f"{cluster.api}/objects", headers={"Authorization": f"Bearer {KEYS['alice']}"},
                              timeout=TIMEOUT)
            forbidden = requests.get(f"{cluster.api}/nodes", headers={"Authorization": f"Bearer {KEYS['alice']}"},
                                     timeout=TIMEOUT)
            assert wait_until(lambda: len(events(caplog, "http.request")) >= 3, 5)
        assert (r.status_code, ok.status_code, forbidden.status_code) == (401, 200, 403)
        (failed,) = events(caplog, "auth.failed")
        assert failed.fields["security"] is True and failed.fields["reason"] == "wrong key"
        assert events(caplog, "access.forbidden")[0].fields["client"] == "alice"
        assert any(rec.fields.get("client") == "alice" for rec in events(caplog, "http.request"))
        # whatever is written, in either format, contains no key
        for fmt in (objlog.JsonFormatter(), objlog.TextFormatter()):
            written = "\n".join(fmt.format(rec) for rec in caplog.records)
            assert secret not in written and KEYS["alice"] not in written

    def test_the_controller_says_which_version_it_runs(self, cluster):
        r = requests.get(f"{cluster.root}/version", timeout=TIMEOUT)
        assert r.status_code == 200
        assert r.json()["service"] == "controller"
        assert {"version", "commit", "build", "built_at"} <= set(r.json())

    def test_every_worker_says_its_version_and_the_controller_lists_them(self, cluster):
        node = cluster.node_url("worker1")
        assert requests.get(f"{node}/version", timeout=TIMEOUT).json()["node_id"] == "worker1"
        nodes = requests.get(f"{cluster.api}/nodes", timeout=TIMEOUT).json()
        assert nodes and all(n["version"] == "dev" for n in nodes if n["alive"])


class TestVersion:
    def test_dev_when_not_built_by_the_pipeline(self, monkeypatch):
        import importlib
        from helpers import version
        for name in ("APP_VERSION", "GIT_COMMIT", "BUILD_NUMBER", "BUILD_DATE"):
            monkeypatch.delenv(name, raising=False)
        info = importlib.reload(version).info("worker")
        assert info == {"service": "worker", "version": "dev", "commit": "unknown", "build": None, "built_at": None}

    def test_the_build_arguments_are_shown(self, monkeypatch):
        import importlib
        from helpers import version
        monkeypatch.setenv("APP_VERSION", "42-abc1234")
        monkeypatch.setenv("GIT_COMMIT", "abc1234")
        monkeypatch.setenv("BUILD_NUMBER", "42")
        try:
            info = importlib.reload(version).info("controller")
            assert (info["version"], info["commit"], info["build"]) == ("42-abc1234", "abc1234", "42")
        finally:
            monkeypatch.undo()
            importlib.reload(version)


# ---------------------------------------------------------------------------
# gunicorn (the controller in its image) and the worker: graceful stop
# ---------------------------------------------------------------------------
class TestGunicornSettings:
    def test_one_process_many_threads_and_room_for_every_transfer(self, monkeypatch):
        monkeypatch.setattr(sys, "path", list(sys.path))
        monkeypatch.setenv("SERVICE_NAME", os.environ.get("SERVICE_NAME", "objstore"))
        settings = runpy.run_path(os.path.join(REPO_ROOT, "gunicorn.conf.py"))
        from config import MAX_TRANSFERS
        assert settings["workers"] == 1                      # one controller, its state is in memory
        assert settings["worker_class"] == "gthread"         # streams request bodies
        assert settings["threads"] > MAX_TRANSFERS           # room for heartbeats while transfers run
        assert settings["graceful_timeout"] > 0


def json_lines(text):
    """The JSON lines of a program's output (and nothing else may be there)."""
    lines = [line for line in text.splitlines() if line.strip()]
    return [json.loads(line) for line in lines]


def run_until_stopped(cmd, env, ready_url, timeout=30):
    """Start a server, wait until ready_url answers, GET it, send SIGTERM and
    return (exit code, output)."""
    proc = subprocess.Popen(cmd, cwd=REPO_ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True)
    try:
        def up():
            try:
                return requests.get(ready_url, timeout=1).status_code == 200
            except requests.RequestException:
                return False
        assert wait_until(up, timeout), "the server did not come up"
        proc.send_signal(signal.SIGTERM)
        out, _ = proc.communicate(timeout=timeout)
        return proc.returncode, out
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()


def clean_env(**extra):
    env = {k: v for k, v in os.environ.items()
           if k not in ("WORKERS", "API_KEYS", "NODE_ID", "PORT", "HOST", "DATA_DIR", "ADVERTISE_URL")}
    return {**env, "PYTHONDONTWRITEBYTECODE": "1", "LOG_FORMAT": "json", **extra}


@pytest.mark.cluster
@pytest.mark.skipif(sys.platform == "win32", reason="gunicorn does not run on Windows")
def test_the_controller_under_gunicorn_logs_json_and_stops_gracefully():
    pytest.importorskip("gunicorn")
    port = free_port()
    code, out = run_until_stopped(
        [sys.executable, "-m", "gunicorn", "-c", "gunicorn.conf.py", "app:app"],
        clean_env(HOST="127.0.0.1", PORT=str(port), METADATA_PATH="", AUTO_REPAIR_GRACE="0"),
        f"http://127.0.0.1:{port}/version")
    assert code == 0, out
    entries = json_lines(out)                    # every line is JSON, gunicorn's own included
    names = [e["event"] for e in entries]
    assert "service.start" in names and "service.stop" in names
    start = next(e for e in entries if e["event"] == "service.start")
    assert start["service"] == "controller" and start["server"] == "gunicorn"
    assert any(e["event"] == "http.request" and e["path"] == "/version" for e in entries)


@pytest.mark.cluster
@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is not how Windows stops a process")
def test_a_worker_stops_gracefully_on_sigterm(tmp_path):
    port = free_port()
    code, out = run_until_stopped(
        [sys.executable, "-m", "nodes.node_server"],
        clean_env(NODE_ID="worker7", HOST="127.0.0.1", PORT=str(port), DATA_DIR=str(tmp_path / "w"),
                  CONTROLLER_URL=f"http://127.0.0.1:{free_port()}"),           # no controller: it keeps trying
        f"http://127.0.0.1:{port}/internal/health")
    assert code == 0, out
    entries = json_lines(out)
    assert all(e["service"] == "worker" and e["node"] == "worker7" for e in entries)
    assert [e["event"] for e in entries if e["event"].startswith("service.")] == ["service.start", "service.stop"]
