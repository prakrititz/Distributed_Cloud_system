"""The load tests (loadtest/, scripts/load-test.sh), checked as files: no
cluster, no k6 needed.

The decisions they keep:
- k6 runs pinned, in a container
- the web test holds a fixed request rate, so more pods mean less CPU each
- the rollout test allows no failed request and checks every byte, read
  from the workers (not the controller's cache)
- the API key never appears on a command line or in the output
"""
import os
import re
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


SCRIPT = read("scripts", "load-test.sh")
WEB = read("loadtest", "web.js")
DOWNLOADS = read("loadtest", "downloads.js")


def test_k6_is_pinned():
    assert re.search(r"^K6_IMAGE=grafana/k6:\d+\.\d+\.\d+$", SCRIPT, re.M)


def test_the_script_is_executable():
    assert os.access(os.path.join(ROOT, "scripts", "load-test.sh"), os.X_OK)


@pytest.mark.skipif(sys.platform == "win32" or not shutil.which("bash"), reason="needs bash")
def test_the_script_is_valid_bash():
    r = subprocess.run(["bash", "-n", os.path.join(ROOT, "scripts", "load-test.sh")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_the_web_load_is_a_fixed_rate():
    assert "executor: 'ramping-arrival-rate'" in WEB
    assert "http_req_failed: ['rate<0.01']" in WEB


def test_the_rollout_allows_no_failure_and_checks_every_byte():
    assert "executor: 'constant-arrival-rate'" in DOWNLOADS
    assert "http_req_failed: ['rate==0']" in DOWNLOADS
    assert "checks: ['rate==1']" in DOWNLOADS
    assert "crypto.sha256(r.body, 'hex') === obj.checksum" in DOWNLOADS
    assert "r.body.byteLength === obj.size" in DOWNLOADS


def test_the_rollout_reads_from_the_workers_and_cleans_up():
    assert "'Cache-Control': 'no-cache'" in DOWNLOADS
    assert "export function teardown" in DOWNLOADS and "http.del(" in DOWNLOADS


def test_the_rollout_stays_under_the_rate_limit():
    rate = int(re.search(r"__ENV\.RATE \|\| '(\d+)'", DOWNLOADS).group(1))
    rate_per_client = int(re.search(r'_int_setting\("RATE_PER_CLIENT", (\d+)', read("config.py")).group(1))
    assert rate < rate_per_client


def test_the_rollout_replaces_web_and_every_worker():
    assert "rollout restart deployment/web statefulset/worker" in SCRIPT
    assert "rollout status deployment/web" in SCRIPT and "rollout status statefulset/worker" in SCRIPT


def test_the_key_is_passed_by_name_and_never_printed():
    # "-e OBJSTORE_KEY" takes the value from the environment; "-e OBJSTORE_KEY=..."
    # would put it on the command line, visible to ps
    assert re.search(r"-e OBJSTORE_KEY(\s|\\)", SCRIPT)
    assert not re.search(r"OBJSTORE_KEY=\$", SCRIPT.replace("OBJSTORE_KEY=$(kubectl", ""))
    assert not re.search(r"echo[^\n]*OBJSTORE_KEY", SCRIPT)
    assert "set -x" not in SCRIPT


def test_reports_stay_out_of_git():
    assert "reports/" in read(".gitignore").split()
    assert 'REPORTS=$ROOT/reports' in SCRIPT
