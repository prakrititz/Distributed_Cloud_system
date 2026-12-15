"""The Jenkins pipeline (Jenkinsfile) and what it uses (.gitleaks.toml,
scripts/ci-test.sh), checked as files: no Jenkins needed.

The rules it must keep:
- the gates run before anything is built, pushed or deployed, in this order
- every tool is a container pinned to a version (a build is repeatable)
- secrets never reach the log or Jenkins' home; Groovy never interpolates them
- the push sends exactly the images that were scanned
- a failed deploy rolls back to the version that ran before
- the secret scan allows only the documented example keys
"""
import os
import re
import shutil
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

STAGES = [
    "Checkout",
    "Secret scan",
    "Static checks",
    "Python security (bandit)",
    "Dockerfiles (hadolint)",
    "Ansible (ansible-lint)",
    "Dependencies (pip-audit)",
    "Unit tests",
    "Cluster tests",
    "Build images",
    "Image scan (Trivy)",
    "Push",
    "Deploy",
    "Chaos gate",
]


def read(name):
    with open(os.path.join(ROOT, name), encoding="utf-8") as f:
        return f.read()


JENKINSFILE = read("Jenkinsfile")


def stage(name):
    """The text of one stage, up to the next stage (or the end)."""
    start = JENKINSFILE.index(f"stage('{name}')")
    following = [JENKINSFILE.find(f"stage('{s}')", start + 1) for s in STAGES]
    end = min([i for i in following if i > start] or [len(JENKINSFILE)])
    return JENKINSFILE[start:end]


def shell_blocks():
    """Every sh '''...''' script, as the shell will get it."""
    return [b.replace("\\\\", "\\") for b in re.findall(r"sh\s+'''(.*?)'''", JENKINSFILE, re.S)]


# --- shape ------------------------------------------------------------------

def test_the_stages_run_in_this_order():
    found = re.findall(r"stage\('([^']+)'\)", JENKINSFILE)
    assert found == STAGES


def test_a_push_to_github_starts_a_build():
    assert re.search(r"triggers\s*{\s*githubPush\(\)\s*}", JENKINSFILE)


def test_one_build_at_a_time_and_a_time_limit():
    assert "disableConcurrentBuilds()" in JENKINSFILE
    assert re.search(r"timeout\(time: \d+, unit: 'MINUTES'\)", JENKINSFILE)


def test_every_tool_image_is_pinned():
    images = dict(re.findall(r"(\w+_IMAGE)\s*=\s*'([^']+)'", JENKINSFILE))
    assert set(images) == {"PY_IMAGE", "LINT_IMAGE", "GITLEAKS_IMAGE", "HADOLINT_IMAGE", "TRIVY_IMAGE"}
    for name, ref in images.items():
        assert ":" in ref and not ref.endswith(":latest"), (name, ref)
    for name in ("BANDIT_VERSION", "PIP_AUDIT_VERSION", "ANSIBLE_LINT_VERSION"):
        assert re.search(rf"{name}\s*=\s*'\d+(\.\d+)+'", JENKINSFILE), name
    # the python the tests run on is the python of the images
    assert "PY_IMAGE       = 'python:3.11-slim'" in JENKINSFILE
    assert re.search(r"^FROM python:3\.11-slim", read("Dockerfile.controller"), re.M)


@pytest.mark.skipif(sys.platform == "win32" or not shutil.which("bash"), reason="needs bash")
@pytest.mark.parametrize("index", range(len(shell_blocks())))
def test_every_shell_step_is_valid_bash(index):
    r = subprocess.run(["bash", "-n"], input=shell_blocks()[index], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


# --- secrets ----------------------------------------------------------------

def test_groovy_never_interpolates_into_a_shell_step():
    # sh "..." or sh """...""" would put values into the script text (and the
    # log) before the shell runs; single quotes leave that to the shell
    assert not re.search(r'^\s*sh\s+"', JENKINSFILE, re.M)
    assert re.search(r"^\s*sh\s+'", JENKINSFILE, re.M)
    assert not re.search(r"\$\{(DOCKERHUB_TOKEN|DOCKERHUB_USER|VAULT_PASS)\}", JENKINSFILE)


def test_docker_hub_login_is_kept_out_of_the_log_and_jenkins_home():
    push = stage("Push")
    # read from HashiCorp Vault with Jenkins' own login, not kept in Jenkins
    assert "withVault(configuration: [vaultUrl: 'http://127.0.0.1:8200'" in push
    assert "vaultCredentialId: 'vault-approle-jenkins'" in push
    assert "failIfNotFound: true" in push
    assert "path: 'secret/object-store/dockerhub', engineVersion: 2" in push
    assert "[envVar: 'DOCKERHUB_USER', vaultKey: 'username']" in push
    assert "[envVar: 'DOCKERHUB_TOKEN', vaultKey: 'token']" in push
    assert "dockerhub-creds" not in JENKINSFILE
    assert "--password-stdin" in push and not re.search(r"docker login[^\n]*\s-p\s", push)
    assert 'DOCKER_CONFIG="$WORKSPACE@tmp/docker"' in push
    assert re.search(r"trap '.*docker logout.*rm -rf \"\$DOCKER_CONFIG\"' EXIT", push)


def test_the_vault_password_is_a_file_credential():
    for name in ("Deploy", "Chaos gate"):     # each runs a playbook, and one more to roll back
        body = stage(name)
        assert body.count("file(credentialsId: 'ansible-vault-pass', variable: 'VAULT_PASS')") == 2, name
        assert '--vault-password-file "$VAULT_PASS"' in body, name


# --- the gates --------------------------------------------------------------

def test_the_secret_scan_covers_every_commit_with_our_config():
    scan = stage("Secret scan")
    assert re.search(r'"\$GITLEAKS_IMAGE"\s*\\?\s*\n?\s*git /repo', scan)
    assert "--config /repo/.gitleaks.toml" in scan and "--redact" in scan


def test_bandit_fails_on_medium_and_high():
    assert re.search(r"bandit -r \. -x [^\n]*-ll", stage("Python security (bandit)"))


def test_hadolint_fails_on_warnings_for_every_dockerfile():
    lint = stage("Dockerfiles (hadolint)")
    assert "--failure-threshold warning" in lint
    for image in ("controller", "worker", "client", "web", "scanner"):
        assert f"Dockerfile.{image}" in lint


def test_pip_audit_covers_every_requirements_file():
    audit = stage("Dependencies (pip-audit)")
    assert audit.count("-r requirements.txt -r dashboard/requirements.txt -r scanner/requirements.txt") == 2


def test_the_tests_run_in_two_groups_with_junit_reports():
    assert "scripts/ci-test.sh \"not cluster\" reports/junit-unit.xml" in stage("Unit tests")
    assert "scripts/ci-test.sh \"cluster\" reports/junit-cluster.xml" in stage("Cluster tests")
    assert "junit allowEmptyResults: true, testResults: 'reports/junit-*.xml'" in JENKINSFILE


def test_trivy_fails_on_fixable_critical_vulnerabilities_in_every_image():
    scan = stage("Image scan (Trivy)")
    assert "--severity CRITICAL --exit-code 1" in scan
    assert "--ignore-unfixed" in scan
    assert "for image in controller worker client web scanner" in scan


def test_build_uses_fresh_bases_and_push_sends_what_was_scanned():
    assert "PULL_BASE=1 scripts/build-images.sh" in stage("Build images")
    assert "scripts/build-images.sh --push-only" in stage("Push")
    assert "IMAGE_TAG=$IMAGE_TAG" in stage("Build images")     # the tag Jenkins expects was built


# --- deploying --------------------------------------------------------------

def test_deploy_runs_the_ansible_playbook_with_this_builds_tag():
    deploy = stage("Deploy")
    assert 'ansible-playbook deploy.yml -e image_tag="$IMAGE_TAG"' in deploy


def test_a_failed_deploy_rolls_back_to_the_version_before():
    deploy = stage("Deploy")
    # a stale file from an earlier build must never be used
    assert deploy.index("rm -f .deploy/rollback-tag") < deploy.index('-e image_tag="$IMAGE_TAG"')
    failure = deploy[deploy.index("failure {"):]
    assert "cat .deploy/rollback-tag" in failure
    assert 'ansible-playbook deploy.yml -e image_tag="$previous"' in failure
    assert '"$previous" != "$IMAGE_TAG"' in failure


def test_reports_are_archived_and_ignored_by_git():
    assert "archiveArtifacts" in JENKINSFILE and "reports/**" in JENKINSFILE
    assert "reports/" in read(".gitignore").split()


# --- .gitleaks.toml ---------------------------------------------------------

def test_the_secret_scan_allows_only_the_documented_example_keys():
    tomllib = pytest.importorskip("tomllib")
    config = tomllib.loads(read(".gitleaks.toml"))
    assert config["extend"]["useDefault"] is True
    allowlists = config["allowlists"]
    for allow in allowlists:
        assert allow["regexTarget"] == "secret"
        for key in ("paths", "commits", "stopwords"):
            assert key not in allow, f"allowlist must not skip whole {key}"
    patterns = [p for allow in allowlists for p in allow["regexes"]]
    assert len(patterns) == 2

    def allowed(secret):
        return any(re.search(p, secret) for p in patterns)
    for documented in ("client1-dev-key", "client2-dev-key", "admin-dev-key",      # the Compose examples
                       "elastic:$$ELASTIC_PASSWORD", "user:${TOKEN}", "elastic:$PW"):  # a variable, not a value
        assert allowed(documented), documented
    for real in ("sk_9fQ2xL7pW3mZ8vR1tY6uE4oI0aS5dF", "client1-dev-key-and-more", "x-client1-dev-key", "admin",
                 "elastic:hunter2hunter2", "elastic:$weakpassword", "user:${TOKEN}extra"):
        assert not allowed(real), real


# --- scripts/ci-test.sh -----------------------------------------------------

def test_ci_test_script_runs_as_the_caller_and_writes_only_the_report():
    text = read("scripts/ci-test.sh")
    assert os.access(os.path.join(ROOT, "scripts", "ci-test.sh"), os.X_OK)
    assert '-u "$(id -u):$(id -g)"' in text
    assert "--exclude=./.git" in text and "cd /tmp/work" in text      # tests run on a copy
    assert '--junitxml="/src/$2"' in text
    assert "*..*" in text                                               # the report stays in the folder
