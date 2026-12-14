"""The Ansible playbooks and roles (ansible/), checked as files: no cluster,
no Ansible needed.

They encode decisions that are easy to undo by accident:
- nothing that carries the cluster credentials is ever printed (no_log)
- what needs sudo is tagged "sudo", so the rest runs without a password
- kubectl is checked against its published checksum
"""
import os
import re

import pytest

yaml = pytest.importorskip("yaml")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ANSIBLE = os.path.join(ROOT, "ansible")
ROLES = os.path.join(ANSIBLE, "roles")


def read(*parts):
    with open(os.path.join(ANSIBLE, *parts), encoding="utf-8") as f:
        return f.read()


def load(*parts):
    return yaml.safe_load(read(*parts))


def yaml_files():
    for folder, _, names in os.walk(ANSIBLE):
        for name in names:
            path = os.path.join(folder, name)
            if name.endswith((".yml", ".yaml")):
                yield os.path.relpath(path, ANSIBLE)


def tasks(role):
    return load("roles", role, "tasks", "main.yml")


def all_tasks():
    """Every task of every role, blocks opened up, with its role."""
    def walk(items, role):
        for t in items or []:
            yield role, t
            yield from walk(t.get("block"), role)
    for role in sorted(os.listdir(ROLES)):
        yield from walk(tasks(role), role)


def roles_in(playbook):
    return [r["role"] if isinstance(r, dict) else r
            for play in load(playbook) for r in play.get("roles", [])]


# --- the files --------------------------------------------------------------

@pytest.mark.parametrize("path", sorted(yaml_files()))
def test_every_yaml_file_parses(path):
    load(path)


@pytest.mark.parametrize("role", sorted(os.listdir(ROLES)))
def test_every_role_has_tasks_and_meta(role):
    assert tasks(role), role
    meta = load("roles", role, "meta", "main.yml")
    assert meta["galaxy_info"]["role_name"] == role
    assert meta["galaxy_info"]["description"]
    assert "dependencies" in meta


def test_the_playbooks_use_roles_that_exist():
    for role in roles_in("site.yml"):
        assert os.path.isdir(os.path.join(ROLES, role)), role
    assert roles_in("site.yml") == ["common", "docker", "minikube"]


def test_modules_are_named_in_full():
    # ansible-lint's fqcn rule: "ansible.builtin.copy", never "copy"
    keywords = {"name", "when", "register", "loop", "vars", "tags", "become", "block", "notify",
                "no_log", "changed_when", "failed_when", "until", "retries", "delay"}
    for role, task in all_tasks():
        modules = [k for k in task if k not in keywords]
        if "block" in task:
            continue
        assert len(modules) == 1 and modules[0].count(".") >= 2, (role, task.get("name"), modules)


def test_every_task_has_a_name():
    for role, task in all_tasks():
        assert task.get("name"), (role, task)


def test_the_config_points_at_the_inventory_and_roles():
    cfg = read("ansible.cfg")
    assert re.search(r"^inventory\s*=\s*inventory.ini$", cfg, re.M)
    assert re.search(r"^roles_path\s*=\s*roles$", cfg, re.M)
    assert "localhost ansible_connection=local" in read("inventory.ini")


# --- secrets ----------------------------------------------------------------

def test_nothing_secret_is_ever_printed():
    # tasks that handle the cluster credentials must not show them
    # on failure or with -v
    must_hide = re.compile(r"Authorization|kind: Secret|API_KEYS|api_keys_env:|minikube_kubeconfig|config view --minify --flatten")
    hidden = []
    for role, task in all_tasks():
        if "block" in task:
            continue
        if must_hide.search(yaml.safe_dump(task, width=1000)):
            assert task.get("no_log") is True, (role, task["name"])
            hidden.append(task["name"])
    assert len(hidden) == 2, hidden


# --- sudo -------------------------------------------------------------------

def test_what_needs_sudo_is_tagged_sudo():
    plays = load("site.yml")
    for play in plays:
        for r in play.get("roles", []):
            if r.get("become"):
                assert "sudo" in r["tags"], r["role"]
    # in the roles run as you, only the Jenkins kubeconfig needs sudo
    for task in tasks("minikube"):
        if "block" in task:
            assert task["tags"] == ["sudo"]
            assert all(t.get("become") for t in task["block"] if t.get("ansible.builtin.file") or t.get("ansible.builtin.copy"))
        else:
            assert not task.get("become"), task["name"]


def test_jenkins_kubeconfig_is_private():
    block = next(t for t in tasks("minikube") if "block" in t)
    copy = next(t for t in block["block"] if "ansible.builtin.copy" in t)
    assert copy["ansible.builtin.copy"]["mode"] == "0600"
    assert copy["ansible.builtin.copy"]["owner"] == "{{ minikube_jenkins_user }}"


def test_kubectl_is_verified_by_checksum():
    get = next(t["ansible.builtin.get_url"] for t in tasks("common") if "ansible.builtin.get_url" in t)
    assert get["url"].startswith("https://dl.k8s.io/")
    assert get["checksum"].startswith("sha256:https://dl.k8s.io/")
