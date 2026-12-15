"""The Ansible playbooks and roles (ansible/), checked as files: no cluster,
no Ansible needed.

They encode decisions that are easy to undo by accident:
- secrets are only in HashiCorp Vault; the logins to it only in vault.yml,
  and that file stays encrypted
- nothing that carries a key or a kubeconfig is ever printed (no_log)
- what needs sudo is tagged "sudo", so the rest runs without a password
- deploy.yml refuses to run without a tag, and sets every image to that tag
- the controller restarts when the keys change (a fingerprint in its pod)
- the overlay Ansible writes is never committed
"""
import os
import re

import pytest

yaml = pytest.importorskip("yaml")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ANSIBLE = os.path.join(ROOT, "ansible")
ROLES = os.path.join(ANSIBLE, "roles")
VAULT = os.path.join(ANSIBLE, "group_vars", "all", "vault.yml")


def read(*parts):
    with open(os.path.join(ANSIBLE, *parts), encoding="utf-8") as f:
        return f.read()


def load(*parts):
    return yaml.safe_load(read(*parts))


def yaml_files():
    for folder, _, names in os.walk(ANSIBLE):
        for name in names:
            path = os.path.join(folder, name)
            if name.endswith((".yml", ".yaml")) and path != VAULT:
                yield os.path.relpath(path, ANSIBLE)


def tasks(role, name="main.yml"):
    """A role's tasks, with the files it includes (include_tasks) in place."""
    found = []
    for t in load("roles", role, "tasks", name) or []:
        found.append(t)
        if "ansible.builtin.include_tasks" in t:
            found.extend(tasks(role, t["ansible.builtin.include_tasks"]))
    return found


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
    for playbook in ("site.yml", "deploy.yml"):
        for role in roles_in(playbook):
            assert os.path.isdir(os.path.join(ROLES, role)), (playbook, role)
    assert roles_in("site.yml") == ["common", "docker", "hashicorp_vault", "minikube", "elk", "object_store"]
    assert roles_in("deploy.yml") == ["object_store"]


def test_modules_are_named_in_full():
    # ansible-lint's fqcn rule: "ansible.builtin.copy", never "copy"
    keywords = {"name", "when", "register", "loop", "vars", "tags", "become", "block", "notify",
                "no_log", "changed_when", "failed_when", "until", "retries", "delay", "loop_control"}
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
    # the vault password is given on the command line (Jenkins: a credential)
    assert "vault_password_file" not in cfg
    assert "localhost ansible_connection=local" in read("inventory.ini")


# --- secrets ----------------------------------------------------------------

def test_the_vault_file_is_encrypted():
    with open(VAULT, encoding="utf-8") as f:
        first = f.readline()
        rest = f.read()
    assert first.startswith("$ANSIBLE_VAULT;1.1;AES256"), "vault.yml must stay encrypted: ansible-vault encrypt it"
    assert re.fullmatch(r"[0-9a-f\s]+", rest)


def test_plain_variables_only_refer_to_the_vaults():
    values = load("group_vars", "all", "main.yml")
    # the secrets come from HashiCorp Vault, read with Ansible's own login ...
    assert re.fullmatch(
        r"\{\{ lookup\('community\.hashi_vault\.vault_kv2_get', 'object-store/api-keys', engine_mount_point='secret',"
        r" role_id=hashicorp_vault_ansible_role_id, secret_id=hashicorp_vault_ansible_secret_id\)\.secret \}\}",
        values["object_store_api_keys"])
    # ... whose IDs (and Jenkins') are in the encrypted vault.yml
    for who in ("ansible", "jenkins"):
        for kind in ("role_id", "secret_id"):
            name = f"hashicorp_vault_{who}_{kind}"
            assert values[name] == "{{ vault_hashicorp_" + name[len("hashicorp_vault_"):] + " }}", name
    assert values["ansible_hashi_vault_url"] == "http://127.0.0.1:8200"
    for path in yaml_files():
        assert not re.search(r"(?i)^\s*(api_key|password|token|secret)\w*:\s*['\"]?[A-Za-z0-9_\-]{16,}",
                             read(path), re.M), path


def test_nothing_secret_is_ever_printed():
    # tasks that handle a key or the cluster credentials must not show them
    # on failure or with -v
    must_hide = re.compile(r"Authorization|kind: Secret|API_KEYS|api_keys_env:|minikube_kubeconfig|config view --minify --flatten")
    hidden = []
    for role, task in all_tasks():
        if "block" in task:
            continue
        if must_hide.search(yaml.safe_dump(task, width=1000)):
            assert task.get("no_log") is True, (role, task["name"])
            hidden.append(task["name"])
    assert len(hidden) == 5, hidden


def test_the_overlay_directory_is_never_committed():
    with open(os.path.join(ROOT, ".gitignore"), encoding="utf-8") as f:
        assert ".deploy/" in f.read().split()
    assert load("roles", "object_store", "defaults", "main.yml")["object_store_overlay_dir"].endswith("/.deploy")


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
    for task in tasks("object_store"):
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


# --- deploying --------------------------------------------------------------

def test_deploy_refuses_to_run_without_a_tag():
    play = load("deploy.yml")[0]
    check = play["pre_tasks"][0]["ansible.builtin.assert"]
    assert "image_tag" in check["that"]


def test_the_role_refuses_dirty_and_malformed_tags():
    check = next(t for t in tasks("object_store")
                 if t["name"] == "Check the image tag and the API keys")["ansible.builtin.assert"]["that"]
    assert any("-dirty" in c for c in check)
    assert any("match(" in c for c in check)
    pattern = re.search(r"match\('([^']+)'\)", " ".join(check)).group(1)
    assert re.match(pattern, "42-218c08d") and re.match(pattern, "218c08d")
    assert not re.match(pattern, "bad/tag") and not re.match(pattern, "")


def test_the_overlay_sets_every_image_to_the_tag():
    defaults = load("roles", "object_store", "defaults", "main.yml")
    base = yaml.safe_load(open(os.path.join(ROOT, "k8s", "kustomization.yaml"), encoding="utf-8"))
    assert sorted(f"anshgupta0310/object-store-{i}" for i in defaults["object_store_images"]) == \
        sorted(i["name"] for i in base["images"])
    template = read("roles", "object_store", "templates", "kustomization.yaml.j2")
    assert "{% for image in object_store_images %}" in template
    assert 'newTag: "{{ object_store_image_tag }}"' in template
    assert "object_store_base_dir | relpath(object_store_overlay_dir)" in template


def test_the_controller_restarts_when_the_keys_change():
    template = read("roles", "object_store", "templates", "kustomization.yaml.j2")
    patch = yaml.safe_load(re.search(r"patch: \|-\n((?:      .*\n?)+)", template).group(1).replace("\n      ", "\n").strip())
    assert patch["kind"] == "Deployment" and patch["metadata"]["name"] == "controller"
    annotations = patch["spec"]["template"]["metadata"]["annotations"]
    assert "hash('sha256')" in annotations["object-store/api-keys-sha256"]


def test_deploy_waits_for_the_rollout_then_checks_the_versions():
    names = [t["name"] for t in tasks("object_store")]
    apply = next(t["kubernetes.core.k8s"] for t in tasks("object_store") if t["name"].startswith("Apply the manifests"))
    assert apply["wait"] is True and apply["apply"] is True
    after = names[names.index("Apply the manifests and wait for the rollout"):]
    for check in ("controller answers with the new version", "web page is the new version",
                  "workers are alive and run the new version"):
        assert any(check in n for n in after), check


def test_deploy_records_the_previous_tag_for_rollbacks():
    record = next(t for t in tasks("object_store") if t["name"].startswith("Record what was deployed"))
    content = record["ansible.builtin.copy"]["content"]
    assert "previous_image_tag" in content and "image_tag" in content
    assert record["ansible.builtin.copy"]["dest"].endswith("/deployed.json")


def test_the_new_controller_image_is_pulled_before_the_controller_is_replaced():
    names = [t["name"] for t in tasks("object_store")]
    pull = next(t for t in tasks("object_store") if t["name"].startswith("Pull the new controller image"))
    assert names.index(pull["name"]) < names.index("Apply the manifests and wait for the rollout")
    assert pull["when"] == "object_store_previous_tag != object_store_image_tag"
    job = next(t["kubernetes.core.k8s"] for t in pull["block"] if t["kubernetes.core.k8s"]["state"] == "present")
    assert job["wait"] is True and job["wait_condition"]["type"] == "Complete"
    spec = job["definition"]["spec"]
    assert spec["backoffLimit"] == 0 and "activeDeadlineSeconds" in spec
    pod = spec["template"]["spec"]
    # it must pass Pod Security "restricted", like every pod in the namespace
    assert pod["securityContext"]["runAsNonRoot"] is True
    assert pod["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
    container = pod["containers"][0]
    assert container["securityContext"]["allowPrivilegeEscalation"] is False
    assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
    # a tag that cannot be pulled stops the deploy, with the old version running
    assert any("ansible.builtin.fail" in t for t in pull["rescue"])


def test_the_version_to_roll_back_to_is_written_before_anything_changes():
    names = [t["name"] for t in tasks("object_store")]
    write = next(t for t in tasks("object_store") if "for a rollback" in t["name"])
    assert write["ansible.builtin.copy"]["dest"].endswith("/rollback-tag")
    assert "object_store_previous_tag" in write["ansible.builtin.copy"]["content"]
    first_change = min(names.index(n) for n in names if n.startswith(("Create the namespace", "Store the API keys",
                                                                       "Pull the new controller", "Apply the manifests")))
    assert names.index(write["name"]) < first_change


def test_without_a_tag_the_running_version_stays():
    # site.yml (run by hand, with no tag) must never undo what Jenkins deployed
    default = load("roles", "object_store", "defaults", "main.yml")["object_store_image_tag"]
    assert default.index("image_tag") < default.index("object_store_previous_tag") < default.index("object_store_base_tag")
    names = [t["name"] for t in tasks("object_store")]
    assert names[0] == "Find the version running now"
    assert names.index("Check the image tag and the API keys") > 1
