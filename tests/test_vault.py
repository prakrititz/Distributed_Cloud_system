"""HashiCorp Vault (vault/, role hashicorp_vault, vault-dockerhub.yml), checked
as files: no Vault, no Ansible needed.

The decisions they keep:
- a real server (not dev mode) on this machine only, at a pinned version
- each login reads its own secrets and nothing else; none may write
- the unseal key and root token never reach git or the log
- the Docker Hub token is typed by a person, never generated or shown
"""
import os
import re

import pytest

yaml = pytest.importorskip("yaml")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


def load(*parts):
    return yaml.safe_load(read(*parts))


COMPOSE = load("vault", "docker-compose.yml")
VAULT = COMPOSE["services"]["vault"]
HCL = read("vault", "config", "vault.hcl")
DEFAULTS = load("ansible", "roles", "hashicorp_vault", "defaults", "main.yml")
ROLE = load("ansible", "roles", "hashicorp_vault", "tasks", "main.yml")
DOCKERHUB = load("ansible", "vault-dockerhub.yml")


def walk(items):
    for t in items or []:
        yield t
        yield from walk(t.get("block"))


TASKS = list(walk(ROLE))


def task(name):
    return next(t for t in TASKS if t["name"] == name)


def policy(name):
    """path -> capabilities, from vault/policies/<name>.hcl"""
    text = read("vault", "policies", name + ".hcl")
    return {p: re.findall(r'"(\w+)"', caps)
            for p, caps in re.findall(r'path\s+"([^"]+)"\s*\{\s*capabilities\s*=\s*\[([^\]]*)\]', text)}


# --- the server -------------------------------------------------------------

def test_vault_is_pinned_and_a_real_server():
    assert re.fullmatch(r"hashicorp/vault:\d+\.\d+\.\d+", VAULT["image"])
    assert VAULT["command"] == "server"
    assert not any(k.startswith("VAULT_DEV") for k in VAULT.get("environment", {}))
    assert re.search(r'storage\s+"file"\s*\{\s*path\s*=\s*"/vault/file"', HCL)
    assert "vault-data:/vault/file" in VAULT["volumes"]


def test_vault_listens_on_this_machine_only():
    assert VAULT["ports"] == ["127.0.0.1:8200:8200"]
    assert DEFAULTS["hashicorp_vault_url"] == "http://127.0.0.1:8200"


def test_vault_restarts_and_reports_health():
    assert VAULT["restart"] == "unless-stopped"
    assert "/v1/sys/health" in " ".join(VAULT["healthcheck"]["test"])
    assert VAULT["mem_limit"]


# --- who may read what ------------------------------------------------------

def test_ansible_reads_its_two_secrets_and_nothing_else():
    assert policy("object-store-ansible") == {
        "secret/data/object-store/api-keys": ["read"],
        "secret/data/object-store/elk": ["read"],
    }


def test_jenkins_reads_the_docker_hub_login_and_nothing_else():
    assert policy("object-store-jenkins") == {"secret/data/object-store/dockerhub": ["read"]}


def test_each_login_has_its_one_policy_and_short_tokens():
    approles = DEFAULTS["hashicorp_vault_approles"]
    assert [(a["name"], a["policy"]) for a in approles] == [
        ("object-store-ansible", "object-store-ansible"),
        ("object-store-jenkins", "object-store-jenkins"),
    ]
    data = task("Create a login for Ansible and one for Jenkins, each with its one policy")[
        "community.hashi_vault.vault_write"]["data"]
    assert data["token_policies"] == ["{{ item.policy }}"]
    assert data["token_ttl"] == "20m" and data["token_max_ttl"] == "1h"


def test_the_role_checks_the_policies_hold():
    checks = task("Ansible's login must read the API keys and nothing else")["ansible.builtin.assert"]["that"]
    assert any("hashicorp_vault_denied.secret is not defined" in c for c in checks)
    assert any("permission denied" in c for c in checks)


def test_every_request_is_audited():
    audit = task("Record every request to Vault in an audit log")["community.hashi_vault.vault_write"]
    assert audit["path"] == "sys/audit/file"
    assert audit["data"]["options"]["file_path"] == "/vault/logs/audit.log"


def test_the_secrets_are_kept_with_their_versions():
    kv = task("Keep the secrets in a key-value store (KV version 2) at secret/")["community.hashi_vault.vault_write"]
    assert kv["path"] == "sys/mounts/secret"
    assert kv["data"] == {"type": "kv", "options": {"version": "2"}}


# --- the unseal key and root token ------------------------------------------

def test_vault_is_initialised_once_with_one_key():
    init = task("Initialise Vault")
    assert init["when"] == "not hashicorp_vault_init_status.json.initialized"
    body = task("Initialise Vault, with one unseal key")["ansible.builtin.uri"]["body"]
    assert body == {"secret_shares": 1, "secret_threshold": 1}


def test_the_unseal_key_and_root_token_are_kept_encrypted_and_private():
    assert DEFAULTS["hashicorp_vault_init_file"].endswith("/.ansible/hashicorp-vault/init.yml")
    folder = task("Create the folder for the unseal key")["ansible.builtin.file"]
    assert folder["mode"] == "0700"
    keep = task("Keep the unseal key and the root token, encrypted with Ansible Vault")
    assert keep["ansible.builtin.copy"]["mode"] == "0600"
    assert "ansible.builtin.vault(" in keep["ansible.builtin.copy"]["content"]
    # copy decrypts vaulted content unless told not to: the file was written
    # in the clear before this
    assert keep["ansible.builtin.copy"]["decrypt"] is False


def test_nothing_secret_is_ever_printed():
    # tasks that send, receive or read back a key, a token, a secret ID or a
    # secret must not show it on failure or with -v
    secret = re.compile(r"unseal_key|root_token|init\.json|secret_id|include_vars|kv2_(get|write)")
    hidden = []
    for t in TASKS:
        if "block" in t or t["name"] == "Say whether the Docker Hub login is in Vault":
            continue
        args = yaml.safe_dump({k: v for k, v in t.items() if k not in ("name", "when")}, width=1000)
        if secret.search(args):
            assert t.get("no_log") is True, t["name"]
            hidden.append(t["name"])
    assert len(hidden) == 9, hidden
    # and the reply that carries the new key and root token
    assert task("Initialise Vault, with one unseal key")["no_log"] is True


def test_the_docker_hub_token_is_never_generated():
    assert "object-store/dockerhub" not in DEFAULTS["hashicorp_vault_generated"]
    assert set(DEFAULTS["hashicorp_vault_generated"]) == {"object-store/api-keys", "object-store/elk"}


# --- the Docker Hub login ---------------------------------------------------

def test_the_docker_hub_token_is_typed_and_hidden():
    play = DOCKERHUB[0]
    prompts = {p["name"]: p for p in play["vars_prompt"]}
    assert prompts["dockerhub_token"]["private"] is True
    assert "default" not in prompts["dockerhub_token"]
    for t in play["tasks"]:
        if "dockerhub_token" in yaml.safe_dump(t) or "include_vars" in str(t):
            assert t.get("no_log") is True or "ansible.builtin.assert" in t and t["name"] == "The token must not be empty", t["name"]


def test_the_docker_hub_login_is_read_back_as_jenkins():
    get = next(t for t in DOCKERHUB[0]["tasks"] if "community.hashi_vault.vault_kv2_get" in t)
    args = get["community.hashi_vault.vault_kv2_get"]
    assert args["auth_method"] == "approle"
    assert args["role_id"] == "{{ hashicorp_vault_jenkins_role_id }}"
    assert args["path"] == "object-store/dockerhub"


def test_after_a_reboot_vault_is_unsealed_first():
    site = load("ansible", "site.yml")
    roles = [r["role"] for r in site[0]["roles"]]
    assert roles.index("hashicorp_vault") < roles.index("elk")
    assert next(r for r in site[0]["roles"] if r["role"] == "hashicorp_vault")["tags"] == ["vault"]
