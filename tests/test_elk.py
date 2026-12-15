"""The log stack (elk/, k8s/logging/, the Ansible role elk), checked as
files: no Docker, no cluster needed.

The rules it must keep:
- Elasticsearch and Kibana are reachable from this machine only, behind
  passwords; Logstash only from minikube's network
- no password is written anywhere but Ansible Vault (compose reads .env,
  which Ansible writes and git ignores)
- Logstash writes with a user that may write the store's logs and nothing else
- Filebeat reads only the object store's pod logs, read-only, without
  capabilities, and may only read pod names from the API
- every dashboard panel uses fields the index template maps, and
  dashboards.ndjson is what build_dashboards.py writes
"""
import importlib.util
import json
import os
import re

import pytest

yaml = pytest.importorskip("yaml")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ELK = os.path.join(ROOT, "elk")
LOGGING = os.path.join(ROOT, "k8s", "logging")
VERSION = "9.5.7"


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as f:
        return f.read()


COMPOSE = yaml.safe_load(read("elk", "docker-compose.yml"))
SERVICES = COMPOSE["services"]
PIPELINE = read("elk", "logstash", "pipeline", "objstore.conf")
TEMPLATE = json.loads(read("elk", "elasticsearch", "index-template.json"))
WRITER = json.loads(read("elk", "elasticsearch", "logstash-writer-role.json"))
FILEBEAT = list(yaml.safe_load_all(read("k8s", "logging", "filebeat.yaml")))


def kind(name):
    return next(d for d in FILEBEAT if d["kind"] == name)


# --- docker compose ---------------------------------------------------------

def test_one_pinned_version_for_the_whole_stack():
    for name in ("elasticsearch", "logstash", "kibana"):
        assert SERVICES[name]["image"] == f"{name}:{VERSION}", name
    kustomization = yaml.safe_load(read("k8s", "logging", "kustomization.yaml"))
    assert kustomization["images"] == [{"name": "docker.elastic.co/beats/filebeat", "newTag": VERSION}]


def test_elasticsearch_and_kibana_listen_on_this_machine_only():
    assert SERVICES["elasticsearch"]["ports"] == ["127.0.0.1:9200:9200"]
    assert SERVICES["kibana"]["ports"] == ["127.0.0.1:5601:5601"]


def test_logstash_listens_on_minikubes_network_only():
    (port,) = SERVICES["logstash"]["ports"]
    assert port.startswith("${LOGSTASH_BIND") and port.endswith(":5044:5044")
    assert "0.0.0.0" not in port


def test_passwords_are_on_and_come_from_the_environment():
    es = SERVICES["elasticsearch"]["environment"]
    assert es["xpack.security.enabled"] == "true"
    secrets = {"ELASTIC_PASSWORD": es, "LOGSTASH_WRITER_PASSWORD": SERVICES["logstash"]["environment"],
               "ELASTICSEARCH_PASSWORD": SERVICES["kibana"]["environment"]}
    for name, env in secrets.items():
        assert re.fullmatch(r"\$\{[A-Z_]+:\?.+\}", env[name]), f"{name} must come from .env, required"


def test_every_variable_compose_needs_is_written_by_ansible():
    needed = set(re.findall(r"\$\{([A-Z_]+)(?::[?-][^}]*)?\}", read("elk", "docker-compose.yml")))
    written = set(re.findall(r"^([A-Z_]+)=", read("ansible", "roles", "elk", "templates", "env.j2"), re.M))
    assert needed <= written, needed - written


def test_the_env_file_with_the_passwords_is_never_committed():
    assert "elk/.env" in read(".gitignore").split()
    template = next(t for t in yaml.safe_load(read("ansible", "roles", "elk", "tasks", "main.yml"))
                    if "ansible.builtin.template" in t)
    assert template["ansible.builtin.template"]["mode"] == "0600"
    assert template["no_log"] is True


def test_every_service_has_a_memory_limit_above_its_heap():
    def gib(text):
        number, unit = re.fullmatch(r"(\d+)([mg])", text.lower()).groups()
        return int(number) / (1024 if unit == "m" else 1)
    for name, heap_var in (("elasticsearch", "ES_JAVA_OPTS"), ("logstash", "LS_JAVA_OPTS")):
        heap = gib(re.search(r"-Xmx(\d+[mg])", SERVICES[name]["environment"][heap_var]).group(1))
        assert gib(SERVICES[name]["mem_limit"]) > heap, name
    assert "mem_limit" in SERVICES["kibana"]


def test_logstash_fits_heap_and_beats_buffers_in_its_memory():
    # the Beats input buffers outside the heap, by default as much again as
    # the heap: under a burst of logs that went past the old 1g limit and the
    # container stalled
    opts = SERVICES["logstash"]["environment"]["LS_JAVA_OPTS"]
    heap = int(re.search(r"-Xmx(\d+)m", opts).group(1))
    direct = int(re.search(r"-XX:MaxDirectMemorySize=(\d+)m", opts).group(1))
    limit = int(re.fullmatch(r"(\d+)m", SERVICES["logstash"]["mem_limit"]).group(1))
    assert limit - heap - direct >= 256          # room for the JVM's own memory


# --- Logstash ---------------------------------------------------------------

def test_logstash_writes_with_its_own_user_never_the_superuser():
    assert PIPELINE.count('user => "logstash_writer"') == 2
    assert PIPELINE.count('password => "${LOGSTASH_WRITER_PASSWORD}"') == 2
    assert '"elastic"' not in PIPELINE


def test_security_events_get_their_own_index():
    security = PIPELINE.index("if [app][security]")
    assert PIPELINE.index('index => "objstore-security-', security) < PIPELINE.index('index => "objstore-logs-')


def test_the_logstash_user_may_only_write_the_stores_logs():
    assert WRITER["cluster"] == ["monitor"]
    (indices,) = WRITER["indices"]
    assert indices["names"] == ["objstore-logs-*", "objstore-security-*"]
    assert not set(indices["privileges"]) & {"all", "manage", "delete", "delete_index", "read"}


def test_the_template_covers_both_indices_and_keeps_logs_7_days():
    assert TEMPLATE["index_patterns"] == ["objstore-logs-*", "objstore-security-*"]
    assert TEMPLATE["template"]["settings"]["index.lifecycle.name"] == "objstore-7d"
    policy = json.loads(read("elk", "elasticsearch", "ilm-policy.json"))
    assert policy["policy"]["phases"]["delete"]["min_age"] == "7d"


# --- Filebeat ---------------------------------------------------------------

def test_filebeat_reads_only_the_object_stores_pods():
    config = yaml.safe_load(kind("ConfigMap")["data"]["filebeat.yml"])
    (stream,) = config["filebeat.inputs"]
    assert stream["paths"] == ["/var/log/containers/*_object-store_*.log"]
    assert config["output.logstash"]["hosts"] == ["${LOGSTASH_HOST}"]
    env = {e["name"]: e.get("value") for e in kind("DaemonSet")["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["LOGSTASH_HOST"] == "host.minikube.internal:5044"


def test_filebeat_mounts_the_logs_read_only_and_has_no_capabilities():
    pod = kind("DaemonSet")["spec"]["template"]["spec"]
    (container,) = pod["containers"]
    security = container["securityContext"]
    assert security["allowPrivilegeEscalation"] is False
    assert security["readOnlyRootFilesystem"] is True
    assert security["capabilities"]["drop"] == ["ALL"] and "add" not in security["capabilities"]
    mounts = {m["name"]: m for m in container["volumeMounts"]}
    for name in ("varlogcontainers", "varlogpods", "config"):
        assert mounts[name]["readOnly"] is True, name
    assert "resources" in container and "limits" in container["resources"]


def test_filebeat_may_only_read_pod_names_from_the_api():
    for rule in kind("ClusterRole")["rules"]:
        assert set(rule["verbs"]) == {"get", "list", "watch"}
        assert "secrets" not in rule["resources"]


def test_the_logging_namespace_explains_and_limits_its_exception():
    namespace = yaml.safe_load_all(read("k8s", "logging", "namespace.yaml"))
    ns = next(d for d in namespace if d["kind"] == "Namespace")
    labels = ns["metadata"]["labels"]
    assert labels["pod-security.kubernetes.io/enforce"] == "privileged"
    assert labels["pod-security.kubernetes.io/warn"] == "baseline"
    assert "hostPath" in read("k8s", "logging", "namespace.yaml")         # the reason is written down


def test_the_object_store_manifests_do_not_include_logging():
    base = yaml.safe_load(read("k8s", "kustomization.yaml"))
    assert not any("logging" in r for r in base["resources"])


# --- Kibana -----------------------------------------------------------------

def load_builder():
    spec = importlib.util.spec_from_file_location("build_dashboards", os.path.join(ELK, "kibana", "build_dashboards.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


BUILDER = load_builder()
OBJECTS = [json.loads(line) for line in read("elk", "kibana", "dashboards.ndjson").splitlines()]


def test_the_ndjson_is_what_the_builder_writes():
    assert read("elk", "kibana", "dashboards.ndjson") == BUILDER.render(), \
        "run: python3 elk/kibana/build_dashboards.py"


def test_every_panel_reads_the_objstore_data_view():
    views = [o for o in OBJECTS if o["type"] == "index-pattern"]
    assert [v["attributes"]["title"] for v in views] == ["objstore-*"]
    for o in OBJECTS:
        if o["type"] in ("lens", "search"):
            assert {r["id"] for r in o["references"]} == {"objstore"}, o["id"]


def test_every_dashboard_panel_exists():
    ids = {o["id"] for o in OBJECTS}
    dashboards = [o for o in OBJECTS if o["type"] == "dashboard"]
    assert {d["id"] for d in dashboards} == {"objstore-operations", "objstore-security"}
    for d in dashboards:
        panels = json.loads(d["attributes"]["panelsJSON"])
        assert len(panels) == len(d["references"]) >= 8
        for ref in d["references"]:
            assert ref["id"] in ids, ref


def test_every_field_a_panel_uses_is_mapped():
    mapped = {"@timestamp"} | {f"app.{name}" for name in TEMPLATE["template"]["mappings"]["properties"]["app"]["properties"]}
    used = set()
    for o in OBJECTS:
        if o["type"] == "lens":
            layers = o["attributes"]["state"]["datasourceStates"]["formBased"]["layers"]
            for layer in layers.values():
                used |= {c["sourceField"] for c in layer["columns"].values() if c["sourceField"] != "___records___"}
            used |= set(re.findall(r"(app\.\w+)\s*[:>]", o["attributes"]["state"]["query"]["query"]))
    unmapped = {f for f in used if not f.startswith("kubernetes.")} - mapped
    assert not unmapped, f"add these to elk/elasticsearch/index-template.json: {unmapped}"


def test_the_security_dashboard_covers_the_security_events():
    queries = " ".join(o["attributes"]["state"]["query"]["query"] for o in OBJECTS if o["type"] == "lens")
    for event in ("auth.failed", "auth.rate_limited", "access.forbidden", "chunk.corrupt",
                  "worker.down", "repair.chunk_repaired", "http.request"):
        assert f'"{event}"' in queries, event


# --- the Ansible role -------------------------------------------------------

ROLE = yaml.safe_load(read("ansible", "roles", "elk", "tasks", "main.yml"))


def test_site_sets_up_the_log_stack_after_the_cluster():
    roles = [r["role"] for play in yaml.safe_load(read("ansible", "site.yml")) for r in play.get("roles", [])]
    assert roles.index("minikube") < roles.index("elk")


def test_tasks_that_send_a_password_in_a_body_never_print_it():
    for task in ROLE:
        uri = task.get("ansible.builtin.uri", {})
        if "password" in json.dumps(uri.get("body", "")):
            assert task.get("no_log") is True, task["name"]


def test_the_role_checks_that_logs_arrive():
    names = [t["name"] for t in ROLE]
    assert names.index("Send a request through the store, to log a line") < \
        names.index("Check that the store's logs reach Elasticsearch")


def test_the_passwords_are_only_in_hashicorp_vault():
    values = yaml.safe_load(read("ansible", "group_vars", "all", "main.yml"))
    assert "'object-store/elk'" in values["elk_secrets"]
    assert "role_id=hashicorp_vault_ansible_role_id" in values["elk_secrets"]
    for name in ("elk_elastic_password", "elk_kibana_system_password", "elk_logstash_writer_password",
                 "elk_kibana_encryption_key"):
        assert values[name] == "{{ elk_secrets." + name[len("elk_"):] + " }}", name


def test_the_dashboards_are_sent_to_kibana_as_they_are():
    # Kibana failed to read a base64-encoded upload of some sizes
    task = next(t for t in ROLE if t["name"].startswith("Import the data view and the dashboards"))
    assert task["ansible.builtin.uri"]["body"]["file"]["multipart_encoding"] == "7or8bit"
