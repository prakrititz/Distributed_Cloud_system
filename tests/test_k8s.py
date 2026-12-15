"""The Kubernetes manifests (k8s/), checked as files: no cluster needed.

They encode decisions that are easy to undo by accident:
- the controller is ONE replica, replaced with Recreate (its state is in
  memory, its metadata on a ReadWriteOnce volume)
- every worker keeps its name and its own disk (StatefulSet) and registers
  under an address that resolves to it
- web is replaced with no downtime (never fewer ready pods than wanted)
- web's pod count belongs to the autoscaler, which a deploy never resets
- every pod passes Pod Security "restricted", is read-only, has limits and probes
- network policies: nothing gets in by default, the workers only from the
  controller
- one tag for all images, set in one place
"""
import os
import re

import pytest

yaml = pytest.importorskip("yaml")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
K8S = os.path.join(ROOT, "k8s")


def load_all():
    docs = []
    for name in sorted(os.listdir(K8S)):
        if name.endswith(".yaml") and name != "kustomization.yaml":
            with open(os.path.join(K8S, name), encoding="utf-8") as f:
                docs += [(name, d) for d in yaml.safe_load_all(f) if d]
    return docs


DOCS = load_all()


def find(kind, name):
    for _, d in DOCS:
        if d["kind"] == kind and d["metadata"]["name"] == name:
            return d
    raise AssertionError(f"no {kind} {name}")


def workloads():
    return [d for _, d in DOCS if d["kind"] in ("Deployment", "StatefulSet")]


def container(workload):
    (c,) = workload["spec"]["template"]["spec"]["containers"]
    return c


def env(c):
    return {e["name"]: e for e in c.get("env", [])}


@pytest.fixture(scope="module")
def kustomization():
    with open(os.path.join(K8S, "kustomization.yaml"), encoding="utf-8") as f:
        return yaml.safe_load(f)


class TestKustomization:
    def test_every_file_is_part_of_it(self, kustomization):
        files = {n for n in os.listdir(K8S) if n.endswith(".yaml") and n != "kustomization.yaml"}
        assert set(kustomization["resources"]) == files
        assert kustomization["namespace"] == "object-store"

    def test_one_tag_for_every_image_and_every_image_is_tagged_there(self, kustomization):
        tags = {i["name"]: i["newTag"] for i in kustomization["images"]}
        assert len(set(tags.values())) == 1
        used = {container(w)["image"] for w in workloads()}
        assert used == set(tags), "images must be named without a tag: the tag is set in kustomization.yaml"
        for image in used:
            assert re.fullmatch(r"anshgupta0310/object-store-(controller|worker|web|scanner)", image)

    def test_no_secret_is_kept_in_git(self):
        assert not [d for _, d in DOCS if d["kind"] == "Secret"]
        config = find("ConfigMap", "object-store-config")["data"]
        assert "API_KEYS" not in config


class TestController:
    def test_one_replica_replaced_with_recreate(self):
        c = find("Deployment", "controller")
        assert c["spec"]["replicas"] == 1
        assert c["spec"]["strategy"]["type"] == "Recreate"

    def test_its_metadata_lives_on_a_volume(self):
        spec = find("Deployment", "controller")["spec"]["template"]["spec"]
        mounts = {m["mountPath"]: m["name"] for m in container(find("Deployment", "controller"))["volumeMounts"]}
        volumes = {v["name"]: v for v in spec["volumes"]}
        assert volumes[mounts["/meta"]]["persistentVolumeClaim"]["claimName"] == "controller-data"
        assert find("PersistentVolumeClaim", "controller-data")["spec"]["accessModes"] == ["ReadWriteOnce"]

    def test_the_keys_come_from_the_secret(self):
        api_keys = env(container(find("Deployment", "controller")))["API_KEYS"]
        assert api_keys["valueFrom"]["secretKeyRef"] == {"name": "object-store-api-keys", "key": "API_KEYS"}

    def test_it_gets_longer_to_stop_than_gunicorn_gives_running_transfers(self):
        spec = find("Deployment", "controller")["spec"]["template"]["spec"]
        with open(os.path.join(ROOT, "gunicorn.conf.py"), encoding="utf-8") as f:
            graceful = int(re.search(r'GRACEFUL_TIMEOUT", (\d+)', f.read()).group(1))
        assert spec["terminationGracePeriodSeconds"] > graceful


class TestWorkers:
    def test_each_keeps_its_name_and_its_own_disk(self):
        sts = find("StatefulSet", "worker")
        assert sts["spec"]["serviceName"] == "worker"
        (claim,) = sts["spec"]["volumeClaimTemplates"]
        mounts = {m["mountPath"]: m["name"] for m in container(sts)["volumeMounts"]}
        assert mounts["/data"] == claim["metadata"]["name"]

    def test_its_id_is_its_pod_name_and_it_advertises_an_address_that_resolves(self):
        e = env(container(find("StatefulSet", "worker")))
        assert e["NODE_ID"]["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.name"
        assert e["ADVERTISE_URL"]["value"] == "http://$(NODE_ID).worker:5000"
        names = list(e)
        assert names.index("NODE_ID") < names.index("ADVERTISE_URL")      # $(NODE_ID) must be defined first
        headless = find("Service", "worker")["spec"]
        assert headless["clusterIP"] == "None" and headless["publishNotReadyAddresses"] is True

    def test_updated_one_at_a_time_and_never_two_down_on_purpose(self):
        sts = find("StatefulSet", "worker")["spec"]
        assert sts["updateStrategy"]["type"] == "RollingUpdate"
        assert sts["minReadySeconds"] >= 5
        assert find("PodDisruptionBudget", "worker")["spec"]["maxUnavailable"] == 1
        config = find("ConfigMap", "object-store-config")["data"]
        assert int(config["REPLICATION_FACTOR"]) >= 2          # so one worker down never loses a chunk


class TestWeb:
    def test_replaced_with_no_downtime(self):
        web = find("Deployment", "web")
        rolling = web["spec"]["strategy"]["rollingUpdate"]
        assert rolling["maxUnavailable"] == 0 and rolling["maxSurge"] >= 1
        assert container(web)["lifecycle"]["preStop"]["exec"]["command"][0] == "sleep"

    def test_the_autoscaler_alone_sets_how_many_pods_run(self):
        # a replica count here would be put back on every deploy, undoing
        # what the autoscaler chose
        assert "replicas" not in find("Deployment", "web")["spec"]

    def test_it_reaches_the_controller_by_its_full_name(self):
        url = env(container(find("Deployment", "web")))["CONTROLLER_URL"]["value"]
        assert url == "http://controller.object-store.svc.cluster.local:5000"

    def test_nginx_can_write_where_it_must_with_a_read_only_root(self):
        mounts = {m["mountPath"] for m in container(find("Deployment", "web"))["volumeMounts"]}
        assert {"/tmp", "/etc/nginx/conf.d"} <= mounts

    def test_the_ingress_sends_everything_to_web_and_streams_transfers(self):
        ingress = find("Ingress", "object-store")
        (rule,) = ingress["spec"]["rules"]
        (path,) = rule["http"]["paths"]
        assert path["path"] == "/" and path["backend"]["service"]["name"] == "web"
        notes = ingress["metadata"]["annotations"]
        assert notes["nginx.ingress.kubernetes.io/proxy-body-size"] == "0"
        assert notes["nginx.ingress.kubernetes.io/proxy-request-buffering"] == "off"
        assert find("ConfigMap", "object-store-config")["data"]["PROXY_HOPS"] == "2"   # ingress, then web


class TestEveryPod:
    def test_the_namespace_enforces_pod_security_restricted(self):
        labels = find("Namespace", "object-store")["metadata"]["labels"]
        assert labels["pod-security.kubernetes.io/enforce"] == "restricted"

    @pytest.mark.parametrize("workload", workloads(), ids=lambda w: w["metadata"]["name"])
    def test_hardened(self, workload):
        pod = workload["spec"]["template"]["spec"]
        c = container(workload)
        assert pod["securityContext"]["runAsNonRoot"] is True
        assert pod["securityContext"]["runAsUser"] > 0
        assert pod["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
        assert pod["automountServiceAccountToken"] is False
        sc = c["securityContext"]
        assert sc["allowPrivilegeEscalation"] is False and sc["readOnlyRootFilesystem"] is True
        assert sc["capabilities"]["drop"] == ["ALL"]

    @pytest.mark.parametrize("workload", workloads(), ids=lambda w: w["metadata"]["name"])
    def test_limits_probes_and_a_pinned_pull_policy(self, workload):
        c = container(workload)
        assert {"cpu", "memory"} <= set(c["resources"]["requests"]) and "memory" in c["resources"]["limits"]
        assert "readinessProbe" in c and "livenessProbe" in c
        assert c["imagePullPolicy"] == "IfNotPresent"
        labels = workload["spec"]["template"]["metadata"]["labels"]
        assert labels["app.kubernetes.io/name"] == workload["metadata"]["name"]

    def test_the_settings_are_ones_the_programs_read(self):
        with open(os.path.join(ROOT, "config.py"), encoding="utf-8") as f:
            known = set(re.findall(r'"([A-Z_]+)"', f.read())) | {"LOG_FORMAT"}
        assert set(find("ConfigMap", "object-store-config")["data"]) <= known


class TestNetworkPolicies:
    def policies(self):
        return {d["metadata"]["name"]: d["spec"] for _, d in DOCS if d["kind"] == "NetworkPolicy"}

    def test_nothing_gets_in_by_default(self):
        deny = self.policies()["default-deny-ingress"]
        assert deny["podSelector"] == {} and deny["policyTypes"] == ["Ingress"] and "ingress" not in deny

    def test_only_the_controller_reaches_the_workers(self):
        (rule,) = self.policies()["worker-from-controller"]["ingress"]
        assert rule["from"] == [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "controller"}}}]

    def test_the_controller_only_from_web_and_the_workers(self):
        (rule,) = self.policies()["controller-from-web-and-workers"]["ingress"]
        sources = {f["podSelector"]["matchLabels"]["app.kubernetes.io/name"] for f in rule["from"]}
        assert sources == {"web", "worker"}

    def test_web_only_from_the_ingress_controller(self):
        (rule,) = self.policies()["web-from-ingress"]["ingress"]
        (source,) = rule["from"]
        assert source["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"] == "ingress-nginx"

    def test_only_the_controller_reaches_the_scanner(self):
        (rule,) = self.policies()["scanner-from-controller"]["ingress"]
        assert rule["from"] == [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "controller"}}}]
        assert rule["ports"] == [{"port": 5000}]

    def test_the_scanner_may_connect_nowhere(self):
        # it parses untrusted files: if one took it over, it could send nothing out
        egress = self.policies()["scanner-no-egress"]
        assert egress["podSelector"] == {"matchLabels": {"app.kubernetes.io/name": "scanner"}}
        assert egress["policyTypes"] == ["Egress"] and "egress" not in egress

    def test_every_pod_is_covered_by_an_allow_rule(self):
        allowed = {s["podSelector"]["matchLabels"]["app.kubernetes.io/name"]
                   for n, s in self.policies().items() if "Ingress" in s["policyTypes"] and s["podSelector"]}
        assert allowed == {w["metadata"]["name"] for w in workloads()}


class TestAutoscaling:
    def hpa(self):
        return find("HorizontalPodAutoscaler", "web")

    def test_web_scales_between_2_and_6_pods_on_cpu(self):
        spec = self.hpa()["spec"]
        assert self.hpa()["apiVersion"] == "autoscaling/v2"
        assert spec["scaleTargetRef"] == {"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"}
        assert (spec["minReplicas"], spec["maxReplicas"]) == (2, 6)
        (metric,) = spec["metrics"]
        assert metric["resource"]["name"] == "cpu"
        assert metric["resource"]["target"] == {"type": "Utilization", "averageUtilization": 60}

    def test_utilisation_has_a_request_to_be_measured_against(self):
        resources = container(find("Deployment", "web"))["resources"]
        assert resources["requests"]["cpu"] == "50m"
        assert resources["limits"]["cpu"]           # room above the request to absorb a burst

    def test_it_scales_up_at_once_and_down_slowly(self):
        behavior = self.hpa()["spec"]["behavior"]
        assert behavior["scaleUp"]["stabilizationWindowSeconds"] == 0
        assert behavior["scaleDown"]["stabilizationWindowSeconds"] >= 60
        (down,) = behavior["scaleDown"]["policies"]
        assert down["type"] == "Pods" and down["value"] == 1

    def test_the_scanner_scales_between_1_and_5_pods_on_cpu(self):
        spec = find("HorizontalPodAutoscaler", "scanner")["spec"]
        assert spec["scaleTargetRef"]["name"] == "scanner"
        assert (spec["minReplicas"], spec["maxReplicas"]) == (1, 5)
        (metric,) = spec["metrics"]
        assert metric["resource"]["target"] == {"type": "Utilization", "averageUtilization": 70}
        assert "replicas" not in find("Deployment", "scanner")["spec"]
        assert container(find("Deployment", "scanner"))["resources"]["requests"]["cpu"] == "100m"

    def test_only_the_stateless_parts_are_autoscaled(self):
        # the controller is one pod by design; every worker owns its disk
        targets = [d["spec"]["scaleTargetRef"]["name"] for _, d in DOCS if d["kind"] == "HorizontalPodAutoscaler"]
        assert targets == ["web", "scanner"]
        assert find("Deployment", "controller")["spec"]["replicas"] == 1


class TestScanner:
    def test_the_controller_finds_the_scanner_by_its_service(self):
        url = find("ConfigMap", "object-store-config")["data"]["SCANNER_URL"]
        service = find("Service", "scanner")["spec"]
        assert url == f"http://scanner.object-store.svc.cluster.local:{service['ports'][0]['port']}"
        assert service["selector"] == {"app.kubernetes.io/name": "scanner"}

    def test_it_is_replaced_with_no_downtime_and_has_room_for_large_bodies(self):
        scanner = find("Deployment", "scanner")
        assert scanner["spec"]["strategy"]["rollingUpdate"]["maxUnavailable"] == 0
        mounts = {m["mountPath"] for m in container(scanner)["volumeMounts"]}
        assert "/tmp" in mounts                       # read-only root: waitress spools bodies here
        limit = int(env(container(scanner))["SCAN_MAX_BYTES"]["value"])
        tmp = next(v for v in scanner["spec"]["template"]["spec"]["volumes"] if v["name"] == "tmp")
        assert limit <= int(tmp["emptyDir"]["sizeLimit"].rstrip("Mi")) * 1024 * 1024
