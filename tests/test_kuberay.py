"""Purpose: test optional KubeRay prerequisite planning, reuse, recovery and readiness with fake tools only."""

import hashlib
import json
import sys
import unittest
from copy import deepcopy
from pathlib import Path

TESTS = Path(__file__).resolve().parent
ROOT = TESTS.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(TESTS))
from unittest.mock import patch

import prerequisites as module
import runtime
from config import load_config
from io_utils import read_json, write_json
from test_prerequisites import CLI, PrerequisiteHarness

FAKE_OPENSSL = """# Purpose: answer the OpenSSL capability checks without real cryptography.
import sys
print("OpenSSL 3.5.9 fake" if sys.argv[1] == "version" else "-addext -checkhost -checkend -pubout")
"""
NAMESPACE = "atlas-ray"
POLICY = "networkpolicies.networking.k8s.io"
CRD = "customresourcedefinitions.apiextensions.k8s.io"
# Exact creations for a new KubeRay installation; monitoring adds one metrics policy.
OWN_INSTALL = {
    ("namespaces", None, NAMESPACE),
    (POLICY, NAMESPACE, "atlas-default-deny"),
    (POLICY, NAMESPACE, "atlas-dns"),
    (POLICY, NAMESPACE, "atlas-ray-nodes"),
    (POLICY, NAMESPACE, "atlas-ray-head-operator"),
    (POLICY, NAMESPACE, "atlas-ray-serve-clients"),
    (POLICY, NAMESPACE, "atlas-kuberay-operator"),
    (CRD, None, "rayclusters.ray.io"),
    (CRD, None, "raycronjobs.ray.io"),
    (CRD, None, "rayjobs.ray.io"),
    (CRD, None, "rayservices.ray.io"),
    ("roles.rbac.authorization.k8s.io", NAMESPACE, "kuberay-operator-leader-election"),
    ("roles.rbac.authorization.k8s.io", NAMESPACE, "kuberay-operator"),
    ("rolebindings.rbac.authorization.k8s.io", NAMESPACE, "kuberay-operator-leader-election"),
    ("rolebindings.rbac.authorization.k8s.io", NAMESPACE, "kuberay-operator"),
    ("serviceaccounts", NAMESPACE, "kuberay-operator"),
    ("deployments.apps", NAMESPACE, "kuberay-operator"),
    ("services", NAMESPACE, "kuberay-operator"),
}
METRICS_POLICY = (POLICY, NAMESPACE, "atlas-kuberay-metrics")


# Inputs: report changes. Outputs: set of (resource, namespace, name). Purpose: exact comparisons.
# Dependencies: prerequisite report shape.
def references(changes):
    return {
        (item["reference"]["resource"], item["reference"]["namespace"], item["reference"]["name"])
        for item in changes
    }


class KubeRayTests(PrerequisiteHarness):
    # Inputs: KubeRay-only or mixed overrides. Outputs: normalized configuration.
    # Purpose: default to a KubeRay-only environment. Dependencies: harness configuration helper.
    def kuberay(self, **overrides):
        values = {"kafka": {"enabled": False}, "kuberay": {"enabled": True}, **overrides}
        return self.configuration(**values)

    # Inputs: overrides. Outputs: configuration with every other component enabled.
    # Purpose: model an existing workspace with data services, monitoring, CSI storage and GPU.
    # Dependencies: harness configuration helper.
    def mixed(self, kuberay=False, budget=3072):
        return self.configuration(
            postgres={"enabled": True},
            kafka={"enabled": True},
            monitoring={"enabled": True},
            storage={"mode": "csi", "nodes": ["minikube"]},
            gpu={"enabled": True, "nodes": ["minikube"]},
            kuberay={"enabled": kuberay},
            budget={"max_memory_requests_mib": budget},
        )

    # Inputs: component. Outputs: executed plan report. Purpose: install one prerequisite through the CLI.
    # Dependencies: fake kubectl.
    def install(self, component):
        status, plan = self.request(component)
        self.assertEqual(status, 0, plan)
        status, result = self.request(component, "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 0, result)
        self.assertEqual(result["status"], "installed")
        return plan

    # Inputs: namespace, watch flag value, image and name. Outputs: none.
    # Purpose: seed an externally managed Operator (no ownership labels) with its CRDs.
    # Dependencies: packaged manifests.
    def external(self, namespace="ray-system", watch=None, image=None, name="kuberay-operator",
                 crds=True):
        for document in module._documents(self.config, "kuberay"):
            if document["kind"] == "CustomResourceDefinition" and crds:
                document["metadata"]["labels"] = {}
                if runtime._get(self.config, CRD, document["metadata"]["name"]) is None:
                    self.add(document)
            if document["kind"] != "Deployment":
                continue
            document["metadata"].update(name=name, namespace=namespace, labels={})
            container = document["spec"]["template"]["spec"]["containers"][0]
            arguments = container["args"]
            index = arguments.index("--watch-namespace")
            if watch is None:
                del arguments[index:index + 2]
            else:
                arguments[index + 1] = watch
            if image:
                container["image"] = image
            self.add(document)

    # Inputs: none. Outputs: fake cluster objects. Purpose: compare live state before and after.
    # Dependencies: private fake state file.
    def objects(self):
        return deepcopy(read_json(self.state_path)["objects"])

    # Inputs: none. Outputs: SHA-256 per workspace file under state/, credentials/ and applied reports.
    # Purpose: prove a KubeRay plan leaves Terraform state and data artifacts untouched.
    def workspace_files(self):
        paths = [
            *(self.workspace / "state").rglob("*"),
            *(self.workspace / "credentials").rglob("*"),
            *(self.workspace / "reports").glob("applied-*.json"),
        ]
        return {
            str(path.relative_to(self.workspace)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in paths
            if path.is_file()
        }

    # Inputs: none. Outputs: assertions. Purpose: a configuration without the field keeps its
    # previous stages, workloads, interfaces, images and prerequisite selection.
    def test_configuration_without_kuberay_keeps_previous_behavior(self):
        example = read_json(ROOT / "assets" / "environment.example.json")
        self.assertNotIn("kuberay", example)
        source = self.root / "example.json"
        write_json(source, example)
        omitted = load_config(source)
        write_json(source, {**example, "kuberay": {"enabled": False}})
        explicit = load_config(source)
        self.assertEqual(omitted, explicit)
        self.assertFalse(omitted["kuberay"]["enabled"])
        self.assertEqual(
            omitted["derived"]["stages"],
            ["00-bootstrap", "05-storage-csi", "30-postgres", "31-kafka", "40-monitoring"],
        )
        self.assertNotIn("20-gpu", omitted["derived"]["stages"])
        self.assertFalse(any("ray" in item["name"] for item in omitted["derived"]["workloads"]))
        self.assertNotIn("kuberay", CLI.connection_contract(omitted))
        self.assertNotIn("kuberay_operator", runtime._required_images(omitted))
        # A saved resolved configuration reloads unchanged, including the derived Ray namespace.
        write_json(source, omitted)
        self.assertEqual(load_config(source), omitted)

        status, plan = self.request("strimzi")
        self.assertEqual(status, 0, plan)
        self.assertIsNone(plan["kuberay"])
        self.assertNotIn("kuberay", plan["packaged_versions"])
        self.assertFalse(any("ray" in json.dumps(item["reference"]) for item in plan["changes"]))
        self.assertFalse(any(item["reference"]["resource"] == POLICY for item in plan["changes"]))
        status, blocked = self.request("kuberay")
        self.assertEqual(status, 2)
        self.assertIn("disabled", blocked["error"])
        tfvars = read_json(self.workspace / "stages" / "00-bootstrap" / "environment.auto.tfvars.json")
        self.assertFalse(tfvars["environment"]["kuberay"]["enabled"])

    # Inputs: KubeRay-only configuration. Outputs: exact KubeRay-only plan, installation, inspection,
    # interface contract, and an empty repeat plan.
    def test_kuberay_only_configuration_plans_without_unrelated_prerequisites(self):
        config = self.kuberay()
        self.assertEqual(config["derived"]["stages"], ["00-bootstrap"])
        self.assertEqual(config["derived"]["workloads"], [])
        self.assertEqual(config["derived"]["kuberay_namespace"], NAMESPACE)
        status, plan = self.request("all")
        self.assertEqual(status, 0, plan)
        self.assertEqual(references(plan["changes"]), OWN_INSTALL)
        self.assertEqual(plan["reused"], [])
        self.assertEqual(plan["packaged_versions"], {"kuberay": "v1.8.0"})
        self.assertIsNone(plan["openssl"])
        self.assertEqual(plan["managed_memory_mib"], 128)
        self.assertEqual(
            plan["kuberay"],
            {
                "namespace": NAMESPACE,
                "mode": "install",
                "operator": f"{NAMESPACE}/kuberay-operator",
                "watch_scope": [NAMESPACE],
                "apis": ["rayservices.ray.io", "rayclusters.ray.io"],
                "isolation": {"namespace": NAMESPACE, "state": "planned", "findings": []},
            },
        )
        self.assertEqual(
            {item["name"] for item in plan["cluster_scoped_changes"]},
            {NAMESPACE, "rayclusters.ray.io", "raycronjobs.ray.io", "rayjobs.ray.io",
             "rayservices.ray.io"},
        )
        self.assertEqual(
            plan["resource_requests"][0]["requests"],
            {"kuberay-operator": {"cpu": "100m", "memory": "128Mi"}},
        )
        # Namespace isolation precedes every workload and RBAC object.
        kinds = [item["reference"]["resource"] for item in plan["changes"]]
        self.assertEqual(kinds[:6], ["namespaces"] + [POLICY] * 5)
        self.assertEqual(read_json(self.state_path)["attempts"], 0)
        status, result = self.request("all", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 0, result)
        state = read_json(self.state_path)
        namespace = state["objects"][f"namespaces||{NAMESPACE}"]
        self.assertEqual(namespace["metadata"]["labels"]["pod-security.kubernetes.io/enforce"],
                         "restricted")
        operator = state["objects"][f"deployments.apps|{NAMESPACE}|kuberay-operator"]
        arguments = operator["spec"]["template"]["spec"]["containers"][0]["args"]
        self.assertEqual(arguments[arguments.index("--watch-namespace") + 1], NAMESPACE)
        self.assertFalse(any(key.startswith(("clusterroles", "clusterrolebindings"))
                             for key in state["objects"]))
        inventory = runtime.inspect(self.config, self.workspace)
        self.assertEqual(inventory["status"], "pass", inventory["checks"])
        check = next(item for item in inventory["checks"] if item["name"] == "kuberay_installation")
        self.assertEqual(check["detail"]["watch_scope"], [NAMESPACE])
        self.assertEqual(check["detail"]["apis"],
                         {"rayservices.ray.io": "served", "rayclusters.ray.io": "served"})
        self.assertIn("api_server_egress", [item["name"] for item in inventory["checks"]])
        interfaces = read_json(self.workspace / "reports" / "interfaces.json")
        self.assertEqual(interfaces["kuberay"]["namespace"], NAMESPACE)
        self.assertEqual(interfaces["kuberay"]["client_pod_labels"],
                         {"local-k8s-platform/access-ray-serve": "true"})
        status, repeated = self.request("all")
        self.assertEqual(status, 0, repeated)
        self.assertEqual(repeated["changes"], [])
        self.assertEqual(repeated["kuberay"]["mode"], "installed")
        self.assertEqual(repeated["kuberay"]["isolation"]["state"], "managed")
        interfaces = read_json(self.workspace / "reports" / "interfaces.json")
        self.assertEqual(interfaces["kuberay"]["isolation"]["state"], "managed")
        self.assertEqual(repeated["managed_memory_mib"], 128)
        arguments = [json.loads(line) for line in self.log.read_text().splitlines()]
        self.assertFalse(any(command[0] in {"apply", "delete", "patch", "replace"}
                             for command in arguments))

    # Inputs: a KubeRay plan report. Outputs: the review block shows target, versions, plan ID,
    # cluster-scoped creations, requests and the namespace for the model project.
    def test_plan_summary_shows_review_details(self):
        import summary

        self.kuberay()
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        args = CLI.arguments(["--config", str(self.source), "--workspace", str(self.workspace),
                              "prerequisites", "--component", "kuberay"])
        text = summary.render(summary.summarize(args, plan))
        for expected in (
            "Target: context minikube",
            f"plan ID: {plan['plan_id']}",
            "packaged kuberay version: v1.8.0",
            f"KubeRay target namespace for the model project: {NAMESPACE} (install",
            "customresourcedefinitions.apiextensions.k8s.io rayservices.ray.io: cluster-scoped",
            f"deployments.apps {NAMESPACE}/kuberay-operator: requests",
            "--plan-id " + plan["plan_id"] + " --execute",
        ):
            self.assertIn(expected, text)
        service = next(line for line in text.splitlines()
                       if f"services {NAMESPACE}/kuberay-operator" in line)
        self.assertNotIn("requests", service)

    # Inputs: Ray Pod isolation policies. Outputs: assertions about allowed peers.
    # Purpose: Ray Pods get no database, Kafka, API or external egress; clients need the access label.
    def test_ray_namespace_policies_grant_no_broad_access(self):
        self.mixed(kuberay=True)
        documents = {item["metadata"]["name"]: item for item in module._documents(self.config, "kuberay")
                     if item["kind"] == "NetworkPolicy"}
        text = json.dumps(documents)
        for forbidden in ("atlas-data", "kafka", "5432", "9093"):
            self.assertNotIn(forbidden, text)
        nodes = documents["atlas-ray-nodes"]["spec"]
        self.assertEqual(nodes["egress"], [{"to": [{"podSelector": {"matchLabels": module.RAY_NODE_LABELS}}]}])
        clients = documents["atlas-ray-serve-clients"]["spec"]["ingress"][0]
        self.assertEqual(clients["ports"], [{"port": 8000, "protocol": "TCP"}])
        self.assertEqual(
            {item["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
             for item in clients["from"]},
            {"atlas-app", "atlas-validation"},
        )
        operator = documents["atlas-kuberay-operator"]["spec"]["egress"]
        self.assertEqual(
            [peer["ipBlock"]["cidr"] for peer in operator[0]["to"]], ["10.96.0.1/32", "192.168.49.2/32"]
        )
        self.assertIn("atlas-kuberay-metrics", documents)
        # Without configured API addresses the Operator rule is omitted, never widened.
        self.configuration(kafka={"enabled": False}, kuberay={"enabled": True},
                           network={"api_server_cidrs": []})
        policy = next(item for item in module._documents(self.config, "kuberay")
                      if item["metadata"]["name"] == "atlas-kuberay-operator")
        self.assertTrue(all(rule.get("to") for rule in policy["spec"]["egress"]))
        status, blocked = self.request("kuberay")
        self.assertEqual(status, 2)
        self.assertIn("network.api_server_cidrs", blocked["error"])
        self.assertIn("10.96.0.1/32", blocked["error"])

    # Inputs: an existing workspace with PostgreSQL, Strimzi, Prometheus, CSI storage and GPU.
    # Outputs: a KubeRay plan with only KubeRay creations; no other state changes; empty repeat plans.
    def test_existing_environment_adds_only_kuberay(self):
        self.mixed()
        self.executable("openssl", FAKE_OPENSSL)
        self.install("strimzi")
        self.install("monitoring")
        # Representative data, storage and GPU state from earlier stages and credentials.
        for name in ("atlas-app", "atlas-data", "atlas-validation", "atlas-gpu"):
            self.add({"kind": "Namespace", "metadata": {"name": name,
                      "labels": self.config["derived"]["labels"]}})
        self.add({"kind": "Secret", "metadata": {"name": "atlas-postgres-admin",
                  "namespace": "atlas-data", "labels": self.config["derived"]["labels"]}},
                 "secrets")
        self.add({"kind": "PersistentVolumeClaim", "metadata": {"name": "atlas-postgres-data",
                  "namespace": "atlas-data"}, "status": {"phase": "Bound"}},
                 "persistentvolumeclaims")
        self.add({"kind": "StorageClass", "metadata": {"name": "atlas-local-retain",
                  "labels": self.config["derived"]["labels"]},
                  "provisioner": "hostpath.csi.k8s.io"}, "storageclasses.storage.k8s.io")
        self.add({"kind": "DaemonSet", "metadata": {"name": "atlas-gpu-device-plugin",
                  "namespace": "atlas-gpu", "labels": self.config["derived"]["labels"]},
                  "spec": {"template": {"spec": {"containers": [{"name": "plugin"}]}}}},
                 "daemonsets.apps")
        self.add({"kind": "PodMonitor", "metadata": {"name": "atlas-postgres",
                  "namespace": "monitoring", "labels": {"release": "monitoring"}}},
                 "podmonitors.monitoring.coreos.com")
        for stage in self.config["derived"]["stages"]:
            write_json(self.workspace / "state" / f"{stage}.tfstate", {"version": 4, "serial": 3})
            write_json(self.workspace / "reports" / f"applied-{stage}.json", {"status": "applied"})
        write_json(self.workspace / "credentials" / "postgres.json", {"material": "redacted"})
        objects, files = self.objects(), self.workspace_files()
        # The ownership ledger is append-only: KubeRay creations are added after existing entries.
        ledger = files.pop("state/recorded-objects.json")
        recorded = read_json(self.workspace / "state" / "recorded-objects.json")
        self.assertTrue(ledger)
        self.assertGreaterEqual(len(files), 13)

        self.mixed(kuberay=True)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(references(plan["changes"]), OWN_INSTALL | {METRICS_POLICY})
        self.assertEqual(plan["reused"], [])
        self.assertEqual(plan["packaged_versions"], {"kuberay": "v1.8.0"})
        # Strimzi 384 + Prometheus Operator 100 + Prometheus 256 + reloader 16 + KubeRay 128.
        self.assertEqual(plan["managed_memory_mib"], 884)
        status, result = self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 0, result)
        after = self.objects()
        for key, item in objects.items():
            self.assertEqual(after[key], item, key)
        added = {tuple(key.split("|")) for key in set(after) - set(objects)}
        self.assertEqual(
            added,
            {(resource, namespace or "", name) for resource, namespace, name in
             OWN_INSTALL | {METRICS_POLICY}},
        )
        current = self.workspace_files()
        current.pop("state/recorded-objects.json")
        self.assertEqual(current, files)
        ledger = read_json(self.workspace / "state" / "recorded-objects.json")
        self.assertEqual(ledger[: len(recorded)], recorded)
        self.assertEqual(
            {(item["resource"], item["namespace"], item["name"]) for item in ledger[len(recorded):]},
            OWN_INSTALL | {METRICS_POLICY},
        )
        # Discovery tells the three Operators apart in both directions.
        deployments = runtime._get(self.config, "deployments.apps", all_namespaces=True)["items"]
        for component, name in (("strimzi", "strimzi-cluster-operator"),
                                ("monitoring", "prometheus-operator"),
                                ("kuberay", "kuberay-operator")):
            found = module._operators(deployments, component)
            self.assertEqual([item["metadata"]["name"] for item in found], [name], component)
        for component in ("strimzi", "monitoring", "kuberay", "all"):
            with self.subTest(component=component):
                status, repeated = self.request(component)
                self.assertEqual(status, 0, repeated)
                self.assertEqual(repeated["changes"], [])
        self.assertEqual(repeated["managed_memory_mib"], 884)
        self.assertEqual(repeated["reused"], ["openssl"])

    # Inputs: mixed environment whose remaining budget or measured memory is too small.
    # Outputs: actionable blockers before any KubeRay write.
    def test_mixed_environment_without_capacity_is_blocked(self):
        self.mixed()
        self.install("strimzi")
        self.install("monitoring")
        attempts = read_json(self.state_path)["attempts"]
        # Data services 1120Mi + managed prerequisites 756Mi + KubeRay 128Mi = 2004Mi.
        self.mixed(kuberay=True, budget=1950)
        status, blocked = self.request("kuberay")
        self.assertEqual(status, 2)
        self.assertIn("2004Mi", blocked["error"])
        self.assertIn("increase budget.max_memory_requests_mib", blocked["error"])
        self.mixed(kuberay=True)
        state = read_json(self.state_path)
        state["free_memory_mib"] = 100
        write_json(self.state_path, state)
        status, blocked = self.request("kuberay")
        self.assertEqual(status, 2)
        self.assertIn("inventory.json", blocked["error"])
        inventory = read_json(self.workspace / "reports" / "inventory.json")
        self.assertEqual(inventory["capacity"]["new_memory_requests_mib"], 128)
        self.assertEqual(read_json(self.state_path)["attempts"], attempts)

    # Inputs: compatible external Operators, cluster-wide or in a foreign watched namespace.
    # Outputs: reuse without claiming or creating Operator resources.
    def test_compatible_external_operator_is_reused(self):
        self.kuberay()
        self.external(image="quay.io/kuberay/operator:v1.8.1")
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["reused"], ["kuberay-operator"])
        self.assertEqual(plan["managed_memory_mib"], 0)
        self.assertEqual(plan["kuberay"]["mode"], "reuse")
        self.assertEqual(plan["kuberay"]["watch_scope"], ["*"])
        self.assertEqual(
            references(plan["changes"]),
            {("namespaces", None, NAMESPACE)}
            | {(POLICY, NAMESPACE, f"atlas-{name}")
               for name in ("default-deny", "dns", "ray-nodes", "ray-head-operator",
                            "ray-serve-clients")},
        )
        status, result = self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 0, result)
        state = read_json(self.state_path)
        ingress = state["objects"][f"{POLICY}|{NAMESPACE}|atlas-ray-head-operator"]["spec"][
            "ingress"][0]
        self.assertEqual(
            ingress["from"][0]["namespaceSelector"]["matchLabels"],
            {"kubernetes.io/metadata.name": "ray-system"},
        )
        operator = state["objects"]["deployments.apps|ray-system|kuberay-operator"]
        self.assertEqual(operator["metadata"]["labels"], {})
        status, objects = module.kuberay_status(self.config)
        self.assertEqual(status["blockers"], [])
        self.assertFalse(status["operator"]["managed"])

        # An externally owned namespace watched by its own Operator is reused as-is.
        self.setUp()
        self.kuberay()
        self.add({"kind": "Namespace", "metadata": {"name": NAMESPACE, "labels": {"team": "ml"}}})
        self.external(namespace=NAMESPACE, watch=NAMESPACE)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["changes"], [])
        self.assertEqual(plan["reused"], ["kuberay-operator", "kuberay-namespace"])

    # Inputs: incompatible, overlapping, ambiguous and foreign partial installations.
    # Outputs: clear blockers and no writes.
    def test_incompatible_overlapping_and_foreign_installations_block(self):
        cases = {
            "incompatible": (lambda: self.external(image="quay.io/kuberay/operator:v1.7.3"),
                             "requires a known KubeRay v1.8.x"),
            "overlap": (lambda: (self.external(), self.external(
                namespace="team-ray", watch=f"team-a,{NAMESPACE}", name="second", crds=False)),
                "overlapping Operators"),
            "config-file": (lambda: self.external(watch=None, image=None) or self.flag_config(),
                            "--config"),
            "foreign-crd": (lambda: self.add({**self.crd("rayclusters.ray.io"),
                                              "metadata": {"name": "rayclusters.ray.io"}}),
                            "foreign partial installation"),
            "foreign-namespace": (lambda: self.add({"kind": "Namespace", "metadata": {"name": NAMESPACE}}),
                                  "exists without this environment's ownership"),
            "shared-crd-drift": (lambda: self.shared_drift(), "differs from the packaged"),
        }
        for name, (seed, message) in cases.items():
            with self.subTest(case=name):
                self.setUp()
                self.kuberay()
                seed()
                status, blocked = self.request("kuberay")
                self.assertEqual(status, 2, blocked)
                self.assertIn(message, blocked["error"])
                self.assertEqual(read_json(self.state_path)["attempts"], 0)

    # Inputs: CRD name. Outputs: packaged CRD document. Purpose: seed foreign CRDs.
    def crd(self, name):
        return next(item for item in module._documents(self.config, "kuberay")
                    if item["metadata"]["name"] == name)

    # Inputs: none. Outputs: none. Purpose: make the seeded external Operator read a --config file.
    def flag_config(self):
        state = read_json(self.state_path)
        container = state["objects"]["deployments.apps|ray-system|kuberay-operator"]["spec"][
            "template"]["spec"]["containers"][0]
        container["args"] = ["--config", "/etc/kuberay/config.yaml"]
        write_json(self.state_path, state)

    # Inputs: none. Outputs: none. Purpose: seed a disjoint Operator whose shared CRD schema differs.
    def shared_drift(self):
        self.external(namespace="team-ray", watch="team-a")
        state = read_json(self.state_path)
        state["objects"][f"{CRD}||rayservices.ray.io"]["spec"]["versions"][0]["schema"] = {}
        write_json(self.state_path, state)

    # Inputs: an Operator with a disjoint watch scope and identical CRDs. Outputs: a new namespaced
    # Operator that shares the CRDs without claiming them.
    def test_disjoint_operator_shares_matching_crds(self):
        self.kuberay()
        self.external(namespace="team-ray", watch="team-a")
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertIn("kuberay-crds", plan["reused"])
        self.assertFalse(any(item["reference"]["resource"] == CRD for item in plan["changes"]))
        self.assertEqual(plan["kuberay"]["mode"], "install")
        status, result = self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 0, result)
        crd = read_json(self.state_path)["objects"][f"{CRD}||rayservices.ray.io"]
        self.assertEqual(crd["metadata"]["labels"], {})

    # Inputs: failure after part of an owned installation. Outputs: uncertain report, consumed plan,
    # and a fresh plan that resumes only the remaining creations.
    def test_owned_partial_installation_resumes(self):
        self.kuberay()
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        state = read_json(self.state_path)
        state["fail_at"] = 8
        write_json(self.state_path, state)
        status, failed = self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 2, failed)
        report = read_json(self.workspace / "reports" / "prerequisites-kuberay.json")
        self.assertEqual(report["status"], "uncertain")
        self.assertEqual(sum(item["status"] == "created" for item in report["results"]), 7)
        self.assertEqual(self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")[0], 2)
        status, fresh = self.request("kuberay")
        self.assertEqual(status, 0, fresh)
        self.assertEqual(fresh["kuberay"]["mode"], "resume")
        self.assertEqual(fresh["changes"], plan["changes"][7:])
        status, resumed = self.request("kuberay", "--plan-id", fresh["plan_id"], "--execute")
        self.assertEqual(status, 0, resumed)
        self.assertEqual(resumed["status"], "installed")
        # A drifted owned object is never patched.
        state = read_json(self.state_path)
        state["objects"][f"{POLICY}|{NAMESPACE}|atlas-ray-nodes"]["spec"]["egress"] = [{}]
        write_json(self.state_path, state)
        status, blocked = self.request("kuberay")
        self.assertEqual(status, 2)
        self.assertIn("isolation drifted", blocked["error"])
        self.assertIn("atlas-ray-nodes differs", blocked["error"])

    # Inputs: changed live state or configuration after review. Outputs: stale-plan rejection.
    def test_stale_kuberay_plan_is_rejected(self):
        self.kuberay()
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        # Another run of this environment created one planned CRD after the review.
        crd = self.crd("rayclusters.ray.io")
        self.add(crd)
        status, blocked = self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 2)
        self.assertIn("changed", blocked["error"])
        self.assertEqual(read_json(self.state_path)["attempts"], 0)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.kuberay(budget={"max_memory_requests_mib": 4096})
        status, blocked = self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
        self.assertEqual(status, 2)
        self.assertIn("configuration or sources changed", blocked["error"])
        self.assertEqual(read_json(self.state_path)["attempts"], 0)

    # Inputs: installed KubeRay with later API or rollout faults. Outputs: verify separates an
    # available Operator from missing or unserved APIs, and keeps capabilities distinct.
    def test_verify_distinguishes_operator_from_ray_apis(self):
        self.kuberay(gpu={"enabled": True, "nodes": ["minikube"]})
        self.install("kuberay")

        def checks():
            # The fake node never registers the GPU resource; skip the kubelet registration wait.
            with patch.object(runtime, "GPU_REGISTRATION_RETRIES", 0):
                report = runtime.verify(self.config, self.workspace)
            return report, {item["name"]: item for item in report["checks"]}

        report, found = checks()
        for name in ("kuberay_namespace", "kuberay_operator", "kuberay_watch_scope",
                     "kuberay_api:rayservices.ray.io", "kuberay_api:rayclusters.ray.io"):
            self.assertEqual(found[name]["status"], "pass", found[name])
        self.assertEqual(found["kuberay_operator"]["detail"]["rollout"], "available")
        functional = {item["name"]: item for item in report["acceptance_checks"]}
        self.assertEqual(functional["kuberay_operator_scrape"]["status"], "pending")
        self.assertEqual(functional["ray_service_http"]["status"], "pending")
        self.assertEqual(functional["ray_gpu_execution"]["status"], "pending")
        self.assertIn("devic.es/dri", functional["ray_gpu_execution"]["detail"])

        state = read_json(self.state_path)
        state["objects"][f"{CRD}||rayservices.ray.io"]["spec"]["versions"][0]["served"] = False
        del state["objects"][f"{CRD}||rayclusters.ray.io"]
        write_json(self.state_path, state)
        _, found = checks()
        self.assertEqual(found["kuberay_operator"]["status"], "pass")
        self.assertEqual(found["kuberay_api:rayservices.ray.io"]["detail"], {"state": "not-served"})
        self.assertEqual(found["kuberay_api:rayclusters.ray.io"]["detail"], {"state": "missing"})

        state = read_json(self.state_path)
        state["objects"][f"deployments.apps|{NAMESPACE}|kuberay-operator"]["status"]["readyReplicas"] = 0
        state["objects"][f"{CRD}||rayservices.ray.io"]["status"]["conditions"] = []
        write_json(self.state_path, state)
        _, found = checks()
        self.assertEqual(found["kuberay_operator"]["status"], "blocked")
        self.assertEqual(found["kuberay_operator"]["detail"]["rollout"], "not-ready")
        self.assertEqual(found["kuberay_watch_scope"]["status"], "pass")
        self.assertEqual(found["kuberay_api:rayservices.ray.io"]["detail"],
                         {"state": "not-established"})

    # Inputs: Prometheus targets for the Operator. Outputs: scrape health reported from actual
    # targets, separately from Operator readiness.
    def test_operator_scrape_health_uses_actual_targets(self):
        self.configuration(monitoring={"enabled": True}, kuberay={"enabled": True})
        for component in ("strimzi", "monitoring", "kuberay"):
            self.install(component)

        def scrape():
            with patch.object(runtime, "GPU_REGISTRATION_RETRIES", 0):
                report = runtime.verify(self.config, self.workspace)
            return next(item for item in report["acceptance_checks"]
                        if item["name"] == "kuberay_operator_scrape")

        # No Pod of the Deployment exists yet: the evidence is insufficient.
        self.assertEqual(scrape()["status"], "pending")
        operator = read_json(self.state_path)["objects"][
            f"deployments.apps|{NAMESPACE}|kuberay-operator"]
        self.pod_of(operator, "kuberay-operator-5d9c7", "kuberay-operator-5d9c7-abcde", "10.244.1.5")
        # A similarly named exporter Deployment in the same namespace is not the Operator.
        exporter = {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "kuberay-operator-exporter", "namespace": NAMESPACE,
                         "uid": "uid-exporter"},
            "spec": {"selector": {"matchLabels": {"app": "kuberay-operator-exporter"}},
                     "template": {"spec": {"containers": [{
                         "name": "exporter", "image": "example.invalid/metrics-exporter:1",
                         "ports": [{"name": "http", "containerPort": 8080}]}]}}},
        }
        self.add(exporter)
        self.pod_of(exporter, "kuberay-operator-exporter-7f", "kuberay-operator-exporter-7f-x",
                    "10.244.1.9")
        targets = [
            # A healthy sidecar endpoint in the Operator Pod is not the Operator metrics endpoint.
            {"labels": {"namespace": NAMESPACE, "pod": "kuberay-operator-5d9c7-abcde"},
             "scrapeUrl": "http://10.244.1.5:9090/metrics", "health": "up"},
            {"labels": {"namespace": NAMESPACE, "pod": "kuberay-operator-exporter-7f-x"},
             "scrapeUrl": "http://10.244.1.9:8080/metrics", "health": "up"},
        ]
        self.targets(targets)
        pending = scrape()
        self.assertEqual(pending["status"], "pending")
        self.assertEqual(pending["detail"]["endpoints"],
                         ["kuberay-operator-5d9c7-abcde 10.244.1.5:8080"])
        for health, expected in (("up", "pass"), ("down", "fail")):
            self.targets(targets + [
                {"labels": {"namespace": NAMESPACE, "pod": "kuberay-operator-5d9c7-abcde"},
                 "scrapeUrl": "http://10.244.1.5:8080/metrics", "health": health},
            ])
            result = scrape()
            self.assertEqual(result["status"], expected)
            self.assertEqual(result["detail"]["targets"],
                             {"kuberay-operator-5d9c7-abcde 10.244.1.5:8080": health})

    # Inputs: Deployment, ReplicaSet and Pod names, Pod IP. Outputs: none.
    # Purpose: seed a Running Pod owned by the Deployment through its ReplicaSet.
    def pod_of(self, deployment, replicaset, pod, address):
        rs_uid = f"uid-{replicaset}"
        self.add({"kind": "ReplicaSet", "metadata": {
            "name": replicaset, "namespace": deployment["metadata"]["namespace"], "uid": rs_uid,
            "ownerReferences": [{"kind": "Deployment", "name": deployment["metadata"]["name"],
                                 "uid": deployment["metadata"]["uid"], "controller": True}]}},
            "replicasets.apps")
        self.add({"kind": "Pod", "metadata": {
            "name": pod, "namespace": deployment["metadata"]["namespace"],
            "labels": deployment["spec"]["selector"].get("matchLabels", {}),
            "ownerReferences": [{"kind": "ReplicaSet", "name": replicaset, "uid": rs_uid,
                                 "controller": True}]},
            "status": {"phase": "Running", "podIP": address}}, "pods")

    # Inputs: Prometheus active targets. Outputs: none. Purpose: replace the fake target list.
    def targets(self, targets):
        state = read_json(self.state_path)
        state["prometheus_targets"] = targets
        write_json(self.state_path, state)

    # Inputs: the packaged KubeRay-only example. Outputs: it resolves without data services,
    # storage, credentials or GPU, and fits its budget with the Operator request.
    def test_packaged_kuberay_example_is_kuberay_only(self):
        config = load_config(ROOT / "assets" / "environment.kuberay.example.json")
        self.assertTrue(config["kuberay"]["enabled"])
        self.assertEqual(config["derived"]["kuberay_namespace"], "models-dev-ray")
        self.assertEqual(config["derived"]["stages"], ["00-bootstrap"])
        self.assertEqual(config["derived"]["workloads"], [])
        for component in ("postgres", "kafka", "monitoring", "gpu"):
            self.assertFalse(config[component]["enabled"], component)
        self.assertEqual(config["storage"]["mode"], "reuse")
        self.assertGreaterEqual(config["budget"]["max_memory_requests_mib"], 128)
        contract = CLI.connection_contract(config)
        self.assertEqual(set(contract) - {"application_namespace", "service_account", "status"},
                         {"kuberay"})

    # Inputs: invalid KubeRay configurations. Outputs: entry-point rejection.
    def test_configuration_rejects_shared_or_unsupported_namespaces(self):
        for overrides in (
            {"kuberay": {"enabled": True, "namespace": "atlas-data"}},
            {"kuberay": {"enabled": True, "namespace": "kafka"}},
            {"kuberay": {"enabled": True, "namespace": "kube-ray"}},
            {"kuberay": {"enabled": True}, "application": {"namespace": NAMESPACE}},
            {"kuberay": {"enabled": True}, "monitoring": {"enabled": True},
             "kafka": {"enabled": False}},
            {"kuberay": {"enabled": "yes"}},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                values = {"kafka": {"enabled": False}, **overrides}
                self.configuration(**values)
        self.assertEqual(
            self.kuberay(kuberay={"enabled": True, "namespace": "models"})["derived"][
                "kuberay_namespace"], "models")

    # ----- Review findings -------------------------------------------------------------------

    # Inputs: component and expected message fragment. Outputs: the blocked report.
    # Purpose: prove a blocker fires before any create call and before an executable plan exists.
    def blocked_before_writes(self, message, component="kuberay"):
        plans = self.workspace / "plans" / "prerequisites"
        before = sorted(plans.glob("*.json")) if plans.exists() else []
        attempts = read_json(self.state_path)["attempts"]
        status, blocked = self.request(component)
        self.assertEqual(status, 2, blocked)
        self.assertIn(message, blocked["error"])
        self.assertEqual(read_json(self.state_path)["attempts"], attempts)
        self.assertEqual(sorted(plans.glob("*.json")) if plans.exists() else [], before)
        return blocked

    # Inputs: policy documents. Outputs: {name: spec}. Purpose: address generated policies by name.
    def policies(self, operator=None):
        return {item["metadata"]["name"]: item["spec"]
                for item in module._ray_namespace(self.config, operator)
                if item["kind"] == "NetworkPolicy"}

    # Finding 1: the Operator reaches the head's dashboard and Serve port; heads admit only it.
    def test_operator_and_head_policies_allow_serve_probe(self):
        self.kuberay()
        specs = self.policies()
        head = specs["atlas-ray-head-operator"]
        self.assertEqual(head["podSelector"], {"matchLabels": module.RAY_HEAD_LABELS})
        self.assertEqual(head["policyTypes"], ["Ingress"])
        self.assertEqual(head["ingress"], [{
            "from": [{
                "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": NAMESPACE}},
                "podSelector": {"matchLabels": module.KUBERAY_OPERATOR_LABELS},
            }],
            "ports": [{"port": 8265, "protocol": "TCP"}, {"port": 8000, "protocol": "TCP"}],
        }])
        egress = specs["atlas-kuberay-operator"]
        self.assertEqual(egress["podSelector"], {"matchLabels": module.KUBERAY_OPERATOR_LABELS})
        self.assertEqual(egress["egress"][1], {
            "to": [{"podSelector": {"matchLabels": module.RAY_HEAD_LABELS}}],
            "ports": [{"port": 8265, "protocol": "TCP"}, {"port": 8000, "protocol": "TCP"}],
        })
        # Worker Pods get no Operator port; client access to Serve is unchanged.
        self.assertEqual(specs["atlas-ray-nodes"]["ingress"],
                         [{"from": [{"podSelector": {"matchLabels": module.RAY_NODE_LABELS}}]}])
        clients = specs["atlas-ray-serve-clients"]
        self.assertEqual(clients["podSelector"], {"matchLabels": {"ray.io/serve": "true"}})
        self.assertEqual(clients["ingress"][0]["ports"], [{"port": 8000, "protocol": "TCP"}])
        # A reused Operator elsewhere is the only peer admitted; its egress stays with its owner.
        peer = {"namespace": "ray-system", "selector": {"matchLabels": {"app": "kuberay"}}}
        specs = self.policies(peer)
        self.assertNotIn("atlas-kuberay-operator", specs)
        self.assertEqual(
            specs["atlas-ray-head-operator"]["ingress"][0]["from"],
            [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "ray-system"}},
              "podSelector": {"matchLabels": {"app": "kuberay"}}}],
        )

    # Finding 2: every Go flag form and argument expansion; unresolved scopes block first.
    def test_watch_scope_forms_and_expansion(self):
        self.kuberay()

        def scope(arguments, env=None, namespace="ray-system"):
            container = {"name": "kuberay-operator", "image": "quay.io/kuberay/operator:v1.8.0",
                         "args": arguments, "env": env or []}
            return module._kuberay_scope({"metadata": {"namespace": namespace},
                                          "spec": {"template": {"spec": {"containers": [container]}}}})

        self.assertEqual(scope(["-watch-namespace", NAMESPACE])[0], [NAMESPACE])
        self.assertEqual(scope(["-watch-namespace=team-a,team-b"])[0], ["team-a", "team-b"])
        self.assertEqual(scope(["--watch-namespace", "x", "--watch-namespace=team-a"])[0], ["team-a"])
        self.assertEqual(scope(["--watch-namespace="])[0], ["*"])
        self.assertEqual(scope([])[0], ["*"])
        self.assertIsNone(scope(["-config", "/etc/kuberay/config.yaml"])[0])
        field = [{"name": "WATCH_NAMESPACE",
                  "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}}]
        self.assertEqual(scope(["--watch-namespace=$(WATCH_NAMESPACE)"], field, NAMESPACE)[0],
                         [NAMESPACE])
        self.assertEqual(scope(["--watch-namespace=$$(LITERAL),a"])[0], None)
        unresolved, reason = scope(["--watch-namespace=$(WATCH_NAMESPACE)"])
        self.assertIsNone(unresolved)
        self.assertIn("cannot be resolved", reason)

        # A variable that resolves to the Ray namespace makes that Operator the covering one.
        self.external(watch="$(WATCH_NAMESPACE)")
        state = read_json(self.state_path)
        container = state["objects"]["deployments.apps|ray-system|kuberay-operator"]["spec"][
            "template"]["spec"]["containers"][0]
        container["env"] = [{"name": "WATCH_NAMESPACE", "value": NAMESPACE}]
        write_json(self.state_path, state)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["kuberay"]["mode"], "reuse")
        self.assertEqual(plan["kuberay"]["watch_scope"], [NAMESPACE])
        # The same variable from a ConfigMap cannot be established: block before reuse or install.
        container["env"] = [{"name": "WATCH_NAMESPACE",
                             "valueFrom": {"configMapKeyRef": {"name": "c", "key": "k"}}}]
        write_json(self.state_path, state)
        self.blocked_before_writes("cannot be resolved")

        # A single-dash flag with a disjoint scope is not cluster-wide: install a namespaced
        # Operator that shares the matching CRDs.
        for flag in (["-watch-namespace", "team-a"], ["--watch-namespace=team-a"]):
            with self.subTest(flag=flag):
                self.setUp()
                self.kuberay()
                self.external(namespace="team-ray", watch="team-a")
                state = read_json(self.state_path)
                container = state["objects"]["deployments.apps|team-ray|kuberay-operator"]["spec"][
                    "template"]["spec"]["containers"][0]
                index = container["args"].index("--watch-namespace")
                container["args"][index:index + 2] = flag
                write_json(self.state_path, state)
                status, plan = self.request("kuberay")
                self.assertEqual(status, 0, plan)
                self.assertEqual(plan["kuberay"]["mode"], "install")
                self.assertIn("kuberay-crds", plan["reused"])

    # Finding 3: an external namespace without controls is reused unchanged and reported as
    # unverified in the plan summary, inspect, verify and the interface contract.
    def test_external_namespace_isolation_is_reported_unverified(self):
        self.kuberay()
        self.add({"kind": "Namespace", "metadata": {"name": NAMESPACE, "labels": {"team": "ml"}}})
        self.external(namespace=NAMESPACE, watch=NAMESPACE)
        objects = self.objects()
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["changes"], [])
        isolation = plan["kuberay"]["isolation"]
        self.assertEqual(isolation["state"], "external-unverified")
        self.assertIn("pod-security.kubernetes.io/enforce", isolation["findings"][0])
        self.assertIn("no NetworkPolicy denies all", isolation["findings"][1])
        import summary
        args = CLI.arguments(["--config", str(self.source), "--workspace", str(self.workspace),
                              "prerequisites", "--component", "kuberay"])
        text = summary.render(summary.summarize(args, plan))
        self.assertIn("Ray namespace isolation: external-unverified", text)
        self.assertIn("externally owned and its isolation is unverified", text)
        interfaces = read_json(self.workspace / "reports" / "interfaces.json")
        self.assertEqual(interfaces["kuberay"]["isolation"]["state"], "external-unverified")
        inventory = runtime.inspect(self.config, self.workspace)
        check = next(item for item in inventory["checks"] if item["name"] == "kuberay_installation")
        self.assertEqual(check["status"], "pass")
        self.assertEqual(check["detail"]["isolation"]["state"], "external-unverified")
        with patch.object(runtime, "GPU_REGISTRATION_RETRIES", 0):
            report = runtime.verify(self.config, self.workspace)
        entry = next(item for item in report["acceptance_checks"]
                     if item["name"] == "kuberay_namespace_isolation")
        self.assertEqual(entry["status"], "pending")
        self.assertEqual(entry["detail"]["state"], "external-unverified")
        # The foreign namespace was never changed.
        self.assertEqual(self.objects(), objects)
        self.assertEqual(read_json(self.state_path)["attempts"], 0)
        # With restricted Pod Security and a default deny, the same namespace is verified.
        self.add({"kind": "Namespace", "metadata": {"name": NAMESPACE, "labels": {
            "team": "ml", "pod-security.kubernetes.io/enforce": "restricted"}}})
        self.add({"kind": "NetworkPolicy", "metadata": {"name": "deny", "namespace": NAMESPACE},
                  "spec": {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]}})
        status, plan = self.request("kuberay")
        self.assertEqual(plan["kuberay"]["isolation"]["state"], "external-verified")

    # Finding 4: weakened owned isolation is drift before writes and in readiness reports;
    # equivalent API representations are accepted.
    def test_owned_isolation_drift_is_detected(self):
        self.kuberay()
        self.install("kuberay")
        clean = read_json(self.state_path)
        key = f"{POLICY}|{NAMESPACE}|atlas-dns"
        # API representation: omitted TCP protocol and a string port remain equivalent.
        state = deepcopy(clean)
        rule = state["objects"][f"{POLICY}|{NAMESPACE}|atlas-ray-head-operator"]["spec"]["ingress"][0]
        rule["ports"] = [{"port": "8265"}, {"port": 8000}]
        write_json(self.state_path, state)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["changes"], [])
        weakened = {
            "removed restricted label": lambda objects: objects[f"namespaces||{NAMESPACE}"][
                "metadata"]["labels"].pop("pod-security.kubernetes.io/enforce"),
            "allow-all egress rule": lambda objects: objects[key]["spec"]["egress"].append({}),
            "broadened peer": lambda objects: objects[f"{POLICY}|{NAMESPACE}|atlas-ray-nodes"][
                "spec"]["egress"][0]["to"][0].update(namespaceSelector={}),
            "added allow-all policy": lambda objects: objects.update({
                f"{POLICY}|{NAMESPACE}|open": {
                    "kind": "NetworkPolicy", "metadata": {"name": "open", "namespace": NAMESPACE},
                    "spec": {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{}]}}}),
        }
        for name, change in weakened.items():
            with self.subTest(change=name):
                state = deepcopy(clean)
                change(state["objects"])
                write_json(self.state_path, state)
                self.blocked_before_writes("isolation drifted")
                inventory = runtime.inspect(self.config, self.workspace)
                check = next(item for item in inventory["checks"]
                             if item["name"] == "kuberay_installation")
                self.assertEqual(check["status"], "blocked")
                self.assertEqual(check["detail"]["isolation"]["state"], "drift")
                with patch.object(runtime, "GPU_REGISTRATION_RETRIES", 0):
                    report = runtime.verify(self.config, self.workspace)
                found = {item["name"]: item for item in report["checks"]}
                self.assertEqual(found["kuberay_namespace"]["status"], "blocked")
                entry = next(item for item in report["acceptance_checks"]
                             if item["name"] == "kuberay_namespace_isolation")
                self.assertEqual(entry["status"], "fail")
        # Partial-install recovery also refuses a namespace that lost its restricted label.
        self.setUp()
        self.kuberay()
        status, plan = self.request("kuberay")
        state = read_json(self.state_path)
        state["fail_at"] = 3
        write_json(self.state_path, state)
        self.assertEqual(self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")[0], 2)
        state = read_json(self.state_path)
        del state["fail_at"]
        state["objects"][f"namespaces||{NAMESPACE}"]["metadata"]["labels"].pop(
            "pod-security.kubernetes.io/enforce")
        write_json(self.state_path, state)
        self.blocked_before_writes("Pod Security label")

    # Finding 5: the external Operator's full LabelSelector, including expression-only selectors.
    def test_external_selector_keeps_label_expressions(self):
        expressions = [{"key": "tier", "operator": "In", "values": ["control"]}]
        for selector in (
            {"matchLabels": {"app": "kuberay"}, "matchExpressions": expressions},
            {"matchExpressions": expressions},
        ):
            with self.subTest(selector=selector):
                self.setUp()
                self.kuberay()
                self.external()
                state = read_json(self.state_path)
                state["objects"]["deployments.apps|ray-system|kuberay-operator"]["spec"][
                    "selector"] = selector
                write_json(self.state_path, state)
                status, plan = self.request("kuberay")
                self.assertEqual(status, 0, plan)
                self.request("kuberay", "--plan-id", plan["plan_id"], "--execute")
                peer = read_json(self.state_path)["objects"][
                    f"{POLICY}|{NAMESPACE}|atlas-ray-head-operator"]["spec"]["ingress"][0]["from"]
                self.assertEqual(peer, [{
                    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "ray-system"}},
                    "podSelector": selector,
                }])
        # An empty selector would admit every Pod in the Operator namespace.
        self.setUp()
        self.kuberay()
        self.external()
        state = read_json(self.state_path)
        state["objects"]["deployments.apps|ray-system|kuberay-operator"]["spec"]["selector"] = {}
        write_json(self.state_path, state)
        self.blocked_before_writes("empty selector")

    # Finding 6: a reused Operator inside the owned Ray namespace keeps scoped API and head access,
    # or the plan blocks before the namespace default deny is created.
    def test_reused_operator_inside_owned_namespace_keeps_connectivity(self):
        self.kuberay()
        namespace = next(item for item in module._documents(self.config, "kuberay")
                         if item["kind"] == "Namespace")
        self.add(namespace)
        self.external(namespace=NAMESPACE, watch=NAMESPACE)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["kuberay"]["mode"], "reuse")
        self.assertIn((POLICY, NAMESPACE, "atlas-kuberay-operator"), references(plan["changes"]))
        review = read_json(Path(plan["review"]))
        policy = next(change["document"] for change in review["snapshot"]["changes"]
                      if change["reference"]["name"] == "atlas-kuberay-operator")
        self.assertEqual(policy["spec"]["podSelector"],
                         {"matchLabels": module.KUBERAY_OPERATOR_LABELS})
        self.assertEqual([peer["ipBlock"]["cidr"] for peer in policy["spec"]["egress"][0]["to"]],
                         ["10.96.0.1/32", "192.168.49.2/32"])
        self.assertNotIn({}, policy["spec"]["egress"])
        cases = {
            "cluster-wide": ("watch", None, "beyond the Ray namespace"),
            "other namespaces": ("watch", f"{NAMESPACE},team-a", "beyond the Ray namespace"),
            "webhooks": ("env", [{"name": "ENABLE_WEBHOOKS", "value": "true"}], "webhooks"),
            "no API addresses": ("cidrs", [], "network.api_server_cidrs"),
        }
        for name, (kind, value, message) in cases.items():
            with self.subTest(case=name):
                self.setUp()
                self.kuberay(**({"network": {"api_server_cidrs": value}} if kind == "cidrs" else {}))
                self.add(namespace)
                self.external(namespace=NAMESPACE, watch=value if kind == "watch" else NAMESPACE)
                if kind == "env":
                    state = read_json(self.state_path)
                    state["objects"][f"deployments.apps|{NAMESPACE}|kuberay-operator"]["spec"][
                        "template"]["spec"]["containers"][0]["env"] = value
                    write_json(self.state_path, state)
                self.blocked_before_writes(message)
                self.assertNotIn(f"{POLICY}|{NAMESPACE}|atlas-default-deny",
                                 read_json(self.state_path)["objects"])

    # Finding 7: an environment-labeled covering Deployment with another identity is drift.
    def test_unexpected_owned_operator_identity_blocks(self):
        for namespace, name in ((NAMESPACE, "kuberay-operator-2"), ("ray-system", "kuberay-operator")):
            with self.subTest(namespace=namespace, name=name):
                self.setUp()
                self.kuberay()
                deployment = next(item for item in module._documents(self.config, "kuberay")
                                  if item["kind"] == "Deployment")
                deployment["metadata"].update(name=name, namespace=namespace)
                self.add(deployment)
                self.blocked_before_writes(f"Deployment {namespace}/{name} carries this environment")
                deployments = [key for key in read_json(self.state_path)["objects"]
                               if key.startswith("deployments.apps|")]
                self.assertEqual(deployments, [f"deployments.apps|{namespace}|{name}"])

    # Finding 8: shared CRDs compare their validation schemas exactly.
    def test_shared_crd_schema_is_compared_exactly(self):
        self.kuberay()
        self.external(namespace="team-ray", watch="team-a")
        state = read_json(self.state_path)
        crd = state["objects"][f"{CRD}||rayservices.ray.io"]["spec"]
        # Harmless API defaults outside the validation schema are accepted.
        crd["conversion"] = {"strategy": "None"}
        crd["versions"][0]["deprecated"] = False
        write_json(self.state_path, state)
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertIn("kuberay-crds", plan["reused"])
        # An extra live validation rule changes what the API accepts and blocks sharing.
        crd["versions"][0]["schema"]["openAPIV3Schema"]["x-kubernetes-validations"] = [
            {"rule": "size(self.metadata.name) < 20", "message": "short names only"}
        ]
        write_json(self.state_path, state)
        self.blocked_before_writes("schema differs from the packaged")

    # Finding 9: digest-qualified images are judged by digest only.
    def test_digest_qualified_images_require_a_known_digest(self):
        pinned = module.VERSIONS["images"]["kuberay_operator"]["reference"]
        digest = pinned.split("@")[1]
        arm64 = module.VERSIONS["images"]["kuberay_operator"]["platform_digests"]["linux/arm64"]
        accepted = (pinned, f"quay.io/kuberay/operator@{digest}", f"quay.io/kuberay/operator@{arm64}",
                    "quay.io/kuberay/operator:v1.8.2")
        for image in accepted:
            with self.subTest(image=image):
                self.setUp()
                self.kuberay()
                self.external(image=image)
                status, plan = self.request("kuberay")
                self.assertEqual(status, 0, plan)
                self.assertEqual(plan["reused"], ["kuberay-operator"])
        self.setUp()
        self.kuberay()
        self.external(image="quay.io/kuberay/operator:v1.8.0@sha256:" + "0" * 64)
        self.blocked_before_writes("unknown digest")

    # Finding 11: the quick start applies the bootstrap Serve client egress before verify.
    def test_readme_quick_start_orders_bootstrap_before_verify(self):
        text = (ROOT / "README.md").read_text()
        section = text[text.index("### Prepare KubeRay for a model project"):]
        section = section[: section.index("To use the project through an agent")]
        steps = [
            "prerequisites --component kuberay\n",
            "prerequisites --component kuberay --plan-id PREREQUISITE_PLAN_ID --execute",
            "plan --stage 00-bootstrap\n",
            "apply --stage 00-bootstrap --plan-id BOOTSTRAP_PLAN_ID\n",
            "apply --stage 00-bootstrap --plan-id BOOTSTRAP_PLAN_ID --execute",
            " verify\n",
        ]
        positions = [section.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("Serve client egress", section)
        args = CLI.arguments(["--config", "c.json", "--workspace", "/tmp/w", "apply", "--stage",
                              "00-bootstrap", "--plan-id", "BOOTSTRAP_PLAN_ID", "--execute"])
        self.assertEqual((args.action, args.stage, args.execute), ("apply", "00-bootstrap", True))

    # Finding 12: the packaged image index matters only for a managed installation.
    def test_packaged_image_platform_applies_only_to_managed_install(self):
        def unsupported_node():
            state = read_json(self.state_path)
            state["objects"]["nodes||minikube"]["status"]["nodeInfo"]["architecture"] = "ppc64le"
            write_json(self.state_path, state)

        self.kuberay()
        unsupported_node()
        self.external()
        status, plan = self.request("kuberay")
        self.assertEqual(status, 0, plan)
        self.assertEqual(plan["kuberay"]["mode"], "reuse")
        inventory = read_json(self.workspace / "reports" / "inventory.json")
        check = next(item for item in inventory["checks"] if item["name"] == "image_platforms")
        self.assertEqual(check["status"], "pass")
        self.assertEqual(check["detail"]["unsupported_images"], {})

        self.setUp()
        self.kuberay()
        unsupported_node()
        self.blocked_before_writes("Foundational inspection is blocked")
        inventory = read_json(self.workspace / "reports" / "inventory.json")
        check = next(item for item in inventory["checks"] if item["name"] == "image_platforms")
        self.assertEqual(check["status"], "blocked")
        self.assertEqual(check["detail"]["unsupported_images"], {"kuberay_operator": ["linux/ppc64le"]})
        # Other selected components keep their architecture checks during a KubeRay reuse plan.
        self.assertIn("strimzi_operator", runtime._required_images(
            {**self.config, "kafka": {**self.config["kafka"], "enabled": True}}, False))


if __name__ == "__main__":
    unittest.main()
