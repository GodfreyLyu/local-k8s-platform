"""Purpose: plan missing platform prerequisites and create only the reviewed resources or packages."""

import datetime as dt
import json
import os
import re
import shutil
import socket
import sys
from copy import deepcopy
from fractions import Fraction
from pathlib import Path

import runtime
from config import memory_mib
from io_utils import read_json, run, sha256, write_json

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "assets" / "prerequisites"
VERSIONS = read_json(ROOT / "assets" / "infra" / "versions.json")
# Creation order: namespace isolation exists before any workload starts in the namespace.
RESOURCES = {
    "Namespace": "namespaces",
    "NetworkPolicy": "networkpolicies.networking.k8s.io",
    "CustomResourceDefinition": "customresourcedefinitions.apiextensions.k8s.io",
    "ClusterRole": "clusterroles.rbac.authorization.k8s.io",
    "ClusterRoleBinding": "clusterrolebindings.rbac.authorization.k8s.io",
    "Role": "roles.rbac.authorization.k8s.io",
    "RoleBinding": "rolebindings.rbac.authorization.k8s.io",
    "ServiceAccount": "serviceaccounts",
    "ConfigMap": "configmaps",
    "Deployment": "deployments.apps",
    "Service": "services",
    "Prometheus": "prometheuses.monitoring.coreos.com",
}
READY_TIMEOUT_SECONDS = 600
ORDER = {kind: index for index, kind in enumerate(RESOURCES)}
CRDS = {
    "strimzi": [
        "kafkas.kafka.strimzi.io",
        "kafkanodepools.kafka.strimzi.io",
        "kafkatopics.kafka.strimzi.io",
        "kafkausers.kafka.strimzi.io",
    ],
    "monitoring": [
        "podmonitors.monitoring.coreos.com",
        "prometheusrules.monitoring.coreos.com",
        "prometheuses.monitoring.coreos.com",
    ],
    # A model project deploys RayService, which creates RayCluster objects.
    "kuberay": ["rayservices.ray.io", "rayclusters.ray.io"],
}
# Image path and container name that identify each Operator during cluster-wide discovery.
OPERATOR_IMAGES = {
    "strimzi": "strimzi/operator",
    "monitoring": "prometheus-operator",
    "kuberay": "kuberay/operator",
}
OPERATOR_CONTAINERS = {"monitoring": "prometheus-operator", "kuberay": "kuberay-operator"}
# Reuse accepts the packaged minor release; v1.8 is the first that keeps Ray 2.61 auth working.
KUBERAY_COMPATIBLE = r"v1\.8\.[0-9]+"
KUBERAY_OPERATOR_LABELS = {
    "app.kubernetes.io/name": "kuberay-operator",
    "app.kubernetes.io/instance": "kuberay-operator",
}
KUBERAY_DEPLOYMENT = "kuberay-operator"
RAY_NODE_LABELS = {"ray.io/is-ray-node": "yes"}
RAY_HEAD_LABELS = {"ray.io/is-ray-node": "yes", "ray.io/node-type": "head"}
POD_SECURITY_LABELS = {"pod-security.kubernetes.io/enforce": "restricted"}
RAY_DASHBOARD_PORT = 8265
KUBERAY_METRICS_PORT = 8080


# Inputs: Kubernetes document. Outputs: resource, name and optional namespace.
# Purpose: address only the packaged resource kinds. Dependencies: RESOURCES.
def _reference(document):
    metadata = document["metadata"]
    return {
        "resource": RESOURCES[document["kind"]],
        "name": metadata["name"],
        "namespace": metadata.get("namespace"),
    }


# Inputs: live object and desired subset. Outputs: whether all desired fields match.
# Purpose: allow API defaults without accepting drift in owned installation resources. Dependencies: JSON values.
def _matches(live, desired):
    if isinstance(desired, dict):
        return isinstance(live, dict) and all(
            key in live and _matches(live[key], value) for key, value in desired.items()
        )
    if isinstance(desired, list):
        return (
            isinstance(live, list)
            and len(live) == len(desired)
            and all(_matches(actual, expected) for actual, expected in zip(live, desired))
        )
    return live == desired


# Inputs: live resource and desired manifest. Outputs: whether the desired fields match.
# Purpose: compare Deployment env values after API serialization. Dependencies: Kubernetes EnvVar defaults.
def _matches_document(live, desired):
    if desired["kind"] == "NetworkPolicy":
        # A subset match would accept added rules or peers that widen access, so policies compare
        # exactly after normalizing API defaults.
        return _policy_spec(live.get("spec", {})) == _policy_spec(desired["spec"])
    if desired["kind"] == "Deployment":
        live, desired = deepcopy(live), deepcopy(desired)
        pod_spec = live.get("spec", {}).get("template", {}).get("spec", {})
        for container in pod_spec.get("containers", []) + pod_spec.get("initContainers", []):
            for entry in container.get("env", []):
                # Kubernetes omits empty literals. A source supplies a separate value.
                if entry.get("valueFrom") is None:
                    entry.setdefault("value", "")
                else:
                    entry.pop("value", None)
        # The API server stores canonical quantities, for example 1000m as 1.
        for document in (live, desired):
            spec = document.get("spec", {}).get("template", {}).get("spec", {})
            for container in spec.get("containers", []) + spec.get("initContainers", []):
                for group in container.get("resources", {}).values():
                    if isinstance(group, dict):
                        for key, value in group.items():
                            group[key] = _quantity(value)
    return _matches(live, desired)


# Inputs: NetworkPolicy spec. Outputs: canonical spec. Purpose: remove only representation
# differences the API server may introduce: omitted port protocols default to TCP, port numbers may
# round-trip as strings, and empty selector terms or ipBlock exceptions are equivalent to absence.
# Any added rule, peer, or port still changes the result. Dependencies: networking.k8s.io/v1.
def _policy_spec(spec):
    def canonical(value, key=None):
        if isinstance(value, dict):
            result = {
                name: canonical(item, name)
                for name, item in value.items()
                if not (name in {"matchLabels", "matchExpressions", "except"} and not item)
            }
            if key == "ports" or "port" in result or "protocol" in result:
                result.setdefault("protocol", "TCP")
                if isinstance(result.get("port"), str) and result["port"].isdigit():
                    result["port"] = int(result["port"])
            return result
        if isinstance(value, list):
            return [canonical(item, key) for item in value]
        return value

    result = canonical(deepcopy(spec))
    result.setdefault("podSelector", {})
    # Kubernetes defaults policyTypes from the rules present; the reviewed specs always set it.
    result["policyTypes"] = sorted(result.get("policyTypes") or (
        ["Ingress"] + (["Egress"] if result.get("egress") else [])
    ))
    for direction in ("ingress", "egress"):
        if not result.get(direction):
            result.pop(direction, None)
    return result


# Inputs: Kubernetes quantity string. Outputs: exact numeric value, or the input if unparseable.
# Purpose: compare equivalent quantities after API canonicalization. Dependencies: Kubernetes suffixes.
def _quantity(value):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(m|k|M|G|T|Ki|Mi|Gi|Ti)?", str(value))
    if not match:
        return value
    scale = {
        None: 1,
        "m": Fraction(1, 1000),
        "k": 10**3,
        "M": 10**6,
        "G": 10**9,
        "T": 10**12,
        "Ki": 2**10,
        "Mi": 2**20,
        "Gi": 2**30,
        "Ti": 2**40,
    }[match[2]]
    return Fraction(match[1]) * scale


# Inputs: live object and resolved configuration. Outputs: whether this environment owns it.
# Purpose: distinguish reuse from recovery of our own partial installation. Dependencies: ownership labels.
def _owned(item, config):
    metadata = item.get("metadata", {})
    return not metadata.get("ownerReferences") and _matches(
        metadata.get("labels", {}), config["derived"]["labels"]
    )


# Inputs: live object. Outputs: stable identity and content evidence without status.
# Purpose: bind reused resources to a review while ignoring controller progress. Dependencies: SHA-256.
def _observation(item):
    metadata = item["metadata"]
    content = {key: value for key, value in item.items() if key not in {"metadata", "status"}}
    content["metadata"] = {
        key: metadata.get(key)
        for key in (
            "name",
            "namespace",
            "uid",
            "labels",
            "ownerReferences",
        )
    }
    return {"uid": metadata.get("uid"), "sha256": runtime._digest(content)}


# Inputs: a controller object. Outputs: whether the current nonzero replica set is available.
# Purpose: reject stale or scaled-down controllers. Dependencies: Kubernetes rollout status fields.
def controller_ready(item):
    replicas = item.get("spec", {}).get("replicas", 1)
    status = item.get("status", {})
    keys = ("readyReplicas", "updatedReplicas") + (
        ("availableReplicas",) if item.get("kind") == "Deployment" else ()
    )
    return (
        replicas > 0
        and all(status.get(key, 0) >= replicas for key in keys)
        and status.get("observedGeneration", 0) >= item["metadata"].get("generation", 1)
    )


# Inputs: container and long flag name. Outputs: its value or the default.
# Purpose: read both common argument forms from existing operators. Dependencies: argv-style container args.
def _flag(container, name, default=None):
    arguments = container.get("args", [])
    for index, argument in enumerate(arguments):
        if argument.startswith(name + "="):
            return argument.split("=", 1)[1]
        if argument == name:
            return arguments[index + 1] if index + 1 < len(arguments) else ""
    return default


# Inputs: one Deployment object. Outputs: whether a Strimzi custom resource manages it.
# Purpose: keep Kafka operands out of operator detection. Dependencies: Strimzi labels and owner references.
def _strimzi_operand(item):
    metadata = item.get("metadata", {})
    return "strimzi.io/cluster" in (metadata.get("labels") or {}) or any(
        owner.get("apiVersion", "").startswith("kafka.strimzi.io/")
        for owner in metadata.get("ownerReferences") or []
    )


# Inputs: one container and selected component. Outputs: whether it runs that component's Operator.
# Purpose: share one identification rule across discovery and checks. Dependencies: OPERATOR_IMAGES.
def _runs_operator(container, component):
    name = OPERATOR_CONTAINERS.get(component)
    return OPERATOR_IMAGES[component] in container.get("image", "") or (
        name is not None and container.get("name") == name
    )


# Inputs: all Deployment objects and selected component. Outputs: matching operator Deployments.
# Purpose: detect installations outside the configured namespace before creating a duplicate. Dependencies: image/name conventions.
def _operators(deployments, component):
    return [
        item
        for item in deployments
        # Strimzi runs its per-cluster operands (entity, topic and user operators) from the same
        # image; they belong to a Kafka resource and are not cluster operators.
        if not _strimzi_operand(item)
        and any(
            _runs_operator(container, component)
            for container in item.get("spec", {})
            .get("template", {})
            .get("spec", {})
            .get("containers", [])
        )
    ]


# Inputs: operator candidates, component, resolved config and readiness requirement. Outputs: one compatible Deployment.
# Purpose: enforce the Kafka namespace/version and the monitoring watch scope. Dependencies: live Deployment specs.
def _operator(candidates, component, config, ready=True):
    if len(candidates) != 1:
        raise RuntimeError(
            f"{component}: exactly one compatible Operator is required; found {len(candidates)}."
        )
    item = candidates[0]
    namespace = config["kafka" if component == "strimzi" else "monitoring"]["namespace"]
    containers = item["spec"]["template"]["spec"]["containers"]
    if component == "strimzi":
        pinned = VERSIONS["images"]["strimzi_operator"]["reference"]
        accepted = {
            pinned,
            pinned.split("@")[0],
            "quay.io/strimzi/operator@" + pinned.split("@")[1],
        }
        containers = [container for container in containers if container.get("image") in accepted]
        valid = item["metadata"].get("namespace") == namespace and len(containers) == 1
        environment = (
            {entry["name"]: entry for entry in containers[0].get("env", [])} if containers else {}
        )
        watched = environment.get("STRIMZI_NAMESPACE", {})
        valid = valid and (
            namespace in watched.get("value", "").split(",")
            or watched.get("value") == "*"
            or watched.get("valueFrom", {}).get("fieldRef", {}).get("fieldPath")
            == "metadata.namespace"
        )
    else:
        containers = [
            container
            for container in containers
            if "prometheus-operator" in container.get("image", "")
        ]
        valid = len(containers) == 1
        if valid:
            for name in ("--namespaces", "--prometheus-instance-namespaces"):
                watched = _flag(containers[0], name)
                valid = valid and (watched is None or namespace in watched.split(","))
            valid = valid and namespace not in _flag(containers[0], "--deny-namespaces", "").split(
                ","
            )
    if not valid or ready and not controller_ready(item):
        raise RuntimeError(
            f"{component}: Operator version, namespace, watch scope or readiness is incompatible."
        )
    return item


# Inputs: resolved config and component. Outputs: established CRDs serving the required v1 API.
# Purpose: prove API compatibility independently of an Operator image. Dependencies: kubectl GET.
def _crds(config, component):
    result = []
    for name in CRDS[component]:
        item = runtime._get(config, RESOURCES["CustomResourceDefinition"], name)
        if (
            not item
            or not runtime._condition(item, "Established")
            or not any(
                version["name"] == "v1" and version.get("served") is True
                for version in item["spec"].get("versions", [])
            )
        ):
            raise RuntimeError(f"{component}: {name} must be Established and serve v1.")
        result.append(item)
    return result


# Inputs: Kubernetes label selector and labels. Outputs: whether the selector matches.
# Purpose: verify existing Prometheus selectors against the planned monitors and rules. Dependencies: standard selector operators.
def _selects(selector, labels):
    if selector is None or not _matches(labels, selector.get("matchLabels", {})):
        return False
    for expression in selector.get("matchExpressions", []):
        key, operation = expression["key"], expression["operator"]
        present, value = key in labels, labels.get(key)
        values = expression.get("values", [])
        if not {
            "In": present and value in values,
            "NotIn": not present or value not in values,
            "Exists": present,
            "DoesNotExist": not present,
        }.get(operation, False):
            return False
    return True


# Inputs: resolved config. Outputs: compatible Prometheus or None.
# Purpose: avoid creating a second instance when an existing one has incompatible selectors. Dependencies: Prometheus and namespace GETs.
def _prometheus(config):
    namespace = config["monitoring"]["namespace"]
    items = runtime._get(config, RESOURCES["Prometheus"], namespace=namespace)["items"]
    ns = runtime._get(config, "namespaces", namespace) or {}
    labels = {**config["derived"]["labels"], "release": config["monitoring"]["release"]}
    matching = []
    for item in items:
        spec = item["spec"]
        if not spec.get("paused", False) and all(
            _selects(spec.get(selector), labels)
            and (
                spec.get(scope) is None
                or _selects(spec[scope], ns.get("metadata", {}).get("labels", {}))
            )
            for selector, scope in (
                ("podMonitorSelector", "podMonitorNamespaceSelector"),
                ("ruleSelector", "ruleNamespaceSelector"),
            )
        ):
            matching.append(item)
    if items and len(matching) != 1:
        raise RuntimeError(
            "monitoring: existing Prometheus selectors are incompatible or ambiguous; no second instance will be created."
        )
    return matching[0] if matching else None


# Inputs: resolved config and existing Prometheus. Outputs: its Ready StatefulSet.
# Purpose: verify actual Prometheus Pods carry the labels used by network policies. Dependencies: live StatefulSet/Pod GETs.
def _prometheus_ready(config, item):
    namespace, name = item["metadata"]["namespace"], item["metadata"]["name"]
    statefulset = runtime._get(config, "statefulsets.apps", "prometheus-" + name, namespace)
    pods = runtime._get(config, "pods", namespace=namespace)["items"]
    ready = [
        pod
        for pod in pods
        if pod["metadata"].get("labels", {}).get("prometheus") == name
        and _matches(pod["metadata"].get("labels", {}), config["monitoring"]["pod_labels"])
        and runtime._condition(pod)
    ]
    if (
        not statefulset
        or not controller_ready(statefulset)
        or len(ready) < item["spec"].get("replicas", 1)
    ):
        raise RuntimeError("monitoring: Prometheus rollout or configured Pod labels are not ready.")
    return statefulset


# Inputs: resolved config and cluster component. Outputs: verified installation objects.
# Purpose: share strict dependency checks with ordinary platform inspection. Dependencies: read-only Kubernetes API access.
def installed(config, component):
    if component == "kuberay":
        status, objects = kuberay_status(config)
        if status["blockers"]:
            raise RuntimeError("kuberay: " + "; ".join(status["blockers"]))
        return objects
    deployments = runtime._get(config, "deployments.apps", all_namespaces=True)["items"]
    operator = _operator(_operators(deployments, component), component, config)
    objects = [operator, *_crds(config, component)]
    if component == "monitoring":
        prometheus = _prometheus(config)
        if prometheus is None:
            raise RuntimeError(
                "monitoring: a Prometheus instance is required; prepare prerequisites first."
            )
        objects.extend([prometheus, _prometheus_ready(config, prometheus)])
    return objects


# Inputs: resolved config, NetworkPolicy name and spec. Outputs: one owned policy in the Ray namespace.
# Purpose: keep every Ray isolation rule addressable and ownership-labeled. Dependencies: derived labels.
def _ray_policy(config, name, spec):
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": f"{config['environment_id']}-{name}",
            "namespace": config["derived"]["kuberay_namespace"],
            "labels": {
                **config["derived"]["labels"],
                "local-k8s-platform/prerequisite": "kuberay",
            },
        },
        "spec": spec,
    }


# Inputs: Kubernetes LabelSelector. Outputs: the same selector with only non-empty terms, or None.
# Purpose: keep matchLabels and matchExpressions together; an empty selector would select every Pod.
# Dependencies: Kubernetes LabelSelector semantics.
def _selector(selector):
    result = {
        key: deepcopy(selector[key])
        for key in ("matchLabels", "matchExpressions")
        if (selector or {}).get(key)
    }
    return result or None


# Inputs: resolved config. Outputs: the packaged Operator peer. Purpose: name the Operator this
# environment installs in the Ray namespace. Dependencies: packaged Deployment selector labels.
def _managed_peer(config):
    return {
        "namespace": config["derived"]["kuberay_namespace"],
        "selector": {"matchLabels": dict(KUBERAY_OPERATOR_LABELS)},
    }


# Inputs: resolved config and an Operator peer {namespace, selector}, or None for the packaged
# Operator. Outputs: the Ray namespace and its NetworkPolicies. Purpose: isolate future Ray Pods:
# they reach each other and DNS only; head Pods accept dashboard and Serve probes from the
# Operator; Serve Pods accept HTTP from labeled clients. Dependencies: KubeRay v1.8 Pod labels.
def _ray_namespace(config, operator=None):
    derived, network = config["derived"], config["network"]
    namespace = derived["kuberay_namespace"]
    peer = operator or _managed_peer(config)
    serve_port = derived["ray_serve_port"]
    dns = {
        "to": [
            {
                "namespaceSelector": {
                    "matchLabels": {"kubernetes.io/metadata.name": network["dns_namespace"]}
                },
                "podSelector": {"matchLabels": network["dns_labels"]},
            }
        ],
        "ports": [{"port": 53, "protocol": "UDP"}, {"port": 53, "protocol": "TCP"}],
    }
    ray_nodes = {"podSelector": {"matchLabels": RAY_NODE_LABELS}}
    # The namespace and Pod selectors share one peer, so both must match.
    operator_peer = {
        "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": peer["namespace"]}},
        "podSelector": deepcopy(peer["selector"]),
    }
    # KubeRay v1.8 reads the dashboard and probes the head's Serve port before it labels the head
    # as a Serve endpoint, so both ports are open to the Operator only.
    head_ports = [
        {"port": RAY_DASHBOARD_PORT, "protocol": "TCP"},
        {"port": serve_port, "protocol": "TCP"},
    ]
    clients = [
        {
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": name}},
            "podSelector": {"matchLabels": {derived["ray_serve_access_label"]: "true"}},
        }
        for name in (config["application"]["namespace"], derived["validation_namespace"])
    ]
    documents = [
        {
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {
                "name": namespace,
                "labels": {
                    **derived["labels"],
                    "local-k8s-platform/prerequisite": "namespace",
                    # KubeRay copies the Ray container's securityContext to the Pods it injects.
                    **POD_SECURITY_LABELS,
                },
            },
        },
        _ray_policy(
            config, "default-deny", {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]}
        ),
        _ray_policy(config, "dns", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [dns]}),
        _ray_policy(
            config,
            "ray-nodes",
            {
                "podSelector": {"matchLabels": RAY_NODE_LABELS},
                "policyTypes": ["Ingress", "Egress"],
                "ingress": [{"from": [ray_nodes]}],
                "egress": [{"to": [ray_nodes]}],
            },
        ),
        _ray_policy(
            config,
            "ray-head-operator",
            {
                "podSelector": {"matchLabels": RAY_HEAD_LABELS},
                "policyTypes": ["Ingress"],
                "ingress": [{"from": [operator_peer], "ports": head_ports}],
            },
        ),
        _ray_policy(
            config,
            "ray-serve-clients",
            {
                "podSelector": {"matchLabels": {"ray.io/serve": "true"}},
                "policyTypes": ["Ingress"],
                "ingress": [
                    {"from": clients, "ports": [{"port": serve_port, "protocol": "TCP"}]}
                ],
            },
        ),
    ]
    if peer["namespace"] != namespace:
        # An Operator in another namespace keeps its owner's egress rules.
        return documents
    egress = [
        {"to": [{"podSelector": {"matchLabels": RAY_HEAD_LABELS}}], "ports": deepcopy(head_ports)}
    ]
    # An egress rule with an empty peer list would allow every destination, so it is omitted;
    # planning blocks until the API server addresses are configured.
    if network["api_server_cidrs"]:
        egress.insert(
            0,
            {
                "to": [{"ipBlock": {"cidr": cidr}} for cidr in network["api_server_cidrs"]],
                "ports": [{"port": 443, "protocol": "TCP"}, {"port": 8443, "protocol": "TCP"}],
            },
        )
    documents.append(
        _ray_policy(
            config,
            "kuberay-operator",
            {
                "podSelector": deepcopy(peer["selector"]),
                "policyTypes": ["Egress"],
                "egress": egress,
            },
        )
    )
    if config["monitoring"]["enabled"]:
        # A separate object, so enabling monitoring later adds a policy instead of changing one.
        monitoring = config["monitoring"]
        documents.append(
            _ray_policy(
                config,
                "kuberay-metrics",
                {
                    "podSelector": deepcopy(peer["selector"]),
                    "policyTypes": ["Ingress"],
                    "ingress": [
                        {
                            "from": [
                                {
                                    "namespaceSelector": {
                                        "matchLabels": {
                                            "kubernetes.io/metadata.name": monitoring["namespace"]
                                        }
                                    },
                                    "podSelector": {"matchLabels": monitoring["pod_labels"]},
                                }
                            ],
                            "ports": [{"port": KUBERAY_METRICS_PORT, "protocol": "TCP"}],
                        }
                    ],
                },
            )
        )
    return documents


# Inputs: a KubeRay Operator Deployment. Outputs: its Operator container.
# Purpose: read flags and image from the right container of a multi-container Pod. Dependencies: _runs_operator.
def _kuberay_container(item):
    return next(
        container
        for container in item["spec"]["template"]["spec"]["containers"]
        if _runs_operator(container, "kuberay")
    )


# Inputs: argument list and flag name. Outputs: every value given for that flag, in order.
# Purpose: read Go flags in all accepted forms: -name, --name, separate or "=" values. Parsing
# stops at "--" like the Go flag package. Dependencies: none.
def _go_flag_values(arguments, name):
    values, index = [], 0
    pattern = re.compile(rf"--?{re.escape(name)}(?:=(.*))?", re.S)
    while index < len(arguments):
        argument = arguments[index]
        if argument == "--":
            break
        match = pattern.fullmatch(argument)
        if match:
            if match[1] is None:
                index += 1
                values.append(arguments[index] if index < len(arguments) else None)
            else:
                values.append(match[1])
        index += 1
    return values


# Inputs: text with $(VAR) references, the container env and the Pod namespace. Outputs: the value
# Kubernetes passes to the process, or None when it cannot be established. Purpose: apply the
# kubelet's argument expansion: $$ escapes, fieldRef metadata.namespace resolves to the Pod
# namespace, and other sources or undefined names are unknown here. Dependencies: Deployment spec.
def _expand(text, container, namespace):
    environment = {}
    for entry in container.get("env", []):
        source = entry.get("valueFrom")
        if source is None:
            environment[entry["name"]] = _substitute(entry.get("value", ""), environment)
        else:
            field = (source.get("fieldRef") or {}).get("fieldPath")
            environment[entry["name"]] = namespace if field == "metadata.namespace" else None
    # Names absent from env stay literal in Kubernetes, or come from envFrom ConfigMaps and Secrets
    # this read-only check does not read; either way the effective value is not established.
    return _substitute(text, environment)


# Inputs: text and known variables (None when unknown). Outputs: expanded text or None.
# Purpose: one substitution pass with Kubernetes $(VAR) and $$ semantics. Dependencies: none.
def _substitute(text, environment):
    if text is None:
        return None
    unresolved = []

    def replace(match):
        if match[0] == "$$":
            return "$"
        value = environment.get(match[1])
        if value is None:
            unresolved.append(match[1])
            return match[0]
        return value

    result = re.sub(r"\$\$|\$\(([A-Za-z_][A-Za-z0-9_]*)\)", replace, text)
    return None if unresolved else result


# Inputs: a KubeRay Operator Deployment. Outputs: (scope, reason): sorted watched namespaces,
# ["*"] for all, or None with the reason the effective scope cannot be established.
# Purpose: derive the scope the process actually uses; an empty --watch-namespace watches every
# namespace, the last occurrence wins, and a --config file can override it. Dependencies: Go flags.
def _kuberay_scope(item):
    container = _kuberay_container(item)
    arguments = list(container.get("command", [])[1:]) + list(container.get("args", []))
    if _go_flag_values(arguments, "config"):
        return None, "reads its configuration from --config, which can set the watch scope"
    values = _go_flag_values(arguments, "watch-namespace")
    if not values:
        return ["*"], None
    value = _expand(values[-1], container, item["metadata"].get("namespace"))
    if value is None:
        return None, f"--watch-namespace {values[-1]!r} depends on a value that cannot be resolved"
    names = sorted({name.strip() for name in value.split(",") if name.strip()})
    if any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", name) for name in names):
        return None, f"--watch-namespace resolves to {value!r}, which is not a namespace list"
    return names or ["*"], None


# Inputs: none. Outputs: {digest: release} for the packaged Operator image and its platforms.
# Purpose: recognize digest-qualified references only by known digests. Dependencies: VERSIONS.
def _kuberay_digests():
    record = VERSIONS["images"]["kuberay_operator"]
    version = VERSIONS["prerequisites"]["kuberay"]["version"]
    digests = [record["reference"].split("@")[1], *record.get("platform_digests", {}).values()]
    return {digest: version for digest in digests}


# Inputs: a KubeRay Operator Deployment. Outputs: release tag such as v1.8.0, or None.
# Purpose: a digest decides compatibility when present, so an unknown digest never inherits a
# supported-looking tag; tag-only references use their tag. Dependencies: VERSIONS.
def _kuberay_version(item):
    image = _kuberay_container(item).get("image", "")
    if "@" in image:
        return _kuberay_digests().get(image.rsplit("@", 1)[1])
    match = re.search(r"kuberay/operator:(v[0-9]+\.[0-9]+\.[0-9]+)$", image)
    return match[1] if match else None


# Inputs: a live object. Outputs: "namespace/name" or "name". Purpose: name objects in blockers.
# Dependencies: Kubernetes metadata.
def _label(item):
    metadata = item["metadata"]
    return "/".join(part for part in (metadata.get("namespace"), metadata["name"]) if part)


# Inputs: resolved config and all Deployments. Outputs: (covering Operators, other Operators).
# Purpose: find every KubeRay Operator and which ones watch the Ray namespace; an unknown scope is
# ambiguous and blocks before reuse or installation is chosen. Dependencies: _kuberay_scope.
def _kuberay_operators(config, deployments):
    namespace = config["derived"]["kuberay_namespace"]
    covering, others = [], []
    for item in _operators(deployments, "kuberay"):
        scope, reason = _kuberay_scope(item)
        if scope is None:
            raise RuntimeError(
                f"kuberay: Operator {_label(item)} {reason}; its watch scope cannot be "
                "established, so it might already reconcile the Ray namespace. No Operator will "
                "be reused or installed."
            )
        (covering if "*" in scope or namespace in scope else others).append(item)
    if len(covering) > 1:
        raise RuntimeError(
            f"kuberay: overlapping Operators watch namespace {namespace}: "
            f"{', '.join(_label(item) for item in covering)}. Two controllers would reconcile the "
            "same RayService; resolve the overlap with their owners before planning."
        )
    return covering, others


# Inputs: resolved config and a covering, environment-labeled Operator. Outputs: none, or a blocker.
# Purpose: an owned label does not make an unexpected Deployment the packaged Operator; treating it
# as managed would install a second controller. Dependencies: packaged Deployment identity.
def _require_managed_identity(config, operator):
    expected = f"{config['derived']['kuberay_namespace']}/{KUBERAY_DEPLOYMENT}"
    if _label(operator) != expected:
        raise RuntimeError(
            f"kuberay: Deployment {_label(operator)} carries this environment's ownership labels "
            f"and watches the Ray namespace, but the packaged Operator is {expected}. Treat it as "
            "drift; no second controller will be created."
        )


# Inputs: CRD object or None. Outputs: missing, not-established, not-served or served.
# Purpose: tell an available Operator apart from missing or unserved Ray APIs. Dependencies: CRD status.
def _api_state(item):
    if not item:
        return "missing"
    if not runtime._condition(item, "Established"):
        return "not-established"
    served = any(
        version["name"] == "v1" and version.get("served") is True
        for version in item.get("spec", {}).get("versions", [])
    )
    return "served" if served else "not-served"


# Inputs: CRD spec. Outputs: the API contract that sharing depends on. Purpose: compare shared CRDs
# exactly: identity, versions and full validation schemas (including x-kubernetes-validations).
# Fields the API server defaults, such as conversion strategy None or deprecated=false, are outside
# this contract, and the server does not rewrite stored schemas. Dependencies: apiextensions v1.
def _crd_contract(spec):
    return {
        "group": spec.get("group"),
        "scope": spec.get("scope"),
        "names": {key: spec.get("names", {}).get(key) for key in ("kind", "plural")},
        "versions": {
            version["name"]: {
                "served": version.get("served"),
                "storage": version.get("storage"),
                "schema": version.get("schema"),
                "subresources": version.get("subresources") or {},
            }
            for version in spec.get("versions", [])
        },
    }


# Inputs: NetworkPolicy. Outputs: whether it denies all ingress and egress for every Pod.
# Purpose: recognize a namespace-wide default deny in an external namespace. Dependencies: v1 semantics.
def _denies_all(item):
    spec = item.get("spec", {})
    return (
        _selector(spec.get("podSelector")) is None
        and {"Ingress", "Egress"} <= set(spec.get("policyTypes", []))
        and not spec.get("ingress")
        and not spec.get("egress")
    )


# Inputs: NetworkPolicy. Outputs: whether any rule admits every peer on every port.
# Purpose: an empty rule overrides a default deny for the Pods it selects. Dependencies: v1 semantics.
def _allows_all(item):
    spec = item.get("spec", {})
    return any(
        not rule.get("from" if direction == "ingress" else "to") and not rule.get("ports")
        for direction in ("ingress", "egress")
        for rule in spec.get(direction) or []
    )


# Inputs: resolved config, live Ray namespace or None, and the Operator peer the policies admit.
# Outputs: {namespace, state, findings}. Purpose: read-only isolation evidence shared by planning,
# inspect, verify and the interface contract. Owned namespaces must match the reviewed policies and
# Pod Security label exactly; external ones are checked, never changed. Dependencies: kubectl GET.
def _ray_isolation(config, live_namespace, peer=None):
    namespace = config["derived"]["kuberay_namespace"]
    if live_namespace is None:
        return {"namespace": namespace, "state": "missing", "findings": ["namespace is absent"]}
    labels = live_namespace["metadata"].get("labels", {})
    policies = runtime._get(config, RESOURCES["NetworkPolicy"], namespace=namespace)["items"]
    findings = [
        f"Pod Security label {key} is {labels.get(key)!r}, expected {value!r}"
        for key, value in POD_SECURITY_LABELS.items()
        if labels.get(key) != value
    ]
    if _owned(live_namespace, config):
        expected = {
            item["metadata"]["name"]: item
            for item in _ray_namespace(config, peer)
            if item["kind"] == "NetworkPolicy"
        }
        live = {item["metadata"]["name"]: item for item in policies}
        missing = sorted(set(expected) - set(live))
        findings += [
            f"NetworkPolicy {name} differs from the reviewed isolation"
            for name in sorted(set(expected) & set(live))
            if not _owned(live[name], config) or not _matches_document(live[name], expected[name])
        ]
        findings += [
            f"NetworkPolicy {name} is not part of the reviewed isolation"
            for name in sorted(set(live) - set(expected))
        ]
        state = "drift" if findings else "incomplete" if missing else "managed"
        findings += [f"NetworkPolicy {name} is missing" for name in missing]
        return {"namespace": namespace, "state": state, "findings": findings}
    if not any(_denies_all(item) for item in policies):
        findings.append("no NetworkPolicy denies all ingress and egress for every Pod")
    findings += [
        f"NetworkPolicy {item['metadata']['name']} has a rule that admits every peer and port"
        for item in policies
        if _allows_all(item)
    ]
    return {
        "namespace": namespace,
        "state": "external-unverified" if findings else "external-verified",
        "findings": findings,
        "note": "Externally owned; this environment never changes it.",
    }


# Inputs: covering Operator Deployment. Outputs: the peer {namespace, selector} its Pods match.
# Purpose: keep the full LabelSelector, including expression-only selectors. Dependencies: spec.selector.
def _operator_peer(operator):
    selector = _selector(operator["spec"].get("selector"))
    if selector is None:
        raise RuntimeError(
            f"kuberay: Operator {_label(operator)} has an empty selector, which would admit every "
            "Pod in its namespace to the Ray head."
        )
    return {"namespace": operator["metadata"]["namespace"], "selector": selector}


# Inputs: resolved config. Outputs: (status report, verified objects). Purpose: read-only KubeRay
# readiness for inspect, verify and post-install checks: target namespace and its isolation, Operator
# identity, rollout and version, effective watch scope, and served RayService/RayCluster APIs.
# Dependencies: kubectl GET.
def kuberay_status(config):
    namespace = config["derived"]["kuberay_namespace"]
    report = {
        "target_namespace": namespace,
        "namespace": "missing",
        "operator": None,
        "watch_scope": None,
        "apis": {},
        "isolation": None,
        "blockers": [],
    }
    objects = []
    live = runtime._get(config, "namespaces", namespace)
    if live is None:
        report["blockers"].append(f"namespace {namespace} does not exist")
    else:
        report["namespace"] = "owned" if _owned(live, config) else "external"
        objects.append(live)
    deployments = runtime._get(config, "deployments.apps", all_namespaces=True)["items"]
    peer = None
    try:
        covering, _ = _kuberay_operators(config, deployments)
    except RuntimeError as error:
        report["blockers"].append(str(error).removeprefix("kuberay: "))
        covering = []
    else:
        if not covering:
            report["blockers"].append(f"no KubeRay Operator watches namespace {namespace}")
    if len(covering) == 1:
        operator = covering[0]
        version = _kuberay_version(operator)
        ready = controller_ready(operator)
        managed = _owned(operator, config)
        report["operator"] = {
            "object": _label(operator),
            "managed": managed,
            "version": version,
            "rollout": "available" if ready else "not-ready",
        }
        report["watch_scope"] = _kuberay_scope(operator)[0]
        if managed:
            try:
                _require_managed_identity(config, operator)
            except RuntimeError as error:
                report["blockers"].append(str(error).removeprefix("kuberay: "))
        else:
            try:
                peer = _operator_peer(operator)
            except RuntimeError as error:
                report["blockers"].append(str(error).removeprefix("kuberay: "))
        if not (version and re.fullmatch(KUBERAY_COMPATIBLE, version)):
            report["blockers"].append(f"Operator {_label(operator)} is not a known KubeRay v1.8.x")
        if not ready:
            report["blockers"].append(f"Operator {_label(operator)} rollout is not available")
        objects.append(operator)
    report["isolation"] = _ray_isolation(config, live, peer)
    if report["isolation"]["state"] in {"drift", "incomplete"}:
        report["blockers"].append(
            f"Ray namespace isolation is {report['isolation']['state']}: "
            + "; ".join(report["isolation"]["findings"])
        )
    for name in CRDS["kuberay"]:
        item = runtime._get(config, RESOURCES["CustomResourceDefinition"], name)
        report["apis"][name] = _api_state(item)
        if report["apis"][name] != "served":
            report["blockers"].append(f"API {name} is {report['apis'][name]}")
        else:
            objects.append(item)
    return report, objects


# Inputs: resolved config. Outputs: whether planning or inspection must check the packaged image.
# Purpose: a reused external Operator runs its own build, so the packaged image index is relevant
# only when this environment installs or resumes its Operator. Dependencies: Operator discovery.
def packaged_kuberay_image(config):
    deployments = runtime._get(config, "deployments.apps", all_namespaces=True)["items"]
    try:
        covering, _ = _kuberay_operators(config, deployments)
    except RuntimeError:
        return True
    return not covering or _owned(covering[0], config)


# Inputs: resolved config and a covering Operator. Outputs: [{pod, address}] of its metrics endpoints.
# Purpose: tie scrape evidence to the Deployment's own Running Pods (through its ReplicaSets) and the
# Operator container's metrics port. Dependencies: kubectl GET of ReplicaSets and Pods.
def kuberay_metrics_endpoints(config, operator):
    namespace = operator["metadata"]["namespace"]
    container = _kuberay_container(operator)
    ports = container.get("ports", [])
    port = next((item["containerPort"] for item in ports if item.get("name") == "http"), None)
    port = port or next(
        (item["containerPort"] for item in ports if item.get("containerPort") == KUBERAY_METRICS_PORT),
        None,
    )
    uid = operator["metadata"].get("uid")
    if not port or not uid:
        return []
    replicasets = {
        item["metadata"]["uid"]
        for item in runtime._get(config, "replicasets.apps", namespace=namespace)["items"]
        if any(
            owner.get("uid") == uid and owner.get("controller") is True
            for owner in item["metadata"].get("ownerReferences") or []
        )
    }
    return [
        {"pod": pod["metadata"]["name"], "address": f"{pod['status']['podIP']}:{port}"}
        for pod in runtime._get(config, "pods", namespace=namespace)["items"]
        if pod.get("status", {}).get("phase") == "Running"
        and pod.get("status", {}).get("podIP")
        and any(
            owner.get("uid") in replicasets and owner.get("controller") is True
            for owner in pod["metadata"].get("ownerReferences") or []
        )
    ]


# Inputs: resolved config. Outputs: none, or a blocker naming the missing API server addresses.
# Purpose: the Operator egress policy allows only configured /32 peers. Dependencies: runtime._api_peers.
def _require_api_egress(config):
    missing = sorted(runtime._api_peers(config) - set(config["network"]["api_server_cidrs"]))
    if missing:
        raise RuntimeError(
            "kuberay: the Operator egress policy needs network.api_server_cidrs to include "
            f"{', '.join(missing)}; add them to the configuration and prepare a fresh plan."
        )


# Inputs: resolved config and a reused Operator inside the Ray namespace. Outputs: none, or a blocker.
# Purpose: this environment's default deny would also select that Operator. Continue only when a
# scoped egress rule can preserve everything it needs: the API server and Ray heads in this one
# namespace, with no webhook server that the API server must reach. Dependencies: Deployment spec.
def _require_operator_connectivity(config, operator):
    namespace = config["derived"]["kuberay_namespace"]
    scope = _kuberay_scope(operator)[0]
    container = _kuberay_container(operator)
    webhooks = any(
        entry.get("name") == "ENABLE_WEBHOOKS" and str(entry.get("value", "")).lower() == "true"
        for entry in container.get("env", [])
    ) or any(item.get("name") == "webhook-server" for item in container.get("ports", []))
    if scope != [namespace] or webhooks:
        reason = (
            "serves admission webhooks the API server must reach"
            if webhooks
            else f"watches {', '.join(scope)}, beyond the Ray namespace"
        )
        raise RuntimeError(
            f"kuberay: reused Operator {_label(operator)} runs inside {namespace} and {reason}. "
            "The planned namespace default deny would cut that access, and a scoped rule cannot "
            "establish it. Nothing was written; move the Operator or its isolation to its owner."
        )
    _require_api_egress(config)


# Inputs: resolved config, all Deployments and snapshot. Outputs: none. Purpose: reuse one
# compatible Operator that watches the Ray namespace, or install or resume this environment's own
# Operator; block ambiguous, overlapping, incompatible, foreign and drifted installations before any
# write. Dependencies: live inventory.
def _kuberay_plan(config, deployments, snapshot):
    namespace = config["derived"]["kuberay_namespace"]
    live_namespace = runtime._get(config, "namespaces", namespace)
    foreign_namespace = live_namespace is not None and not _owned(live_namespace, config)
    covering, others = _kuberay_operators(config, deployments)
    operator = covering[0] if covering else None
    peer = None
    if operator is not None and not _owned(operator, config):
        version = _kuberay_version(operator)
        if not (version and re.fullmatch(KUBERAY_COMPATIBLE, version)):
            raise RuntimeError(
                f"kuberay: existing Operator {_label(operator)} runs "
                f"{version or 'an unrecognized image or unknown digest'} and watches namespace "
                f"{namespace}; reuse requires a known KubeRay v1.8.x build. No second Operator "
                "will be installed."
            )
        if not controller_ready(operator):
            raise RuntimeError(f"kuberay: existing Operator {_label(operator)} is not ready.")
        reused = [operator, *_crds(config, "kuberay")]
        for item in reused:
            snapshot["observations"][json.dumps(_reference(item), sort_keys=True)] = _observation(
                item
            )
        snapshot["reused"].append("kuberay-operator")
        snapshot["waits"].extend(_reference(item) for item in reused)
        created = 0
        if foreign_namespace:
            # The external owner keeps the namespace and its isolation; it is only read.
            snapshot["observations"][
                json.dumps(_reference(live_namespace), sort_keys=True)
            ] = _observation(live_namespace)
            snapshot["reused"].append("kuberay-namespace")
        else:
            peer = _operator_peer(operator)
            if peer["namespace"] == namespace:
                _require_operator_connectivity(config, operator)
            isolation = _ray_isolation(config, live_namespace, peer)
            if isolation["state"] == "drift":
                raise RuntimeError(
                    "kuberay: Ray namespace isolation drifted: " + "; ".join(isolation["findings"])
                )
            before = len(snapshot["changes"])
            _plan_documents(config, _ray_namespace(config, peer), snapshot)
            created = len(snapshot["changes"]) - before
        mode = "reuse"
    else:
        if operator is not None:
            _require_managed_identity(config, operator)
        if foreign_namespace:
            raise RuntimeError(
                f"kuberay: namespace {namespace} exists without this environment's ownership "
                "labels and no compatible Operator watches it. Choose an unused kuberay.namespace; "
                "nothing was adopted."
            )
        isolation = _ray_isolation(config, live_namespace)
        if isolation["state"] == "drift":
            raise RuntimeError(
                "kuberay: Ray namespace isolation drifted: " + "; ".join(isolation["findings"])
            )
        documents = _documents(config, "kuberay")
        for document in [item for item in documents if item["kind"] == "CustomResourceDefinition"]:
            live = runtime._get(config, RESOURCES["CustomResourceDefinition"], document["metadata"]["name"])
            if live is None or _owned(live, config):
                continue
            name = document["metadata"]["name"]
            if not others:
                raise RuntimeError(
                    f"kuberay: CRD {name} exists without a KubeRay Operator or this environment's "
                    "ownership labels. This is a foreign partial installation; complete or remove "
                    "it through its owner. Nothing was adopted."
                )
            # Operators with disjoint watch scopes share cluster-scoped CRDs of the same release.
            if _api_state(live) != "served" or _crd_contract(live.get("spec", {})) != _crd_contract(
                document["spec"]
            ):
                raise RuntimeError(
                    f"kuberay: CRD {name} is shared with Operator {_label(others[0])} but its "
                    "schema differs from the packaged v1.8.0 schema; this Operator cannot share it."
                )
            snapshot["observations"][json.dumps(_reference(live), sort_keys=True)] = _observation(
                live
            )
            snapshot["waits"].append(_reference(live))
            documents.remove(document)
            if "kuberay-crds" not in snapshot["reused"]:
                snapshot["reused"].append("kuberay-crds")
        _require_api_egress(config)
        before = len(snapshot["changes"])
        _plan_documents(config, documents, snapshot)
        snapshot["waits"].extend(
            _reference(item)
            for item in documents
            if item["kind"] in {"CustomResourceDefinition", "Deployment"}
        )
        created = len(snapshot["changes"]) - before
        mode = "install" if created == len(documents) else "resume" if created else "installed"
    snapshot["kuberay"] = {
        "namespace": namespace,
        "mode": mode,
        "operator": _label(operator) if operator else f"{namespace}/{KUBERAY_DEPLOYMENT}",
        "watch_scope": _kuberay_scope(operator)[0] if operator else [namespace],
        "apis": CRDS["kuberay"],
        # Observed evidence for an external namespace; otherwise the reviewed isolation this plan
        # completes ("planned") or that already matches ("managed").
        "isolation": (
            _ray_isolation(config, live_namespace)
            if foreign_namespace
            else {
                "namespace": namespace,
                "state": "planned" if created else "managed",
                "findings": [],
            }
        ),
    }


# Inputs: resolved config and asset name. Outputs: namespaced, ownership-labeled resource documents.
# Purpose: render fixed assets without introducing a template engine or runtime YAML dependency. Dependencies: packaged JSON.
def _documents(config, name):
    component = name if name in {"strimzi", "kuberay"} else "monitoring"
    namespace = {
        "strimzi": config["kafka"]["namespace"],
        "kuberay": config["derived"]["kuberay_namespace"],
        "monitoring": config["monitoring"]["namespace"],
    }[component]
    path = ASSETS / f"{name}.json"
    if sha256(path) != VERSIONS["prerequisites"][name]["sha256"]:
        raise RuntimeError(f"Packaged prerequisite asset checksum mismatch: {name}.")
    text = path.read_text(encoding="utf-8")
    for token, value in {
        "__NAMESPACE__": namespace,
        "__ENVIRONMENT__": config["environment_id"],
        "__RELEASE__": config["monitoring"]["release"],
    }.items():
        text = text.replace(token, value)
    documents = json.loads(text)["items"]
    if component == "kuberay":
        # The Ray namespace and its isolation belong to the same owned installation.
        documents = _ray_namespace(config) + documents
    else:
        documents.insert(
            0, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}
        )
    for document in documents:
        metadata = document["metadata"]
        metadata.setdefault("labels", {}).update(config["derived"]["labels"])
        metadata["labels"]["local-k8s-platform/prerequisite"] = (
            "namespace" if document["kind"] == "Namespace" else component
        )
        if document["kind"] == "Prometheus":
            document["spec"].setdefault("podMetadata", {})["labels"] = config["monitoring"][
                "pod_labels"
            ]
    return documents


# Inputs: candidate executable. Outputs: supported OpenSSL identity or None.
# Purpose: check the certificate capabilities once before credential operations. Dependencies: local OpenSSL help/version commands.
def _openssl_candidate(path):
    if not path or not Path(path).is_file():
        return None
    result = run([path, "version"])
    if result.returncode or not result.stdout.startswith("OpenSSL "):
        return None
    for command, flags in (
        ("req", ("-addext",)),
        ("x509", ("-checkhost", "-checkend")),
        ("pkey", ("-pubout",)),
    ):
        help_result = run([path, command, "-help"])
        if not all(flag in help_result.stdout + help_result.stderr for flag in flags):
            return None
    return {
        "path": str(Path(path).resolve()),
        "version": result.stdout.strip(),
        "sha256": sha256(Path(path)),
    }


# Inputs: none. Outputs: supported OpenSSL identity or None.
# Purpose: resolve PATH first, then a keg-only Homebrew installation without changing the shell. Dependencies: local executables.
def find_openssl():
    candidate = _openssl_candidate(shutil.which("openssl"))
    if candidate:
        return candidate
    brew = shutil.which("brew")
    if brew:
        result = run([brew, "--prefix", "openssl@3"])
        if result.returncode == 0 and Path(result.stdout.strip()).is_absolute():
            return _openssl_candidate(Path(result.stdout.strip()) / "bin" / "openssl")
    return None


# Inputs: none. Outputs: fixed package command with absolute executable paths.
# Purpose: install OpenSSL through an existing package manager only. Dependencies: Homebrew, apt-get or dnf; optional non-interactive sudo.
def _openssl_install():
    if sys.platform == "darwin":
        manager, arguments = shutil.which("brew"), ["install", "openssl@3"]
    elif sys.platform.startswith("linux"):
        manager = shutil.which("apt-get") or shutil.which("dnf")
        arguments = (
            ["install", "--yes", "--no-install-recommends", "openssl"]
            if manager and Path(manager).name == "apt-get"
            else ["install", "--assumeyes", "openssl"]
        )
    else:
        manager = None
    if not manager:
        raise RuntimeError(
            "OpenSSL is missing; install Homebrew on macOS, or use an existing apt-get/dnf installation on Linux."
        )
    command = [str(Path(manager).resolve()), *arguments]
    if sys.platform.startswith("linux") and os.geteuid() != 0:
        sudo = shutil.which("sudo")
        if not sudo:
            raise RuntimeError(
                "OpenSSL installation needs root access or existing sudo; no elevation was attempted."
            )
        command = [str(Path(sudo).resolve()), "-n", *command]
    if sys.platform == "darwin":
        command = [
            "/usr/bin/env",
            "HOMEBREW_NO_AUTO_UPDATE=1",
            "HOMEBREW_NO_INSTALL_CLEANUP=1",
            *command,
        ]
    return command


# Inputs: resolved config and resource reference. Outputs: whether creation is authorized.
# Purpose: evaluate permissions before CRD discovery exists. Dependencies: non-persistent Kubernetes authorization reviews.
def _can_create(config, reference):
    resource, _, group = reference["resource"].partition(".")
    review = {
        "apiVersion": "authorization.k8s.io/v1",
        "kind": "SelfSubjectAccessReview",
        "spec": {
            "resourceAttributes": {
                "verb": "create",
                "group": group,
                "resource": resource,
                "namespace": reference["namespace"] or "",
            }
        },
    }
    # kubectl auth can-i can lose the API group when a CRD is not discoverable yet.
    result = run(
        runtime._kube(config)
        + [
            "create",
            "--raw",
            "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
            "-f",
            "-",
        ],
        input_text=json.dumps(review),
    )
    return (
        result.returncode == 0
        and json.loads(result.stdout).get("status", {}).get("allowed") is True
    )


# Inputs: resolved config, documents and snapshot under construction. Outputs: none.
# Purpose: list absent resources and accept only unchanged owned partial resources. Dependencies: live GET and permission checks.
def _plan_documents(config, documents, snapshot):
    namespaces = {
        item["metadata"]["namespace"] for item in documents if "namespace" in item["metadata"]
    }
    namespaces.update(item["metadata"]["name"] for item in documents if item["kind"] == "Namespace")
    existing_namespaces = {name: runtime._get(config, "namespaces", name) for name in namespaces}
    permissions = set()
    for document in documents:
        reference = _reference(document)
        key = json.dumps(reference, sort_keys=True)
        if key in snapshot["observations"] or any(
            change.get("reference") == reference for change in snapshot["changes"]
        ):
            continue
        namespace = reference["namespace"]
        ns_present = namespace is None or existing_namespaces[namespace] is not None
        api_present = (
            document["kind"] != "Prometheus"
            or runtime._get(
                config, RESOURCES["CustomResourceDefinition"], "prometheuses.monitoring.coreos.com"
            )
            is not None
        )
        live = (
            existing_namespaces[reference["name"]]
            if document["kind"] == "Namespace"
            else (runtime._get(config, **reference) if ns_present and api_present else None)
        )
        if live:
            # Namespaces may be shared, but one this plan secures must keep its Pod Security level.
            secured = {
                key: value
                for key, value in document["metadata"].get("labels", {}).items()
                if key.startswith("pod-security.kubernetes.io/")
            }
            if (
                document["kind"] == "Namespace"
                and secured
                and not _matches(live["metadata"].get("labels", {}), secured)
            ) or (
                document["kind"] != "Namespace"
                and (not _owned(live, config) or not _matches_document(live, document))
            ):
                raise RuntimeError(
                    f"Prerequisite collision or drift: {reference['resource']}/{reference['name']}; no resources were adopted or replaced."
                )
            snapshot["observations"][key] = _observation(live)
        else:
            permission_key = (reference["resource"], namespace)
            if permission_key not in permissions:
                if not _can_create(config, reference):
                    raise RuntimeError(
                        f"Cannot create prerequisite {reference['resource']}; review cluster permissions."
                    )
                permissions.add(permission_key)
            snapshot["changes"].append(
                {"action": "create", "reference": reference, "document": document}
            )


# Inputs: resolved config, component, Deployments and snapshot. Outputs: none.
# Purpose: reuse external Operators, resume owned resources, and plan a missing Prometheus instance. Dependencies: official assets and live inventory.
def _cluster_plan(config, component, deployments, snapshot):
    if component == "kuberay":
        _kuberay_plan(config, deployments, snapshot)
        return
    candidates = _operators(deployments, component)
    operator = _operator(candidates, component, config, ready=False) if candidates else None
    if operator is not None and not _owned(operator, config):
        if not controller_ready(operator):
            raise RuntimeError(f"{component}: existing Operator is not ready.")
        reused = [operator, *_crds(config, component)]
        for item in reused:
            snapshot["observations"][json.dumps(_reference(item), sort_keys=True)] = _observation(
                item
            )
        snapshot["reused"].append(component + "-operator")
        snapshot["waits"].extend(_reference(item) for item in reused)
    else:
        documents = _documents(config, component)
        _plan_documents(config, documents, snapshot)
        snapshot["waits"].extend(
            _reference(item)
            for item in documents
            if item["kind"] in {"CustomResourceDefinition", "Deployment"}
        )
    if component == "monitoring":
        crd = runtime._get(
            config, RESOURCES["CustomResourceDefinition"], "prometheuses.monitoring.coreos.com"
        )
        prometheus = _prometheus(config) if crd else None
        if prometheus is not None and not _owned(prometheus, config):
            _prometheus_ready(config, prometheus)
            snapshot["observations"][json.dumps(_reference(prometheus), sort_keys=True)] = (
                _observation(prometheus)
            )
            snapshot["reused"].append("prometheus")
        else:
            deployment = operator or next(
                item for item in documents if item["kind"] == "Deployment"
            )
            container = next(
                item
                for item in deployment["spec"]["template"]["spec"]["containers"]
                if "prometheus-operator" in item.get("image", "")
            )
            if _flag(container, "--prometheus-instance-selector") or _flag(
                container, "--controller-id"
            ):
                raise RuntimeError(
                    "Existing Operator filters require a separate Prometheus instance configuration."
                )
            reloader = _flag(container, "--config-reloader-memory-request", "50Mi")
            reloader_memory = 0 if reloader == "0" else memory_mib(reloader)
            prometheus_documents = _documents(config, "prometheus")
            _plan_documents(config, prometheus_documents, snapshot)
            if any(
                change.get("document", {}).get("kind") == "Prometheus"
                for change in snapshot["changes"]
            ):
                snapshot["new_reloader_memory_mib"] = reloader_memory
                snapshot["new_storage_mib"] = 512
            snapshot["waits"].append(
                {
                    "resource": "statefulsets.apps",
                    "name": "prometheus-" + config["environment_id"] + "-prometheus",
                    "namespace": config["monitoring"]["namespace"],
                }
            )


# Inputs: resolved config and current Deployments. Outputs: memory requested by already managed prerequisites.
# Purpose: preserve the budget across separate component installs. Dependencies: live ownership and Prometheus resource requests.
def _managed_memory(config, deployments):
    memory = sum(
        _memory(item)
        for item in deployments
        if _owned(item, config)
        and item["metadata"].get("labels", {}).get("local-k8s-platform/prerequisite")
        in {"strimzi", "monitoring", "kuberay"}
    )
    crd = runtime._get(
        config, RESOURCES["CustomResourceDefinition"], "prometheuses.monitoring.coreos.com"
    )
    if crd:
        operators = _operators(deployments, "monitoring")
        reloader = "16Mi"
        if len(operators) == 1:
            container = next(
                item
                for item in operators[0]["spec"]["template"]["spec"]["containers"]
                if "prometheus-operator" in item.get("image", "")
            )
            reloader = _flag(container, "--config-reloader-memory-request", "50Mi")
        for item in runtime._get(config, RESOURCES["Prometheus"], all_namespaces=True)["items"]:
            if _owned(item, config):
                memory += _memory(item) + (0 if reloader == "0" else memory_mib(reloader))
    return memory


# Inputs: fixed Deployment or Prometheus document. Outputs: requested memory in MiB.
# Purpose: account for newly managed prerequisites in the configured budget. Dependencies: normalized asset quantities.
def _memory(document):
    if document["kind"] == "Deployment":
        return sum(
            memory_mib(container["resources"]["requests"]["memory"])
            for container in document["spec"]["template"]["spec"]["containers"]
        )
    if document["kind"] == "Prometheus":
        return memory_mib(document["spec"]["resources"]["requests"]["memory"])
    return 0


# Inputs: Deployment or Prometheus document. Outputs: CPU and memory requests per container.
# Purpose: show reviewers the exact requests a plan adds. Dependencies: packaged manifests.
def _requests(document):
    if document["kind"] == "Prometheus":
        return {"prometheus": document["spec"]["resources"].get("requests", {})}
    return {
        container["name"]: container.get("resources", {}).get("requests", {})
        for container in document["spec"]["template"]["spec"]["containers"]
    }


# Inputs: resolved config, private workspace and selected component. Outputs: deterministic changes and live bindings.
# Purpose: build a concrete install plan without requiring the missing dependencies. Dependencies: local tools and foundational inspection.
def _snapshot(config, workspace, component):
    snapshot = {
        "changes": [],
        "observations": {},
        "reused": [],
        "waits": [],
        "components": [],
        "managed_memory_mib": 0,
        "new_storage_mib": 0,
        "new_reloader_memory_mib": 0,
    }
    selected = (
        [component]
        if component != "all"
        else [
            name
            for name, enabled in (
                ("openssl", config["postgres"]["enabled"]),
                ("strimzi", config["kafka"]["enabled"]),
                ("monitoring", config["monitoring"]["enabled"]),
                ("kuberay", config["kuberay"]["enabled"]),
            )
            if enabled
        ]
    )
    cluster_components = [name for name in selected if name != "openssl"]
    if cluster_components and config["cluster"]["mode"] == "create":
        if not runtime._bind(config, workspace, runtime._identity(config)):
            raise RuntimeError("The prerequisite target must match the workspace binding.")
    if "openssl" in selected:
        snapshot["host"] = {
            "hostname": socket.gethostname(),
            "platform": sys.platform,
            "machine": os.uname().machine,
            "uid": os.getuid(),
        }
        tool = find_openssl()
        snapshot["openssl"] = tool
        if tool:
            snapshot["reused"].append("openssl")
        else:
            snapshot["changes"].append({"action": "install-openssl", "command": _openssl_install()})
    deployments = (
        runtime._get(config, "deployments.apps", all_namespaces=True)["items"]
        if cluster_components
        else []
    )
    for name in cluster_components:
        _cluster_plan(config, name, deployments, snapshot)
        snapshot["components"].append(name)
    if snapshot["components"]:
        forecasts = []
        for change in snapshot["changes"]:
            document = change.get("document", {})
            if document.get("kind") in {"Deployment", "Prometheus"}:
                prometheus = document["kind"] == "Prometheus"
                forecasts.append(
                    {
                        "name": document["metadata"]["namespace"]
                        + "/"
                        + document["metadata"]["name"],
                        "memory_mib": _memory(document)
                        + (snapshot["new_reloader_memory_mib"] if prometheus else 0),
                        "storage_mib": 0,
                        "ephemeral_mib": 512 if prometheus else 0,
                    }
                )
        new_memory = sum(item["memory_mib"] for item in forecasts)
        snapshot["managed_memory_mib"] = _managed_memory(config, deployments) + new_memory
        required = config["derived"]["requests_memory_mib"] + snapshot["managed_memory_mib"]
        if required > config["budget"]["max_memory_requests_mib"]:
            raise RuntimeError(
                f"Prerequisites and data services request {required}Mi; increase budget.max_memory_requests_mib before planning."
            )
        # The packaged KubeRay image runs only when this plan installs or resumes its Operator;
        # without a KubeRay plan, inspection decides from the live Operator.
        kuberay = snapshot.get("kuberay")
        inventory = runtime.inspect(
            config,
            workspace,
            check_dependencies=False,
            workloads=forecasts,
            packaged_kuberay=None if kuberay is None else kuberay["mode"] != "reuse",
        )
        if inventory["status"] != "pass":
            raise RuntimeError(
                f"Foundational inspection is blocked; review {workspace / 'reports' / 'inventory.json'} before preparing prerequisites."
            )
        snapshot["identity"] = inventory["identity"]
    snapshot["changes"].sort(
        key=lambda change: (
            -1 if change["action"] == "install-openssl" else ORDER[change["document"]["kind"]]
        )
    )
    return snapshot


# Inputs: none. Outputs: packaged runtime source checksums.
# Purpose: invalidate reviews after code, pin or manifest changes. Dependencies: maintained scripts and assets.
def _sources():
    paths = [
        *sorted((ROOT / "scripts").glob("*.py")),
        *sorted(ASSETS.glob("*.json")),
        ROOT / "assets" / "infra" / "versions.json",
    ]
    return {str(path.relative_to(ROOT)): sha256(path) for path in paths}


# Inputs: resolved config and reviewed wait references. Outputs: none.
# Purpose: wait for APIs before workloads and for current controller rollouts. Dependencies: bounded read-only kubectl operations.
def _wait(config, references):
    # First image pulls on a local VM can take minutes; 220MB took 191s on krunkit.
    limit = f"--timeout={READY_TIMEOUT_SECONDS}s"
    for reference in references:
        resource, name = reference["resource"], reference["name"]
        if resource == "statefulsets.apps":
            creation = [
                "wait",
                "--for=create",
                f"{resource}/{name}",
                "--namespace",
                reference["namespace"],
                limit,
            ]
            if run(runtime._kube(config) + creation, timeout=READY_TIMEOUT_SECONDS + 30).returncode:
                raise RuntimeError(f"Prometheus has not created {name}; inspect Operator events.")
        arguments = (
            ["wait", "--for=condition=Established", f"{resource}/{name}", limit]
            if resource == RESOURCES["CustomResourceDefinition"]
            else ["rollout", "status", f"{resource}/{name}", limit]
        )
        if reference["namespace"]:
            arguments += ["--namespace", reference["namespace"]]
        if run(runtime._kube(config) + arguments, timeout=READY_TIMEOUT_SECONDS + 30).returncode:
            raise RuntimeError(
                f"Prerequisite readiness is pending after {READY_TIMEOUT_SECONDS}s: {resource}/{name}. "
                "Check its Pod events; an image may still be pulling or unavailable for the node platform."
            )


# Inputs: resolved config, workspace and saved review. Outputs: installation result with completed references.
# Purpose: consume the plan before writes and preserve partial outcomes without rollback. Dependencies: kubectl create and fixed package commands.
def _execute(config, workspace, review):
    snapshot, plan_id = review["snapshot"], review["plan_id"]
    record = {
        "status": "attempting",
        "plan_id": plan_id,
        "results": [],
        "runtime_acceptance": "pending",
    }
    consumed = workspace / "plans" / "prerequisites" / f"consumed-{plan_id}.json"
    report = workspace / "reports" / f"prerequisites-{review['component']}.json"
    runtime._remember_objects(workspace, runtime._reported_objects(report))
    write_json(consumed, record)
    write_json(report, record)
    crds = [
        item
        for item in snapshot["waits"]
        if item["resource"] == RESOURCES["CustomResourceDefinition"]
    ]
    waited = False
    try:
        for change in snapshot["changes"]:
            record["results"].append(
                {
                    "action": change["action"],
                    "reference": change.get("reference"),
                    "status": "attempting",
                }
            )
            write_json(report, record)
            if change["action"] == "install-openssl":
                if run(change["command"], timeout=600).returncode:
                    raise RuntimeError(
                        "OpenSSL package installation failed; check package-manager access and non-interactive privileges before a new plan."
                    )
                tool = find_openssl()
                if tool is None:
                    raise RuntimeError(
                        "Package command completed but a supported OpenSSL is still unavailable."
                    )
                record["openssl"] = tool
            else:
                document, reference = change["document"], change["reference"]
                # Built-in namespace isolation precedes the CRDs; later objects may need their APIs.
                independent = {"Namespace", "NetworkPolicy", "CustomResourceDefinition"}
                if document["kind"] not in independent and not waited:
                    _wait(config, crds)
                    waited = True
                if (
                    sha256(Path(config["cluster"]["kubeconfig"]))
                    != snapshot["identity"]["kubeconfig_sha256"]
                ):
                    raise RuntimeError("Kubeconfig changed during prerequisite execution.")
                # A named create remains atomic if an object appears after this read.
                if runtime._get(config, **reference) is not None:
                    raise RuntimeError(
                        "A planned prerequisite creation now exists; prepare a fresh plan."
                    )
                result = run(
                    runtime._kube(config) + ["create", "-f", "-", "-o", "name"],
                    input_text=json.dumps(document),
                )
                if result.returncode:
                    raise RuntimeError(
                        f"Prerequisite creation failed: {reference['resource']}/{reference['name']}."
                    )
            record["results"][-1]["status"] = (
                "created" if change["action"] == "create" else "installed"
            )
            if change["action"] == "create":
                runtime._remember_objects(
                    workspace, [{"source": "prerequisites", **change["reference"], "uid": None}]
                )
            write_json(report, record)
        if not waited:
            _wait(config, crds)
        _wait(
            config,
            [
                item
                for item in snapshot["waits"]
                if item["resource"] != RESOURCES["CustomResourceDefinition"]
            ],
        )
        for component in snapshot["components"]:
            installed(config, component)
        if "kuberay" in snapshot["components"]:
            # Record the isolation observed after installation for the interface contract.
            record["kuberay_isolation"] = kuberay_status(config)[0]["isolation"]
            runtime._record_kuberay_isolation(workspace, record["kuberay_isolation"])
        record["status"] = "installed"
    except (RuntimeError, ValueError, OSError, KeyError):
        record["status"] = (
            "uncertain"
            if any(item["status"] == "attempting" for item in record["results"])
            else "failed"
        )
        write_json(consumed, record)
        write_json(report, record)
        raise
    write_json(consumed, record)
    write_json(report, record)
    return record


# Inputs: resolved config, workspace, component, optional reviewed ID and execution flag. Outputs: safe plan/preview/result.
# Purpose: expose one prerequisite workflow after CLI validation. Dependencies: private plans and current external evidence.
def prerequisites(config, workspace, component="all", plan_id=None, execute=False):
    directory = workspace / "plans" / "prerequisites"
    if plan_id is None:
        review = {
            "component": component,
            "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "config_sha256": runtime._digest(config),
            "source_hashes": _sources(),
            "snapshot": _snapshot(config, workspace, component),
        }
        review["plan_id"] = runtime._digest(review)
        write_json(directory / f"{review['plan_id']}.json", review)
        if review["snapshot"].get("kuberay"):
            runtime._record_kuberay_isolation(workspace, review["snapshot"]["kuberay"]["isolation"])
    else:
        review = read_json(directory / f"{plan_id}.json")
        recorded = review.pop("plan_id")
        if recorded != plan_id or runtime._digest(review) != plan_id:
            raise RuntimeError("Prerequisite plan ID or contents changed; prepare a fresh plan.")
        review["plan_id"] = recorded
        if (directory / f"consumed-{plan_id}.json").exists():
            raise RuntimeError(
                "Prerequisite plan was consumed; inspect partial results and prepare a fresh plan."
            )
        if (
            review["component"] != component
            or review["config_sha256"] != runtime._digest(config)
            or review["source_hashes"] != _sources()
        ):
            raise RuntimeError(
                "Prerequisite selection, configuration or sources changed; prepare a fresh plan."
            )
        if execute:
            if _snapshot(config, workspace, component) != review["snapshot"]:
                raise RuntimeError(
                    "Prerequisite target, ownership or live inputs changed; prepare a fresh plan."
                )
            return _execute(config, workspace, review)
    return {
        "status": "planned" if plan_id is None else "preview",
        "plan_id": review["plan_id"],
        "review": str(directory / f"{review['plan_id']}.json"),
        "target": review["snapshot"].get("identity", review["snapshot"].get("host")),
        "reused": review["snapshot"]["reused"],
        "changes": [
            {key: value for key, value in change.items() if key != "document"}
            for change in review["snapshot"]["changes"]
        ],
        "managed_memory_mib": review["snapshot"]["managed_memory_mib"],
        # Cluster-scoped creations affect every namespace and need explicit review.
        "cluster_scoped_changes": [
            change["reference"]
            for change in review["snapshot"]["changes"]
            if change["action"] == "create" and change["reference"]["namespace"] is None
        ],
        "resource_requests": [
            {"reference": change["reference"], "requests": _requests(change["document"])}
            for change in review["snapshot"]["changes"]
            if change.get("document", {}).get("kind") in {"Deployment", "Prometheus"}
        ],
        "kuberay": review["snapshot"].get("kuberay"),
        "packaged_versions": {
            name: VERSIONS["prerequisites"][name]["version"]
            for name in (
                review["snapshot"]["components"]
                + (["prometheus"] if "monitoring" in review["snapshot"]["components"] else [])
            )
        },
        "openssl": review["snapshot"].get("openssl"),
        "requires_execute": bool(review["snapshot"]["changes"]),
    }
