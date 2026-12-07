"""Purpose: collect cluster data, native VM or container, and workspace removal evidence for reviewed deletion."""

import json
import os
import re
import shutil
import stat
import sys
from pathlib import Path

import runtime
import secret_metadata
from io_utils import read_json, run

SYSTEM_NAMESPACES = {"default", "kube-system", "kube-public", "kube-node-lease"}
# These APIs expose transient coordination, events, or synthesized health and metrics.
TRANSIENT = {
    "componentstatuses", "events", "events.events.k8s.io", "leases.coordination.k8s.io",
    "nodes.metrics.k8s.io", "pods.metrics.k8s.io",
}
STORAGE = {"persistentvolumeclaims", "persistentvolumes"}
CONTROLLERS = {
    "deployments.apps": "Deployment",
    "replicasets.apps": "ReplicaSet",
    "daemonsets.apps": "DaemonSet",
    "statefulsets.apps": "StatefulSet",
    "pods": "Pod",
    "jobs.batch": "Job",
    "cronjobs.batch": "CronJob",
    "kafkas.kafka.strimzi.io": "Kafka",
    "kafkanodepools.kafka.strimzi.io": "KafkaNodePool",
    "strimzipodsets.core.strimzi.io": "StrimziPodSet",
    "prometheuses.monitoring.coreos.com": "Prometheus",
}
CLAIM_CONTROLLERS = {"StatefulSet", "Pod", "Kafka", "KafkaNodePool", "StrimziPodSet"}
REPORTS = {
    "cluster", "cluster-delete", "cluster-deleted", "cluster-delete-drift", "cluster-reconcile", "cluster-recreated",
    "acceptance-postgres", "acceptance-kafka", "backup", "restore", "credentials-expiry",
    "credentials-postgres", "credentials-kafka", "gpu-smoke", "interfaces", "inventory",
    "verification", "kuberay-isolation",
}
REPORTS.update(
    f"prerequisites-{name}" for name in ("all", "strimzi", "monitoring", "kuberay", "openssl")
)
PLAN_FILES = {
    "init-log.json", "plan-log.json", "apply-log.json", "review.json", "plan.tfplan",
    "failed.json", "consumed.json", "invalidated.json",
}
PLAN_GROUPS = {"acceptance", "backup", "cluster", "cluster-delete", "prerequisites", "restore"}
STAGE_ROOT = runtime.ROOT / "assets" / "infra" / "stacks"
# Native check per driver that identifies each machine before `minikube delete` and confirms it is
# gone afterwards without Minikube's own records. The driver is read from the profile record, never
# guessed from the configuration, container runtime, or creation defaults.
DELETE_CHECKS = {
    "krunkit": "process", "vfkit": "process", "qemu2": "process",
    "docker": "container", "podman": "container", "kvm2": "libvirt",
}
CONFIRMED_DELETE_DRIVERS = set(DELETE_CHECKS)
# Overwrite also starts a replacement profile; it stays limited to the driver with live evidence.
CONFIRMED_OVERWRITE_DRIVERS = {"krunkit"}
# PID file each VM driver writes in its machine directory, and the executable that must own the PID.
# Linux truncates command names to 15 bytes, so the QEMU pattern accepts any qemu-system-* prefix.
PROCESS_DRIVERS = {
    "krunkit": ("krunkit.pid", r"krunkit"),
    "vfkit": ("vfkit.pid", r"vfkit"),
    "qemu2": ("qemu.pid", r"qemu-system-[A-Za-z0-9_.-]*"),
}
# Minikube labels every node container, volume, and network it creates with the profile name, and
# `minikube delete` removes everything carrying that label, not only the node containers.
CONTAINER_LABEL = "name.minikube.sigs.k8s.io"
CONTAINER_ID = r"[0-9a-f]{64}"
VOLUME_NAME = r"[A-Za-z0-9][A-Za-z0-9_.-]*"
# Variables that select a container backend (daemon, context, connection, or store). Inspection,
# `minikube delete`, and every removal check run with the same pinned values, so a listing from
# another Docker context or Podman store can never stand in for the reviewed one.
BACKEND_ENVIRONMENT = {
    "docker": ("HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY"),
    "podman": (
        "HOME", "XDG_RUNTIME_DIR", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "CONTAINER_HOST",
        "CONTAINER_CONNECTION", "CONTAINERS_CONF", "CONTAINERS_STORAGE_CONF", "MINIKUBE_ROOTLESS",
    ),
}
DOMAIN_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
# Only local libvirt daemons; a remote URI could name another host's domains.
LIBVIRT_URIS = {"qemu:///system", "qemu:///session"}


# Inputs: cluster config and resource scope. Outputs: sorted listable resource names.
# Purpose: discover user and custom data and reject incomplete API discovery. Dependencies: kubectl.
def _resources(config, namespaced):
    result = run(
        runtime._kube(config) + [
            "api-resources", "--cached=false", "--verbs=list",
            f"--namespaced={str(namespaced).lower()}", "-o", "name",
        ],
        timeout=25,
    )
    names = result.stdout.split()
    core = {"configmaps", "secrets", "persistentvolumeclaims"} if namespaced else {
        "namespaces", "persistentvolumes"
    }
    if (
        result.returncode
        or not core.issubset(names)
        or any(not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", name) for name in names)
    ):
        raise RuntimeError("Cannot establish a complete Kubernetes API inventory.")
    return sorted(set(names) - TRANSIENT)


# Inputs: configuration. Outputs: live objects by resource, namespace, and name.
# Purpose: inventory one complete cluster without reading Secret data. Dependencies: discovery and API.
def _live_objects(config):
    objects = {}
    for namespaced in (False, True):
        for resource in _resources(config, namespaced):
            if resource == "secrets":
                with secret_metadata.proxy(config) as socket:
                    items = secret_metadata.list_all(socket)
            else:
                listing = runtime._get(config, resource, all_namespaces=namespaced)
                items = (listing or {}).get("items")
                if not isinstance(items, list) or (listing.get("metadata") or {}).get("continue"):
                    raise RuntimeError(f"Cannot establish a complete {resource} inventory.")
            for item in items:
                metadata = item["metadata"]
                name, uid = metadata["name"], metadata["uid"]
                namespace = metadata.get("namespace", "")
                key = (resource, namespace, name)
                if (
                    not all(isinstance(value, str) and value for value in (name, uid))
                    or bool(namespace) != namespaced
                    or key in objects
                ):
                    raise RuntimeError(f"Cannot establish unique live identities for {resource}.")
                objects[key] = item
    return objects


# Inputs: live objects, recorded references, and environment labels. Outputs: verified managed keys.
# Purpose: require object evidence or an unbroken live controller UID chain. Dependencies: metadata.
def _managed_objects(objects, references, labels):
    managed = set()
    for key, uid in references.items():
        item = objects.get(key)
        if item is None:
            continue
        metadata = item["metadata"]
        observed = metadata.get("labels") or {}
        if uid and uid == metadata["uid"]:
            if observed.get(runtime.ENVIRONMENT_LABEL, labels[runtime.ENVIRONMENT_LABEL]) == labels[runtime.ENVIRONMENT_LABEL]:
                managed.add(key)
        elif not uid and all(observed.get(label) == value for label, value in labels.items()):
            managed.add(key)
    by_uid = {item["metadata"]["uid"]: key for key, item in objects.items()}
    while True:
        added = set()
        for key in objects.keys() - managed:
            if key[0] in {"namespaces", "persistentvolumes"}:
                continue
            for owner in objects[key]["metadata"].get("ownerReferences") or []:
                parent = by_uid.get(owner.get("uid"))
                kind = owner.get("kind")
                if (
                    owner.get("controller") is True and parent in managed
                    and parent[1] in ("", key[1]) and parent[2] == owner.get("name")
                    and kind and CONTROLLERS.get(parent[0]) == kind
                    and (key[0] != "persistentvolumeclaims" or kind in CLAIM_CONTROLLERS)
                ):
                    added.add(key)
        if not added:
            break
        managed.update(added)
    # A generated PV is managed only for a verified, currently bound claim.
    for key, item in objects.items():
        if key[0] != "persistentvolumes" or item.get("status", {}).get("phase") != "Bound":
            continue
        claim = item.get("spec", {}).get("claimRef") or {}
        claim_key = ("persistentvolumeclaims", claim.get("namespace"), claim.get("name"))
        if claim_key in managed and claim.get("uid") == objects[claim_key]["metadata"]["uid"]:
            if objects[claim_key].get("spec", {}).get("volumeName") == key[2]:
                managed.add(key)
    return managed


# Inputs: configuration and workspace. Outputs: names, UIDs and unmanaged data for plan review.
# Purpose: classify data by live object evidence, independently of namespace ownership.
def data_loss(config, workspace):
    references = {}
    for item in runtime._state_resources(workspace) + runtime._recorded_objects(workspace):
        references.setdefault(
            (item["resource"], item["namespace"] or "", item["name"]), item["uid"]
        )
    objects = _live_objects(config)
    managed = _managed_objects(objects, references, config["derived"]["labels"])
    unmanaged = {"namespaces": [], "persistent_volume_claims": [], "persistent_volumes": [], "objects": []}
    inventory = []
    for key, item in sorted(objects.items()):
        resource, namespace, name = key
        metadata = item["metadata"]
        evidence = {"resource": resource, "namespace": namespace, "name": name, "uid": metadata["uid"]}
        if resource in STORAGE:
            spec = item.get("spec") or {}
            if resource == "persistentvolumeclaims":
                evidence["volume"] = spec.get("volumeName")
            else:
                claim = spec.get("claimRef") or {}
                evidence["claim"] = {field: claim.get(field) for field in ("namespace", "name", "uid")}
        inventory.append(evidence)
        if key in managed or (resource == "namespaces" and name in SYSTEM_NAMESPACES):
            continue
        if resource == "namespaces":
            unmanaged["namespaces"].append(name)
        elif resource == "persistentvolumeclaims":
            unmanaged["persistent_volume_claims"].append(f"{namespace}/{name}")
        elif resource == "persistentvolumes":
            unmanaged["persistent_volumes"].append(name)
        else:
            unmanaged["objects"].append(evidence)
    return {
        "managed_objects": [
            f"{resource} {namespace + '/' if namespace else ''}{name}"
            for resource, namespace, name in sorted(managed)
        ],
        "persistent_volume_claims": [
            f"{namespace}/{name}" for resource, namespace, name in sorted(objects)
            if resource == "persistentvolumeclaims"
        ],
        "objects": inventory,
        "unmanaged": unmanaged,
    }


# Inputs: a process ID from a validated machine record. Outputs: whether it can still exist.
# Purpose: probe native VM process removal independently of Minikube records. Dependencies: POSIX.
def _process_exists(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


# Inputs: a recorded PID and its driver. Outputs: whether that driver's executable owns it.
# Purpose: reject a stale machine PID that now identifies a different executable. Dependencies: POSIX ps.
def _driver_process(pid, driver):
    if not _process_exists(pid):
        return False
    process = run(["ps", "-p", str(pid), "-o", "comm="], timeout=10)
    name = Path(process.stdout.strip()).name
    return not process.returncode and bool(re.fullmatch(PROCESS_DRIVERS[driver][1], name))


# Inputs: profile record and profile name. Outputs: one machine name per profile node.
# Purpose: follow Minikube's naming: NAME for the primary node, NAME-mNN for the others.
def _machine_names(profile, name):
    nodes = [node["Name"] for node in profile["Nodes"]]
    if not nodes or any(not re.fullmatch(r"[a-z0-9-]*", node) for node in nodes):
        raise RuntimeError("Cannot establish the profile's machine names.")
    return [name if not node or len(nodes) == 1 else f"{name}-{node}" for node in nodes]


# Inputs: executable name. Outputs: its resolved path. Purpose: pin the driver CLI used for evidence
# and the later removal check. Dependencies: PATH lookup.
def _tool(name):
    path = shutil.which(name)
    if not path:
        raise RuntimeError(f"Cannot find {name} to identify the profile's machines.")
    return str(Path(path).resolve())


# Inputs: reviewed Minikube home, VM driver, and machine names. Outputs: one verified PID per machine.
# Purpose: identify running VM processes from their PID files. Dependencies: POSIX process probes.
def _process_ids(home, driver, machines):
    pids = []
    for machine in machines:
        pid_text = (home / "machines" / machine / PROCESS_DRIVERS[driver][0]).read_text().strip()
        if not re.fullmatch(r"[1-9][0-9]{0,9}", pid_text):
            raise RuntimeError(f"Cannot establish the {driver} process for {machine}.")
        pid = int(pid_text)
        if pid <= 1 or pid > 2147483647 or not _driver_process(pid, driver) or pid in pids:
            raise RuntimeError(f"Cannot verify the running {driver} process for {machine}.")
        pids.append(pid)
    return pids


# Inputs: reviewed Minikube home, profile driver, and machine name. Outputs: the record's driver fields.
# Purpose: verify the libmachine record `minikube delete` will load for this node, including its
# store path, so deletion cannot run through another home or alias. Dependencies: private JSON reads.
def _machine_record(home, driver, machine):
    try:
        record = read_json(home / "machines" / machine / "config.json")
    except FileNotFoundError:
        raise RuntimeError(
            f"Machine record {machine} is missing; Minikube would act on a node without a reviewable record."
        ) from None
    details = record.get("Driver") if isinstance(record, dict) else None
    if (
        not isinstance(details, dict) or record.get("Name") != machine
        or record.get("DriverName") != driver or details.get("MachineName") != machine
    ):
        raise RuntimeError(f"Machine record {machine} does not describe a {driver} machine named {machine}.")
    if details.get("StorePath") != str(home):
        raise RuntimeError(
            f"Machine record {machine} uses store path {details.get('StorePath')!r}, not the reviewed "
            f"Minikube home {home}; deletion through another path or alias is refused."
        )
    return details


# Inputs: pinned variables (None means unset). Outputs: an /usr/bin/env prefix that applies them.
# Purpose: give inspection, deletion, and removal checks the same backend selection.
# Dependencies: `env -u`, supported by BSD and GNU env.
def env_prefix(environment):
    unset = [part for name in sorted(environment) if environment[name] is None for part in ("-u", name)]
    assign = [f"{name}={environment[name]}" for name in sorted(environment) if environment[name] is not None]
    return ["/usr/bin/env", *unset, *assign]


# Inputs: a setting value. Outputs: True, False, or None when unparsable.
# Purpose: read booleans the way Minikube's Go code does (strconv.ParseBool). Dependencies: none.
def _go_bool(value):
    if isinstance(value, bool):
        return value
    if str(value) in {"1", "t", "T", "TRUE", "true", "True"}:
        return True
    if str(value) in {"0", "f", "F", "FALSE", "false", "False"}:
        return False
    return None


# Inputs: Minikube home and driver. Outputs: whether Minikube runs this backend through `sudo -n`.
# Purpose: follow Minikube, which prefixes Podman with `sudo -n` on Linux unless MINIKUBE_ROOTLESS is
# true. A disagreeing `rootless` entry in Minikube's own config leaves the store unknown, so it blocks.
def _uses_sudo(home, driver, environment):
    if driver != "podman" or not sys.platform.startswith("linux"):
        return False
    rootless = _go_bool(environment["MINIKUBE_ROOTLESS"] or "") is True
    try:
        settings = read_json(home / "config" / "config.json")
    except FileNotFoundError:
        settings = {}
    if not isinstance(settings, dict):
        raise RuntimeError("Cannot read Minikube's config to establish the Podman privilege mode.")
    configured = settings.get("rootless")
    if configured is not None and _go_bool(configured) != rootless:
        raise RuntimeError(
            "Minikube's rootless setting differs from MINIKUBE_ROOTLESS, so the Podman store Minikube "
            "uses cannot be established."
        )
    return not rootless


# Inputs: pinned backend command and driver. Outputs: daemon or store identity.
# Purpose: prove that later checks talk to the same Docker daemon or Podman store. Dependencies: CLI.
def _fingerprint(command, driver):
    result = run(command + ["info", "--format", "{{json .}}"], timeout=30)
    try:
        info = json.loads(result.stdout) if not result.returncode else None
    except json.JSONDecodeError:
        info = None
    if not isinstance(info, dict):
        raise RuntimeError(f"Cannot read the {driver} backend identity.")
    if driver == "docker":
        fingerprint = {"id": info.get("ID"), "name": info.get("Name")}
    else:
        store, host = info.get("store") or {}, info.get("host") or {}
        fingerprint = {
            "graph_root": store.get("graphRoot"),
            "run_root": store.get("runRoot"),
            "rootless": (host.get("security") or {}).get("rootless"),
        }
    if any(value in (None, "") for value in fingerprint.values()):
        raise RuntimeError(f"Cannot establish the {driver} backend identity.")
    return fingerprint


# Inputs: Minikube home and container driver. Outputs: backend descriptor with pinned environment,
# privilege mode, command prefix, and identity. Purpose: bind the review to one backend.
def _container_backend(home, driver):
    environment = {name: os.environ.get(name) for name in BACKEND_ENVIRONMENT[driver]}
    sudo = _uses_sudo(home, driver, environment)
    command = env_prefix(environment) + ([_tool("sudo"), "-n"] if sudo else []) + [_tool(driver)]
    return {
        "environment": environment,
        "privilege": "sudo" if sudo else "user",
        "command": command,
        "fingerprint": _fingerprint(command, driver),
    }


# Inputs: backend command, driver, profile, and machine name. Outputs: the running node container's ID.
# Purpose: bind the review to the exact container Minikube created for this machine. Dependencies: CLI.
def _container_id(command, driver, profile, machine):
    result = run(command + ["container", "inspect", machine], timeout=30)
    try:
        items = json.loads(result.stdout) if not result.returncode else None
    except json.JSONDecodeError:
        items = None
    item = items[0] if isinstance(items, list) and len(items) == 1 else None
    if not isinstance(item, dict):
        raise RuntimeError(f"Cannot inspect the {driver} container for {machine}.")
    identifier = item.get("Id")
    labels = (item.get("Config") or {}).get("Labels") or {}
    if not isinstance(identifier, str) or not re.fullmatch(CONTAINER_ID, identifier):
        raise RuntimeError(f"Cannot establish the {driver} container ID for {machine}.")
    if labels.get(CONTAINER_LABEL) != profile or (item.get("State") or {}).get("Running") is not True:
        raise RuntimeError(f"The {driver} container {machine} is not a running node of profile {profile}.")
    return identifier


# Inputs: command, line pattern, and description. Outputs: nonblank output lines.
# Purpose: accept only a complete, well-formed listing. Dependencies: the reviewed backend CLI.
def _listing(command, pattern, what):
    result = run(command, timeout=30)
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if result.returncode or any(not re.fullmatch(pattern, line) for line in lines):
        raise RuntimeError(f"Cannot list {what}.")
    return lines


# Inputs: backend command, driver, profile, machine names, container IDs, and expected network name.
# Outputs: (volume names, networks). Purpose: bind everything Minikube deletes by profile label and
# block when a labeled artifact is not this profile's own. Dependencies: the reviewed backend CLI.
def _labeled_artifacts(command, driver, profile, machines, containers, network):
    label = f"label={CONTAINER_LABEL}={profile}"
    what = f"{driver} %s labeled for profile {profile}"
    found = {
        "container": set(_listing(
            command + ["ps", "--all", "--no-trunc", "--filter", label, "--format", "{{.ID}}"],
            CONTAINER_ID, what % "containers",
        )),
        "volume": set(_listing(
            command + ["volume", "ls", "--filter", label, "--format", "{{.Name}}"], VOLUME_NAME, what % "volumes",
        )),
    }
    networks = dict(
        line.split(" ", 1) for line in _listing(
            command + ["network", "ls", "--no-trunc", "--filter", label, "--format", "{{.ID}} {{.Name}}"],
            rf"{CONTAINER_ID} {VOLUME_NAME}", what % "networks",
        )
    )
    extras = {
        "container": found["container"] - set(containers),
        "volume": found["volume"] - set(machines),
        "network": {name for name in networks.values() if name != network},
    }
    for kind, names in extras.items():
        if names:
            raise RuntimeError(
                f"Minikube would also delete {driver} {kind}(s) {', '.join(sorted(names))} labeled for "
                f"profile {profile}; they are not this profile's reviewed machines or network, so "
                "ownership cannot be established."
            )
    return sorted(found["volume"]), [{"id": key, "name": value} for key, value in sorted(networks.items())]


# Inputs: virsh path and connection URI. Outputs: command prefix with a fixed message locale.
# Purpose: keep virsh field labels parseable on localized hosts. Dependencies: /usr/bin/env.
def _virsh(tool, uri):
    return ["/usr/bin/env", "LC_ALL=C", tool, "-c", uri]


# Inputs: virsh path, connection URI, and machine name. Outputs: the running domain's UUID.
# Purpose: identify the libvirt domain independently of Minikube records. Dependencies: virsh.
def _domain_uuid(tool, uri, machine):
    result = run(_virsh(tool, uri) + ["dominfo", machine], timeout=30)
    fields = {
        key.strip(): value.strip()
        for key, _, value in (line.partition(":") for line in result.stdout.splitlines())
    }
    uuid = fields.get("UUID", "")
    if result.returncode or fields.get("Name") != machine or not re.fullmatch(DOMAIN_UUID, uuid):
        raise RuntimeError(f"Cannot establish the libvirt domain for {machine}.")
    if fields.get("State") != "running":
        raise RuntimeError(f"The libvirt domain {machine} is not running.")
    return uuid


# Inputs: reviewed Minikube home and profile name. Outputs: live driver removal evidence.
# Purpose: capture independent identifiers before Minikube can remove its records. Dependencies: driver.
def machine_evidence(home, name):
    profile = read_json(home / "profiles" / name / "config.json")
    driver = profile["Driver"]
    check = DELETE_CHECKS.get(driver)
    if check is None:
        return {"driver": driver, "pids": None}
    machines = _machine_names(profile, name)
    # `minikube delete` loads each node's machine record, so every one must exist and match.
    records = {machine: _machine_record(home, driver, machine) for machine in machines}
    if check == "process":
        return {"driver": driver, "machines": machines, "pids": _process_ids(home, driver, machines)}
    if check == "container":
        backend = _container_backend(home, driver)
        containers = [
            {"machine": machine, "id": _container_id(backend["command"], driver, name, machine)}
            for machine in machines
        ]
        volumes, networks = _labeled_artifacts(
            backend["command"], driver, name, machines, [item["id"] for item in containers],
            profile.get("Network") or name,
        )
        return {
            "driver": driver, "machines": machines, "backend": backend,
            "containers": containers, "volumes": volumes, "networks": networks,
        }
    # Minikube's kvm2 default connection applies when the profile leaves it empty.
    uri = profile.get("KVMQemuURI") or "qemu:///system"
    if uri not in LIBVIRT_URIS:
        raise RuntimeError(f"Libvirt connection {uri} is not a local system or session daemon.")
    # The kvm2 driver deletes through the connection in each machine record, not the profile's.
    for machine, details in records.items():
        if details.get("ConnectionURI") != uri:
            raise RuntimeError(
                f"Machine record {machine} uses libvirt connection {details.get('ConnectionURI')!r}, "
                f"not the reviewed local connection {uri}."
            )
    tool = _tool("virsh")
    return {
        "driver": driver,
        "machines": machines,
        "tool": tool,
        "connection": uri,
        "private_networks": sorted({str(details.get("PrivateNetwork")) for details in records.values()}),
        "domains": [{"machine": machine, "uuid": _domain_uuid(tool, uri, machine)} for machine in machines],
    }


# Inputs: saved driver evidence. Outputs: the native identifiers it covers, or an empty list.
# Purpose: compare evidence across attempts regardless of driver. Dependencies: none.
def evidence_ids(evidence):
    evidence = evidence or {}
    # Records from earlier builds hold only PIDs; treat them as process evidence.
    check = DELETE_CHECKS.get(evidence.get("driver"), "process" if "pids" in evidence else None)
    if check == "process":
        return list(evidence.get("pids") or [])
    if check == "container":
        return [item.get("id") for item in evidence.get("containers") or []]
    if check == "libvirt":
        return [item.get("uuid") for item in evidence.get("domains") or []]
    return []


# Inputs: saved driver evidence. Outputs: whether its driver has a native exit check and identifiers.
# Purpose: refuse a delete whose result could never be confirmed. Dependencies: DELETE_CHECKS.
def confirmable(evidence):
    return (evidence or {}).get("driver") in DELETE_CHECKS and bool(evidence_ids(evidence))


# Inputs: saved driver evidence and identifiers already covered elsewhere. Outputs: reduced evidence.
# Purpose: check only machines that a new delete does not handle itself. Dependencies: none.
def without(evidence, covered):
    covered = set(covered)
    reduced = dict(evidence)
    if isinstance(evidence.get("pids"), list):
        reduced["pids"] = [pid for pid in evidence["pids"] if pid not in covered]
    for key, field in (("containers", "id"), ("domains", "uuid")):
        if isinstance(evidence.get(key), list):
            reduced[key] = [item for item in evidence[key] if item.get(field) not in covered]
    return reduced


# Inputs: listing command, identifier pattern, and identifiers. Outputs: identifiers still listed, or
# None when the listing cannot be read. Purpose: confirm absence from a complete native inventory.
def _still_listed(command, pattern, identifiers):
    try:
        result = run(command, timeout=30)
    except RuntimeError:
        return None
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if result.returncode or any(not re.fullmatch(pattern, line) for line in lines):
        return None
    return sorted(set(identifiers) & set(lines))


# Inputs: saved driver evidence. Outputs: (removed, reason). Purpose: confirm that each identified VM
# process exited or container or domain is gone; an unreadable inventory stays uncertain.
# Dependencies: POSIX process probes, the reviewed container CLI, or virsh.
def removal(evidence):
    evidence = evidence or {}
    driver = evidence.get("driver")
    identifiers = evidence_ids(evidence)
    if not confirmable(evidence):
        return False, f"Driver {driver} has no recorded machine identifiers to check."
    check = DELETE_CHECKS[driver]
    if check == "process":
        if any(not isinstance(pid, int) or not 1 < pid <= 2147483647 for pid in identifiers):
            return False, f"The recorded {driver} process IDs are invalid."
        running = [pid for pid in identifiers if _process_exists(pid)]
        if running:
            return False, f"{driver} process {', '.join(map(str, running))} still exists."
        return True, f"Every recorded {driver} process exited."
    if check == "container":
        return _container_removal(evidence, driver, identifiers)
    if not isinstance(evidence.get("tool"), str):
        return False, f"The {driver} evidence has no reviewed tool path to list machines."
    command = _virsh(evidence["tool"], evidence["connection"]) + ["list", "--all", "--uuid"]
    remaining = _still_listed(command, DOMAIN_UUID, identifiers)
    if remaining is None:
        return False, "Cannot list every libvirt domain to confirm removal."
    if remaining:
        return False, f"libvirt domain {', '.join(remaining)} still exists."
    return True, "Every recorded libvirt domain is gone."


# Inputs: saved container evidence, driver, and container IDs. Outputs: (removed, reason).
# Purpose: confirm removal only through the reviewed backend, after proving it is the same daemon or
# store, for the node containers and every labeled volume and network Minikube deletes.
def _container_removal(evidence, driver, identifiers):
    backend = evidence.get("backend")
    if not isinstance(backend, dict) or not backend.get("command") or not backend.get("fingerprint"):
        return False, f"The {driver} evidence names no reviewed backend; another backend cannot prove removal."
    try:
        current = _fingerprint(backend["command"], driver)
    except RuntimeError:
        return False, f"Cannot verify the reviewed {driver} backend to confirm removal."
    if current != backend["fingerprint"]:
        return False, (
            f"The {driver} backend identity changed; a listing from another daemon or store cannot "
            "prove removal."
        )
    checks = (
        ("container", ["ps", "--all", "--no-trunc", "--format", "{{.ID}}"], CONTAINER_ID, identifiers),
        ("volume", ["volume", "ls", "--format", "{{.Name}}"], VOLUME_NAME, evidence.get("volumes") or []),
        (
            "network", ["network", "ls", "--no-trunc", "--format", "{{.ID}}"], CONTAINER_ID,
            [item.get("id") for item in evidence.get("networks") or []],
        ),
    )
    for noun, listing, pattern, recorded in checks:
        if not recorded:
            continue
        remaining = _still_listed(backend["command"] + listing, pattern, recorded)
        if remaining is None:
            return False, f"Cannot list every {driver} {noun} to confirm removal."
        if remaining:
            return False, f"{driver} {noun} {', '.join(remaining)} still exists."
    return True, f"Every recorded {driver} container, volume, and network is gone."


# Inputs: saved driver evidence. Outputs: whether every identified VM or container is gone.
# Purpose: treat unsupported drivers and unconfirmed machines as uncertain. Dependencies: removal.
def machines_removed(evidence):
    return removal(evidence)[0]


# Inputs: workspace-relative parts, entry kind, and packaged stage names. Outputs: known artifact.
# Purpose: recognize the exact shapes written by the CLI, Terraform, or the credential helper.
def _artifact(parts, directory, stages):
    root, *tail = parts
    if not tail:
        if directory:
            return root in {"stages", "state", "plans", "reports", "credentials"}
        return root in {"environment.json", "cluster-binding.json"}
    if root == "reports" and not directory and len(tail) == 1:
        name = Path(tail[0])
        return name.suffix == ".json" and (
            name.stem in REPORTS
            or name.stem in {f"applied-{stage}" for stage in stages}
            or any(re.fullmatch(rf"apply-{re.escape(stage)}-[a-f0-9]{{64}}", name.stem) for stage in stages)
        )
    if root == "state" and not directory and len(tail) == 1:
        return tail[0] == "recorded-objects.json" or any(
            tail[0] in (f"{stage}.tfstate", f"{stage}.tfstate.backup") for stage in stages
        )
    if root == "credentials":
        return tail == ["postgres"] if directory else (
            len(tail) == 2 and tail[0] == "postgres"
            and tail[1] in {
                "bundle.json", "ca.crt", "ca.key", "ca.srl", "server.crt", "server.csr",
                "server.ext", "server.key",
            }
        )
    if root == "plans":
        group, *rest = tail
        if group in PLAN_GROUPS:
            return not rest if directory else (
                len(rest) == 1 and bool(re.fullmatch(r"(?:consumed-)?[a-f0-9]{64}\.json", rest[0]))
            )
        if group == "archive":
            if not rest:
                return directory
            stage, _, stamp = rest.pop(0).rpartition("-")
            if stage not in stages or not stamp.isdecimal():
                return False
        elif group not in stages:
            return False
        return not rest if directory else len(rest) == 1 and rest[0] in PLAN_FILES
    if root != "stages" or tail[0] not in stages:
        return False
    stage, *rest = tail
    if not rest:
        return directory
    if rest[0] != ".terraform":
        source = STAGE_ROOT / stage / Path(*rest)
        return source.is_dir() if directory else (
            rest == ["environment.auto.tfvars.json"] or source.is_file()
        )
    if not directory and rest[1:] == ["terraform.tfstate"]:
        return True
    provider = (".terraform", "providers", "registry.terraform.io", "hashicorp", "kubernetes")
    if directory and len(rest) <= len(provider):
        return tuple(rest) == provider[:len(rest)]
    if len(rest) <= len(provider) or tuple(rest[:len(provider)]) != provider:
        return False
    backend = rest[len(provider):]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", backend[0]):
        return False
    if len(backend) == 1:
        return directory
    if not re.fullmatch(r"(?:darwin|linux)_(?:amd64|arm64)", backend[1]):
        return False
    return len(backend) == 2 if directory else (
        len(backend) == 3 and backend[2] in {
            "LICENSE.txt", f"terraform-provider-kubernetes_v{backend[0]}_x5"
        }
    )


# Inputs: workspace and optional plan files written during this operation. Outputs: nested inventory.
# Purpose: protect unknown files and links while excluding the lock and external archives.
def purge_inventory(workspace, *, exclude=()):
    stages = {stage.name for stage in STAGE_ROOT.iterdir() if stage.is_dir()}
    inventory = {"files": [], "directories": [], "unknown": []}
    stamps = {}
    pending = [workspace]
    while pending:
        for entry in sorted(pending.pop().iterdir()):
            relative = entry.relative_to(workspace)
            if relative.parts[0] in {".operation.lock", "archive"}:
                continue
            info = entry.lstat()
            mode = info.st_mode
            directory = stat.S_ISDIR(mode)
            if not (directory or stat.S_ISREG(mode)) or not _artifact(relative.parts, directory, stages):
                inventory["unknown"].append(str(relative))
            elif directory:
                inventory["directories"].append(str(relative))
                pending.append(entry)
            elif str(relative) not in exclude:
                inventory["files"].append(str(relative))
                # configure rewrites these sources and interface records for every CLI action.
                materialized = relative.parts[0] == "stages" and ".terraform" not in relative.parts
                if not materialized and str(relative) not in {"environment.json", "reports/interfaces.json"}:
                    stamps[str(relative)] = _file_stamp(info)
    return {**{key: sorted(paths) for key, paths in inventory.items()}, "stamps": stamps}


# Inputs: stat record. Outputs: review-stable identity and modification evidence. Dependencies: POSIX.
# Purpose: reject a substituted artifact even when it uses an allowed name.
def _file_stamp(info):
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


# Inputs: open directory, relative prefix, verified paths and file stamps. Outputs: none.
# Purpose: unlink only inventoried files without following symlinks or removing a nonempty directory.
def _purge_entries(fd, parent, files, directories, stamps):
    for name in sorted(os.listdir(fd)):
        path = parent / name
        if str(path) in files:
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode) or (
                str(path) in stamps and _file_stamp(info) != stamps[str(path)]
            ):
                raise RuntimeError(f"Workspace artifact changed after review: {path}.")
            os.unlink(name, dir_fd=fd)
        elif str(path) in directories:
            child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            try:
                _purge_entries(child, path, files, directories, stamps)
            finally:
                os.close(child)
            os.rmdir(name, dir_fd=fd)


# Inputs: workspace and reviewed inventory including files written by this operation. Outputs: none.
# Purpose: remove exact artifacts with directory-relative operations. Dependencies: POSIX filesystem.
def purge(workspace, inventory):
    fd = os.open(workspace, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _purge_entries(
            fd, Path(), set(inventory["files"]), set(inventory["directories"]), inventory["stamps"]
        )
    finally:
        os.close(fd)
