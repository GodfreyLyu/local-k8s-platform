"""Purpose: create one explicitly named Minikube profile through a reviewed plan, recreate it only
through a separately reviewed overwrite plan, and delete it only through a separately reviewed delete
plan, both for a profile this workspace created."""

import datetime as dt
import json
import os
import re
import shutil
import stat
import sys
from contextlib import nullcontext, suppress
from pathlib import Path

import delete_safety
import runtime
import secret_metadata
from io_utils import private_dir, read_json, run, sha256, write_json
from prerequisites import _sources

START_TIMEOUT_SECONDS = 1800
DELETE_TIMEOUT_SECONDS = 600
# Workspace entries that survive an archive: the held lock and earlier archives.
ARCHIVE_KEEP = {".operation.lock", "archive"}
WORKSPACE_FILES = ("keep", "archive", "purge")
CRD_RESOURCES = {*runtime.MANIFEST_KINDS.values(), "prometheuses.monitoring.coreos.com"}
# Unix sockets that a driver creates in each machine directory. krunkit binds its REST API and
# vmnet-helper network sockets there; other drivers are not checked because their names are unverified.
MACHINE_SOCKETS = {"krunkit": ("krunkit.sock", "vmnet-helper.sock")}
# Longest bindable Unix socket path in bytes: sun_path is 104 bytes on macOS and 108 on Linux,
# including the terminating NUL. A longer path makes vmnet-helper exit before the VM gets an address.
SOCKET_PATH_MAX = 103 if sys.platform == "darwin" else 107
# libkrun 1.19 formats both a u32 process ID and a u32 socket counter in this filename.
KRUN_TEMP_SOCKET = "krun-net-4294967295-4294967295.sock"
# Per-machine logs that locate a failed start. vmnet-helper runs before the VM boots, so its first
# ERROR line is the earliest network failure; without an interface the VM never gets an SSH address.
MACHINE_LOGS = {"krunkit": ("vmnet-helper.log", "krunkit.log", "serial.log")}
# Bounds for log excerpts copied into the private creation report.
LOG_READ_BYTES = 65536
LOG_LINE_CHARS = 300


# Inputs: none. Outputs: absolute minikube path and its reported version.
# Purpose: pin the executable used by the reviewed command. Dependencies: PATH lookup, minikube version.
def _minikube():
    path = shutil.which("minikube")
    if not path:
        raise RuntimeError(
            "minikube is not installed; install it (for example `brew install minikube`) and prepare a new plan."
        )
    path = str(Path(path).resolve())
    result = run([path, "version", "-o", "json"], timeout=30)
    try:
        version = json.loads(result.stdout).get("minikubeVersion", "")
    except json.JSONDecodeError:
        version = ""
    if result.returncode or not version:
        raise RuntimeError("Cannot read the minikube version; check the minikube installation.")
    return path, version


# Inputs: none. Outputs: Minikube home directory. Purpose: locate profile records without starting VMs.
# Dependencies: MINIKUBE_HOME convention (the variable may name the .minikube directory or its parent).
def _minikube_home():
    configured = os.environ.get("MINIKUBE_HOME")
    if not configured:
        return Path.home() / ".minikube"
    home = Path(os.path.abspath(configured))
    return home if home.name == ".minikube" else home / ".minikube"


# Inputs: configuration, Minikube binary, home, optional TMPDIR, and optional pinned driver backend
# variables. Outputs: command prefix. Purpose: select the same paths and backend for inspection and
# execution. Dependencies: Minikube environment, delete_safety.env_prefix.
def _minikube_command(config, minikube, home, *, tmpdir=None, environment=None):
    kubeconfig = config["cluster"]["kubeconfig"]
    if os.pathsep in kubeconfig:
        raise ValueError("Minikube requires one kubeconfig path without a path-list separator.")
    command = delete_safety.env_prefix(environment or {})
    command += [f"KUBECONFIG={kubeconfig}", f"MINIKUBE_HOME={home}"]
    if tmpdir is not None:
        command.append(f"TMPDIR={tmpdir}")
    return command + [minikube]


# Inputs: record path. Outputs: whether a directory entry exists, including a dangling symlink.
# Purpose: block creation on incomplete records and propagate unreadable paths. Dependencies: lstat.
def _record_exists(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


# Inputs: Minikube command prefix, home, and profile name. Outputs: whether any profile uses that name.
# Purpose: enforce create-only behavior for valid, stopped, and invalid profiles. Dependencies: minikube profile list.
def _profile_exists(command, home, name):
    profiles = home / "profiles"
    if _record_exists(profiles / name):
        return True
    result = run(command + ["profile", "list", "-o", "json"], timeout=60)
    try:
        listing = json.loads(result.stdout)
    except json.JSONDecodeError:
        listing = None
    if isinstance(listing, dict) and ("valid" in listing or "invalid" in listing):
        profiles = (listing.get("valid") or []) + (listing.get("invalid") or [])
        return any(item.get("Name") == name for item in profiles)
    # Minikube exits nonzero when no profile exists at all; only accept that with no profile records.
    if result.returncode and (not profiles.exists() or not any(profiles.iterdir())):
        return False
    raise RuntimeError("Cannot list Minikube profiles; inspect the Minikube installation.")


# Inputs: kubeconfig path. Outputs: decoded config with credentials redacted.
# Purpose: inspect entry names and references. Dependencies: non-raw kubectl config view.
def _kubeconfig_view(kubeconfig):
    if not _record_exists(kubeconfig):
        return {}
    result = run(
        ["kubectl", "--kubeconfig", str(kubeconfig), "config", "view", "-o", "json"],
        timeout=20,
    )
    if result.returncode:
        raise RuntimeError("Cannot read the selected kubeconfig.")
    try:
        view = json.loads(result.stdout)
    except json.JSONDecodeError:
        raise RuntimeError("Cannot decode the selected kubeconfig.") from None
    if not isinstance(view, dict) or view.get("kind") != "Config":
        raise RuntimeError("Cannot decode the selected kubeconfig.")
    return view


# Inputs: kubeconfig path and profile name. Outputs: kinds of conflicting entries.
# Purpose: preserve all entries Minikube could overwrite. Dependencies: _kubeconfig_view.
def _kubeconfig_conflicts(kubeconfig, name):
    view = _kubeconfig_view(kubeconfig)
    conflicts = []
    for kind in ("context", "cluster", "user"):
        entries = view.get(kind + "s")
        if entries is None:
            continue
        if not isinstance(entries, list) or any(
            not isinstance(item, dict) or not isinstance(item.get("name"), str) for item in entries
        ):
            raise RuntimeError("Cannot read names from the selected kubeconfig.")
        if any(item["name"] == name for item in entries):
            conflicts.append(kind)
    return conflicts


# Inputs: config path and profile name. Outputs: other contexts using profile-named entries.
# Purpose: prevent Minikube deletion from breaking another context. Dependencies: kubectl.
def _shared_kubeconfig_contexts(kubeconfig, name):
    return sorted(
        entry["name"]
        for entry in _kubeconfig_view(kubeconfig).get("contexts") or []
        if entry["name"] != name
        and any(entry["context"].get(key) == name for key in ("cluster", "user"))
    )


# Inputs: resolved configuration and Minikube command prefix. Outputs: fixed argument list.
# Purpose: express every reviewed cluster property explicitly. Dependencies: minikube start flags.
def _command(config, command):
    cluster, create = config["cluster"], config["cluster"]["create"]
    derived = config["derived"]["cluster"]
    command = command + [
        "start",
        f"--profile={cluster['name']}",
        f"--driver={create['driver']}",
        f"--nodes={create['nodes']}",
        f"--cpus={create['cpus']}",
        f"--memory={create['memory_mib']}mb",
        f"--disk-size={create['disk_mib']}mb",
        f"--kubernetes-version={create['kubernetes_version']}",
        f"--container-runtime={create['container_runtime']}",
        f"--cni={derived['cni']}",
    ]
    command += [f"--addons={addon}" for addon in derived["addons"]]
    # Keep the user's current context; every later command selects the context explicitly.
    command += [
        "--keep-context=true",
        "--interactive=false",
        "--delete-on-failure=false",
        "--wait=all",
    ]
    return command


# Inputs: configuration and the home path Minikube receives. Outputs: longest socket path, its byte length,
# and the limit, or None. Purpose: find the machine socket that must fit the OS limit. Dependencies: MACHINE_SOCKETS.
def _longest_socket(config, home):
    sockets = MACHINE_SOCKETS.get(config["cluster"]["create"]["driver"])
    if not sockets:
        return None
    # Minikube appends ".minikube" unless the argument already has that basename.
    data = home if home.name == ".minikube" else home / ".minikube"
    paths = [
        data / "machines" / node / socket
        for node in config["derived"]["cluster"]["nodes"]
        for socket in sockets
    ]
    longest = max(paths, key=lambda path: len(os.fsencode(path)))
    return _socket_evidence(longest)


# Inputs: socket path. Outputs: byte length and host limit for plan review. Dependencies: OS encoding.
# Purpose: apply the limit to the path actually passed to the socket API.
def _socket_evidence(path):
    return {"path": str(path), "bytes": len(os.fsencode(path)), "limit": SOCKET_PATH_MAX}


# Inputs: socket evidence and owning environment variable. Outputs: blocker text, or None.
# Purpose: report a path that cannot bind and identify the setting used to shorten it.
def _socket_blocker(socket, variable):
    if not socket or socket["bytes"] <= socket["limit"]:
        return None
    location = "Minikube home" if variable == "MINIKUBE_HOME" else "TMPDIR"
    return (
        f"{location} is too long for driver krunkit. The "
        f"socket path {socket['path']} is {socket['bytes']} bytes, above the {socket['limit']}-byte "
        f"Unix socket limit. Set {variable} to a shorter private directory and prepare a new plan."
    )


# Inputs: resolved krunkit executable. Outputs: the resolved linked libkrun path, if identifiable.
# Purpose: inspect the installed library rather than the krunkit build-time dylib version.
def _linked_libkrun(krunkit):
    otool = shutil.which("otool")
    if not otool or any(name.startswith("DYLD_") for name in os.environ):
        return None
    try:
        result = run([otool, "-L", str(krunkit)], timeout=10)
        linked = set()
        for line in result.stdout.splitlines():
            path = line.strip().partition(" (compatibility version ")[0]
            if not re.fullmatch(r"libkrun(?:\.[0-9.]+)?\.dylib", Path(path).name):
                continue
            if path.startswith(("@loader_path/", "@executable_path/")):
                path = krunkit.parent / path.split("/", 1)[1]
            if not Path(path).is_absolute():
                return None
            linked.add(Path(path).resolve(strict=True))
    except (RuntimeError, OSError):
        return None
    return linked.pop() if not result.returncode and len(linked) == 1 else None


# Inputs: configuration and the target snapshot. Outputs: the snapshot with startup evidence.
# Purpose: check krunkit sockets and pin the temp directory before any create or replacement.
def _check_startup(config, snapshot):
    machine = _longest_socket(config, Path(snapshot["home_argument"]))
    snapshot["machine_socket"] = machine
    if machine is None:
        return snapshot
    blockers = snapshot["blockers"]
    if blocker := _socket_blocker(machine, "MINIKUBE_HOME"):
        blockers.append(blocker)
    executable = shutil.which("krunkit")
    if not executable:
        blockers.append("Install krunkit before planning a start with the krunkit driver.")
        return snapshot
    krunkit = Path(executable).resolve()
    library = _linked_libkrun(krunkit)
    version = re.fullmatch(r"libkrun\.1\.([0-9]+)\.[0-9]+\.dylib", library.name) if library else None
    minor = int(version[1]) if version else None
    snapshot["krunkit"] = {"path": str(krunkit), "libkrun": str(library) if library else None}
    sockets = {}
    # With unresolved linkage, both known client socket layouts must fit.
    if minor is None or minor < 19:
        sockets["MINIKUBE_HOME"] = _socket_evidence(
            Path(machine["path"]).with_name("vmnet-helper.sock-krun.sock")
        )
    if minor is None or minor >= 19:
        tmpdir = Path(os.path.abspath(os.environ.get("TMPDIR") or "/tmp"))
        sockets["TMPDIR"] = _socket_evidence(tmpdir / KRUN_TEMP_SOCKET)
        if sockets["TMPDIR"]["bytes"] <= SOCKET_PATH_MAX and (
            not tmpdir.is_dir() or not os.access(tmpdir, os.W_OK | os.X_OK)
        ):
            blockers.append("TMPDIR must be an existing writable directory for the krunkit socket.")
        command = _minikube_command(
            config, snapshot["minikube"]["path"], snapshot["home_argument"], tmpdir=tmpdir
        )
        snapshot["command"] = _command(config, command)
    snapshot["client_sockets"] = sockets
    for variable, socket in sockets.items():
        if blocker := _socket_blocker(socket, variable):
            blockers.append(blocker)
    return snapshot


# Inputs: configuration and optional reviewed home argument. Outputs: host and target evidence.
# Purpose: bind a review to the host, tool, and absence of conflicting records. Dependencies: minikube, kubectl.
def _snapshot(config, *, home=None):
    minikube, version = _minikube()
    name = config["cluster"]["name"]
    home = home or _minikube_home()
    resolved_home = home.resolve()
    # Minikube appends ".minikube" unless the argument already has that basename.
    if resolved_home.name == ".minikube":
        home = resolved_home
    command = _minikube_command(config, minikube, home)
    profile_exists = _profile_exists(command, resolved_home, name)
    machines = [
        node
        for node in config["derived"]["cluster"]["nodes"]
        if _record_exists(resolved_home / "machines" / node)
    ]
    kubeconfig_conflicts = _kubeconfig_conflicts(Path(config["cluster"]["kubeconfig"]), name)
    blockers = []
    if profile_exists:
        blockers.append(
            f"Minikube profile {name} already exists; start it yourself and use cluster.mode=reuse, or choose a new cluster.name."
        )
    if machines:
        blockers.append(
            f"Minikube machine records already exist for {', '.join(machines)}; choose a new cluster.name."
        )
    blockers.extend(
        f"Kubeconfig {kind} {name} already exists; choose a new cluster.name."
        for kind in kubeconfig_conflicts
    )
    return {
        "host": {"platform": sys.platform, "machine": os.uname().machine},
        "minikube": {"path": minikube, "version": version},
        "minikube_home": str(resolved_home),
        "home_argument": str(home),
        "profile": name,
        "kubeconfig": config["cluster"]["kubeconfig"],
        "profile_exists": profile_exists,
        "machine_conflicts": machines,
        "kubeconfig_conflicts": kubeconfig_conflicts,
        "blockers": blockers,
        "command": _command(config, command),
    }


# Inputs: configuration and host snapshot. Outputs: the profile's in-guest kube-system UID.
# Purpose: verify the running local profile independently of the host context. Dependencies: Minikube SSH.
def _profile_uid(config, snapshot):
    name = snapshot["profile"]
    path = Path(snapshot["minikube_home"]) / "profiles" / name / "config.json"
    version = read_json(path)["KubernetesConfig"]["KubernetesVersion"]
    if not isinstance(version, str) or not re.fullmatch(
        r"v[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.+-]+)?", version
    ):
        raise RuntimeError("Cannot establish the Kubernetes version of the local profile.")
    command = _minikube_command(config, snapshot["minikube"]["path"], snapshot["home_argument"])
    # Minikube's kubeadm bootstrapper installs both files in the guest's persistent directory.
    result = run(
        command + [
            "ssh",
            f"--profile={name}",
            "--",
            "sudo",
            "-n",
            f"/var/lib/minikube/binaries/{version}/kubectl",
            "--kubeconfig=/var/lib/minikube/kubeconfig",
            "--request-timeout=10s",
            "get",
            "namespace",
            "kube-system",
            "-o=jsonpath='{.metadata.uid}'",
        ],
        timeout=30,
    )
    uid = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"[A-Za-z0-9-]+", uid):
        raise RuntimeError("Cannot read the API identity from the running local profile.")
    return uid


# Inputs: configuration and host snapshot. Outputs: the context's identity, verified against the guest.
# Purpose: prove the configured context reaches the running local profile. Dependencies: Minikube SSH, kubectl.
def _verified_identity(config, snapshot):
    profile_uid = _profile_uid(config, snapshot)
    observed = runtime._identity(config)
    if profile_uid != observed["kube_system_uid"]:
        raise RuntimeError("The selected context does not reach the running local profile.")
    return observed


# Inputs: recorded and observed identities. Outputs: whether they name the same cluster.
# Purpose: compare durable identity fields only. Dependencies: none.
def _same_identity(recorded, observed):
    # The kubeconfig hash changes with unrelated profiles; identity is the endpoint and kube-system UID.
    keys = ("context", "kubeconfig", "server", "kube_system_uid")
    return all(recorded.get(key) == observed[key] for key in keys)


# Inputs: resolved configuration and workspace. Outputs: (creation report, deleted flag), or (None, False).
# Purpose: accept a profile this workspace created, including one it later deleted. Dependencies: runtime reports.
def _workspace_creation(config, workspace):
    report = runtime._creation_report(config, workspace)
    if report is not None:
        return report, False
    report = runtime._creation_report(config, workspace, status="deleted")
    return report, report is not None


# Inputs: workspace, host snapshot, and creation report. Outputs: blocker text, or None.
# Purpose: pin the creation home and keep shared paths outside archived or purged files. Dependencies: none.
def _home_blocker(workspace, snapshot, creation):
    home = Path(snapshot["minikube_home"])
    if not creation.get("minikube_home"):
        return "The creation report has no recorded Minikube home to verify."
    if creation["minikube_home"] != str(home):
        return "The resolved Minikube home differs from the creation report."
    if (
        home.is_relative_to(workspace)
        or workspace.is_relative_to(home)
        or Path(snapshot["kubeconfig"]).is_relative_to(workspace)
        or Path(snapshot["home_argument"]).is_relative_to(workspace)
    ):
        return (
            "This requires separate archive paths. Keep Minikube home and kubeconfig outside the "
            "workspace and the workspace outside Minikube home."
        )
    return None


# Inputs: configuration, one recorded reference, CRD cache and optional metadata socket.
# Outputs: live metadata, or None when absent.
# Purpose: read existence and ownership without loading Secret data. Dependencies: kubectl GET.
def _live(config, reference, crds, socket_path):
    resource, name, namespace = (reference[key] for key in ("resource", "name", "namespace"))
    if resource == "secrets":
        return secret_metadata.get(socket_path, namespace, name)
    if resource in CRD_RESOURCES:
        if resource not in crds:
            crd = runtime._get(config, "customresourcedefinitions.apiextensions.k8s.io", resource)
            crds[resource] = crd is not None
        if not crds[resource]:
            return None
    item = runtime._get(config, resource, name, namespace)
    return item.get("metadata", {}) if item is not None else None


# Inputs: configuration, workspace, host snapshot, and creation report. Outputs: comparison record.
# Purpose: compare the live cluster with the recorded identity, Terraform state, and other objects this
# workspace created; raises RuntimeError when the cluster cannot be read. Dependencies: kubectl, private files.
def _reconcile(config, workspace, snapshot, creation):
    recorded = creation["identity"]
    kubeconfig = Path(snapshot["kubeconfig"])
    config_hash = sha256(kubeconfig)
    observed = _verified_identity(config, snapshot)
    identity = {
        "status": "match" if _same_identity(recorded, observed) else "mismatch",
        "recorded": {key: recorded.get(key) for key in ("server", "kube_system_uid")},
        "observed": {key: observed[key] for key in ("server", "kube_system_uid")},
    }
    resources = []
    crds = {}
    # Objects on a different cluster say nothing about this workspace's state, so skip them.
    if identity["status"] == "match":
        references = runtime._state_resources(workspace) + runtime._recorded_objects(workspace)
        needs_proxy = any(item["resource"] == "secrets" for item in references)
        with (secret_metadata.proxy(config) if needs_proxy else nullcontext()) as socket_path:
            for reference in references:
                live = _live(config, reference, crds, socket_path)
                observed_uid = live.get("uid") if live is not None else None
                if live is not None and (not isinstance(observed_uid, str) or not observed_uid):
                    raise RuntimeError(
                        f"Cannot establish the UID of {reference['resource']}/{reference['name']}."
                    )
                labels = (live or {}).get("labels") or {}
                owner = labels.get(runtime.ENVIRONMENT_LABEL)
                if live is None:
                    status = "missing"
                elif reference["uid"] and observed_uid != reference["uid"]:
                    status = "uid_mismatch"
                elif (
                    reference["source"].startswith("terraform:")
                    and owner != config["environment_id"]
                ):
                    status = "owner_mismatch"
                else:
                    status = "ok"
                resources.append(
                    {
                        **reference,
                        "status": status,
                        "observed_uid": observed_uid,
                        "observed_owner": owner,
                    }
                )
    if config_hash != sha256(kubeconfig):
        raise RuntimeError("The selected kubeconfig changed during comparison.")
    return {
        "identity": identity,
        "resources": resources,
        "crd_presence": crds,
        "kubeconfig_sha256": config_hash,
        "consistent": identity["status"] == "match"
        and all(item["status"] == "ok" for item in resources),
    }


# Inputs: resolved configuration and a workspace that created the profile. Outputs: overwrite evidence.
# Purpose: choose no change, recreation of a missing profile, or overwrite of a drifted one.
# Dependencies: _snapshot, _reconcile.
def _overwrite_snapshot(config, workspace, *, confirm_legacy_vm_removal=False):
    snapshot = _snapshot(config)
    name = config["cluster"]["name"]
    creation, deleted = _workspace_creation(config, workspace)
    snapshot.update(reconcile=None, delete_command=None, machine_evidence=None)
    if blocker := _home_blocker(workspace, snapshot, creation):
        snapshot.update(action="none", blockers=[blocker])
        return snapshot
    if not snapshot["profile_exists"]:
        # Leftover machine or kubeconfig records stay blockers; they are not ours to clean.
        snapshot["blockers"] += _review_vm_history(workspace, snapshot, confirm_legacy_vm_removal)
        if snapshot["blockers"]:
            snapshot["action"] = "none"
            return snapshot
        snapshot["action"] = "recreate-missing"
        return _check_startup(config, snapshot)
    if deleted:
        # This workspace deleted its own profile, so a profile with the name now has another creator.
        snapshot.update(
            action="none",
            blockers=[
                f"This workspace deleted its profile {name}; the existing profile with that name "
                "was created elsewhere and is never overwritten here."
            ],
        )
        return snapshot
    home = Path(snapshot["minikube_home"])
    try:
        initial_machine_evidence = delete_safety.machine_evidence(home, name)
        machine_error = None
    except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
        initial_machine_evidence, machine_error = None, str(error)
    try:
        reconcile = _reconcile(config, workspace, snapshot, creation)
    except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
        # A stopped or unreachable cluster may still hold intact data, so it never counts as drift.
        snapshot.update(
            action="none",
            blockers=[
                f"Cannot compare profile {name} with recorded state: {error} Start it yourself with "
                f"`minikube start -p {name}` and prepare a new plan; an unreadable cluster is never overwritten."
            ],
        )
        return snapshot
    write_json(workspace / "reports" / "cluster-reconcile.json", reconcile)
    snapshot["reconcile"] = reconcile
    if reconcile["consistent"]:
        snapshot.update(action="none", blockers=[])
        return snapshot
    snapshot.update(action="none", blockers=[])
    try:
        if machine_error is not None:
            raise RuntimeError(machine_error)
        # The comparison can outlast a VM restart; bind the review to the PIDs after it.
        machine_evidence = delete_safety.machine_evidence(home, name)
    except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
        snapshot["blockers"] = [f"Cannot verify Minikube machine evidence for overwrite: {error}"]
        return snapshot
    snapshot["machine_evidence"] = machine_evidence
    if (
        machine_evidence.get("driver") not in delete_safety.CONFIRMED_OVERWRITE_DRIVERS
        or not delete_safety.confirmable(machine_evidence)
    ):
        # Without verified exit evidence the replacement could start beside machines that never
        # stopped. Overwrite also starts a new profile, so it keeps the narrower live-tested set.
        snapshot["blockers"] = [
            f"Driver {machine_evidence.get('driver')} has no verified overwrite path that confirms its "
            "machines exited after `minikube delete`, so this skill cannot overwrite the profile. "
            f"Supported drivers: {', '.join(sorted(delete_safety.CONFIRMED_OVERWRITE_DRIVERS))}. "
            "Use `delete` to remove the profile, then plan a new cluster. Before any manual "
            f"recreation, verify profile {name} in Minikube home {home} against kubeconfig "
            f"{snapshot['kubeconfig']} and review the data loss."
        ]
        return snapshot
    if machine_evidence != initial_machine_evidence:
        snapshot["blockers"] = [
            "Minikube machine evidence changed during the comparison. Prepare a fresh overwrite plan."
        ]
        return snapshot
    snapshot["blockers"] = _review_vm_history(workspace, snapshot, confirm_legacy_vm_removal)
    if snapshot["blockers"]:
        return snapshot
    _check_startup(config, snapshot)
    if snapshot["blockers"]:
        return snapshot
    # The delete removes this profile's own machine and kubeconfig records; execution rechecks them.
    snapshot.update(
        action="overwrite",
        blockers=[],
        delete_command=(
            _minikube_command(config, snapshot["minikube"]["path"], snapshot["home_argument"])
            + ["delete", f"--profile={name}"]
        ),
    )
    return snapshot


# Inputs: workspace and plan ID. Outputs: reserved private archive directory.
# Purpose: verify archive placement before delete. Dependencies: writable directories on one filesystem.
def _reserve_archive(workspace, plan_id):
    parent = private_dir(workspace / "archive")
    if any((path.stat().st_mode & 0o300) != 0o300 for path in (workspace, parent)):
        raise RuntimeError(
            "Cannot reserve the archive. The workspace and archive directory must be writable."
        )
    if parent.stat().st_dev != workspace.stat().st_dev:
        raise RuntimeError("The archive must be on the same filesystem as the workspace.")
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    archive = parent / f"{stamp}-{plan_id[:12]}"
    archive.mkdir(mode=0o700)
    return archive


# Inputs: workspace and reserved archive. Outputs: none.
# Purpose: preserve workspace files after deletion is confirmed. Dependencies: same-filesystem rename.
def _archive_workspace(workspace, archive):
    for item in sorted(workspace.iterdir()):
        if item.name not in ARCHIVE_KEEP:
            item.rename(archive / item.name)


# Inputs: reviewed snapshot. Outputs: the pinned Minikube home argument.
# Purpose: ensure a home alias still resolves to the reviewed directory. Dependencies: local paths.
def _reviewed_home(snapshot):
    home = Path(snapshot["home_argument"])
    if str(home.resolve()) != snapshot["minikube_home"]:
        raise RuntimeError("The resolved Minikube home changed since review.")
    return home


# Inputs: reviewed snapshot, pinned home, consumed path and record. Outputs: none or refusal.
# Purpose: bind deletion dispatch to the same live PIDs after persisting the attempt marker.
def _record_delete_dispatch(snapshot, home, consumed, record):
    evidence = snapshot.get("machine_evidence")
    if not delete_safety.confirmable(evidence):
        raise RuntimeError("This driver's machine exit cannot be confirmed; minikube delete was not run.")
    record["deletion"] = "uncertain"
    write_json(consumed, record)
    try:
        current = delete_safety.machine_evidence(home, snapshot["profile"])
        if current != evidence:
            raise RuntimeError("Minikube machine evidence changed immediately before deletion.")
    except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
        record["deletion"] = "not-needed"
        raise RuntimeError(
            f"{error} Minikube delete was not run. Prepare a fresh plan."
        ) from None


# Inputs: resolved configuration, workspace, reviewed overwrite record, and a materialize callback.
# Outputs: creation report. Purpose: delete (overwrite only), archive, re-materialize, then start once.
# Dependencies: minikube, kubectl; materialize is the CLI's configure, passed in to avoid an import cycle.
def _execute_overwrite(config, workspace, review, materialize):
    plan_id, snapshot = review["plan_id"], review["snapshot"]
    consumed = workspace / "plans" / "cluster" / f"consumed-{plan_id}.json"
    archive = _reserve_archive(workspace, plan_id)
    record = {
        "status": "attempting",
        "plan_id": plan_id,
        "action": snapshot["action"],
        "deletion": "not-needed",
        "archive": str(archive),
        "machine_evidence": snapshot.get("machine_evidence"),
    }
    if "legacy_vm_removal" in snapshot:
        record["legacy_vm_removal"] = snapshot["legacy_vm_removal"]
    try:
        home = _reviewed_home(snapshot)
        write_json(consumed, record)
        if snapshot["action"] == "overwrite":
            if sha256(Path(snapshot["kubeconfig"])) != snapshot["reconcile"]["kubeconfig_sha256"]:
                raise RuntimeError("The selected kubeconfig changed since review.")
            _record_delete_dispatch(snapshot, home, consumed, record)
            try:
                result = run(snapshot["delete_command"], timeout=DELETE_TIMEOUT_SECONDS)
            except RuntimeError:
                record["status"] = "uncertain"
                raise RuntimeError(
                    "minikube delete did not finish. Inspect the profile. "
                    "The workspace was not archived."
                ) from None
            if result.returncode:
                record["deletion"] = "failed"
                raise RuntimeError(
                    "minikube delete failed. The workspace was not archived. "
                    "Inspect the profile before a new plan."
                )
            if not delete_safety.machines_removed(snapshot["machine_evidence"]):
                record["status"] = "uncertain"
                raise RuntimeError(
                    "VM removal could not be confirmed. The workspace was not archived and no "
                    "replacement was started."
                )
            record["deletion"] = "completed"
            write_json(consumed, record)
        # Inspect the reviewed home even if the ambient environment has changed.
        _reviewed_home(snapshot)
        residual = _snapshot(config, home=home)["blockers"]
        if residual:
            record["residual"] = residual
            raise RuntimeError(
                "Profile, machine, or kubeconfig records remain. The workspace was not archived. "
                + " ".join(residual)
            )
        _require_vm_history(workspace, snapshot, record)
    except (RuntimeError, ValueError, OSError):
        if record["status"] == "attempting":
            record["status"] = "failed"
        with suppress(OSError):
            archive.rmdir()
        write_json(consumed, record)
        raise
    except KeyboardInterrupt:
        # A started delete may have removed some machines; the outcome is unknown either way.
        if record["status"] == "attempting":
            record["status"] = "uncertain" if record["deletion"] == "uncertain" else "failed"
        record["interrupted"] = True
        with suppress(OSError):
            archive.rmdir()
        write_json(consumed, record)
        raise
    record["status"] = "archiving"
    write_json(consumed, record)
    progress = {key: record[key] for key in ("action", "deletion", "archive")}
    deletion = "The previous profile was deleted. " if record["deletion"] == "completed" else ""
    try:
        _archive_workspace(workspace, archive)
        materialize(config, workspace)
        write_json(workspace / "plans" / "cluster" / f"{plan_id}.json", review)
        write_json(
            workspace / "reports" / "cluster-recreated.json",
            {
                "plan_id": plan_id,
                **progress,
                "reconcile": snapshot["reconcile"],
                "recreated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            },
        )
    except (RuntimeError, ValueError, OSError) as error:
        raise RuntimeError(
            f"{deletion}Preparing the archive at {archive} or the new workspace failed "
            f"({error}). Inspect both directories before any new plan."
        ) from None
    try:
        return _execute(config, workspace, review, previous=progress)
    except (RuntimeError, ValueError, OSError) as error:
        raise RuntimeError(
            f"{deletion}The previous workspace was archived at {archive}. Replacement: {error}"
        ) from None


# Inputs: log path. Outputs: the first ERROR line, shortened, or None. Purpose: name the earliest
# helper failure without copying whole logs. Dependencies: POSIX nonblocking open and regular files.
def _first_error(path):
    try:
        # Validate the opened file, since the path could be replaced between a stat and an open.
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            if not stat.S_ISREG(os.fstat(descriptor).st_mode):
                return None
            text = os.read(descriptor, LOG_READ_BYTES).decode("utf-8", errors="replace")
        finally:
            os.close(descriptor)
    except OSError:
        return None
    line = next((line for line in text.splitlines() if line.startswith("ERROR")), None)
    return line[:LOG_LINE_CHARS] if line else None


# Inputs: configuration, reviewed snapshot, and captured minikube output (None after a timeout or
# interrupt). Outputs: failure stage, first error, exit reason, and log paths. Purpose: tell the
# reviewer where the start stopped. Dependencies: Minikube home layout and MACHINE_LOGS.
def _start_failure(config, snapshot, output=None):
    home = Path(snapshot["minikube_home"])
    logs = [home / "logs" / "lastStart.txt"]
    first_error = stage = None
    for node in config["derived"]["cluster"]["nodes"]:
        machine = home / "machines" / node
        logs += [machine / name for name in MACHINE_LOGS.get(config["cluster"]["create"]["driver"], ())]
        if first_error is None and (error := _first_error(machine / "vmnet-helper.log")):
            stage, first_error = "network", f"{node}: {error}"
    # Minikube prints a stable reason code such as GUEST_PROVISION when it gives up.
    reason = re.search(r"Exiting due to ([A-Z][A-Z0-9_]+)", output or "")
    reason = reason[1] if reason else None
    existing_logs = []
    for path in logs:
        with suppress(OSError):
            if path.is_file():
                existing_logs.append(str(path))
    return {
        "stage": stage or ("minikube" if reason else "unknown"),
        "first_error": first_error,
        "minikube_reason": reason,
        "logs": existing_logs,
    }


# Inputs: failure record from _start_failure. Outputs: one sentence for the CLI error.
# Purpose: surface the failed stage and log paths without reading the report. Dependencies: none.
def _failure_hint(failure):
    detail = failure["first_error"] or failure["minikube_reason"] or "no recognized error"
    logs = ", ".join(failure["logs"]) or "none found"
    return f"Failed stage: {failure['stage']} ({detail}). Logs: {logs}."


# Inputs: configuration, workspace, reviewed record, and optional overwrite progress. Outputs: creation report.
# Purpose: run the exact reviewed command once and preserve any partial result. Dependencies: minikube, kubectl.
def _execute(config, workspace, review, *, previous=None):
    plan_id, snapshot = review["plan_id"], review["snapshot"]
    _reviewed_home(snapshot)
    consumed = workspace / "plans" / "cluster" / f"consumed-{plan_id}.json"
    report_path = workspace / "reports" / "cluster.json"
    record = {
        "status": "attempting",
        "plan_id": plan_id,
        "profile": config["cluster"]["name"],
        "context": config["cluster"]["context"],
        "minikube_home": snapshot["minikube_home"],
        "runtime_acceptance": "pending",
        **(previous or {}),
    }
    # Inputs: current attempt record and its two paths. Outputs: both updated artifacts.
    # Purpose: synchronize the consumed plan and creation report. Dependencies: private JSON writes.
    def save():
        write_json(consumed, record)
        write_json(report_path, record)

    result = None
    try:
        save()
        # A timeout can leave krunkit or vmnet-helper running after Minikube is killed.
        with suppress(RuntimeError):
            result = run(snapshot["command"], timeout=START_TIMEOUT_SECONDS)
        if result is None or result.returncode:
            record["status"] = "uncertain" if result is None else "failed"
            save()
            output = None if result is None else result.stdout + "\n" + result.stderr
            record["failure"] = _start_failure(config, snapshot, output)
            save()
            hint = _failure_hint(record["failure"])
            if result is None:
                raise RuntimeError(
                    f"minikube start did not finish. Inspect the profile before any further step. {hint}"
                )
            raise RuntimeError(
                f"minikube start failed; the partial profile was preserved. {hint} "
                "Review these logs and `minikube logs` for this profile before deciding on recovery."
            )

        try:
            identity = runtime._identity(config)
            if not runtime._bind(config, workspace, identity, initial_creation=True):
                raise RuntimeError("An existing workspace binding differs from the new cluster.")
        except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
            record.update(status="uncertain", post_check=str(error))
            save()
            raise RuntimeError(
                "Minikube started but its identity could not be verified and saved; "
                "inspect the preserved profile and creation report."
            ) from None

        # Once the binding exists, optional CIDR discovery cannot undo the confirmed creation.
        record.update(status="created", identity=identity, binding_established=True)
        save()
        try:
            record["suggested_api_server_cidrs"] = sorted(runtime._api_peers(config))
        except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
            record["post_check"] = str(error)
        save()
    except KeyboardInterrupt:
        collect_logs = False
        if record["status"] == "attempting":
            record["status"] = "uncertain"
            if result is None or result.returncode:
                collect_logs = True
            else:
                record["post_check"] = "Interrupted while verifying or saving the cluster identity."
        elif record["status"] == "created" and "suggested_api_server_cidrs" not in record:
            record.setdefault("post_check", "Suggested API server CIDRs are unavailable after interruption.")
        record["interrupted"] = True
        save()
        if collect_logs:
            record["failure"] = _start_failure(config, snapshot)
            save()
        raise
    return record


# Inputs: resolved configuration and workspace. Outputs: whether this workspace created the profile.
# Purpose: gate cluster-contacting actions in create mode. Dependencies: the private creation report.
def created(config, workspace):
    return runtime._creation_report(config, workspace) is not None


# Inputs: workspace and overwrite snapshot. Outputs: review fields that describe the overwrite.
# Purpose: show the deletion, data loss, and drift evidence before authorization. Dependencies: none.
def _overwrite_summary(workspace, snapshot):
    reconcile = snapshot["reconcile"]
    summary = {
        "action": snapshot["action"],
        "delete_command": snapshot["delete_command"],
        "machine_evidence": snapshot.get("machine_evidence"),
        "archive_directory": str(workspace / "archive"),
        "reconcile": None,
    }
    if "legacy_vm_removal" in snapshot:
        summary["legacy_vm_removal"] = snapshot["legacy_vm_removal"]
    if reconcile is not None:
        summary["reconcile"] = {
            "identity": reconcile["identity"],
            "checked": len(reconcile["resources"]),
            "differences": [item for item in reconcile["resources"] if item["status"] != "ok"],
            "report": str(workspace / "reports" / "cluster-reconcile.json"),
        }
    if snapshot["action"] != "none":
        summary["effects"] = (
            "Every workspace file moves to the archive directory. The new cluster starts empty: "
            "data on the deleted profile, including PersistentVolumes, is lost. Prerequisites, "
            "stages, and credentials need new reviewed plans."
        )
    return summary


# Inputs: resolved create-mode configuration, workspace, optional reviewed ID, execution and overwrite
# flags, and the CLI's configure function. Outputs: plan, preview, or creation report.
# Purpose: one reviewed create workflow plus an explicit overwrite path. Dependencies: private plans.
def cluster(
    config, workspace, plan_id=None, execute=False, overwrite=False, materialize=None, *,
    confirm_legacy_vm_removal=False,
):
    directory = workspace / "plans" / "cluster"
    creation, deleted = _workspace_creation(config, workspace)
    is_created = creation is not None and not deleted
    if overwrite and creation is None:
        raise RuntimeError(
            "--overwrite applies only to a profile this workspace created; without a creation report, "
            "plan a normal creation and inspect any earlier failed attempt first."
        )
    if deleted and not overwrite:
        # The kept state and binding describe the deleted cluster; a new one needs a fresh workspace.
        raise RuntimeError(
            "This workspace deleted its profile and kept its files. Use `cluster --overwrite` to "
            "archive them and recreate the profile, or `delete --workspace-files archive` first."
        )
    if is_created and not overwrite:
        report = read_json(workspace / "reports" / "cluster.json")
        return {
            **report,
            "note": "This workspace already created the profile; no change is planned. Use "
            "`cluster --overwrite` to compare it with recorded state and plan a recreation.",
        }

    # Inputs: none. Outputs: current evidence for the selected plan kind. Dependencies: the snapshots above.
    def current():
        if overwrite:
            return _overwrite_snapshot(
                config, workspace, confirm_legacy_vm_removal=confirm_legacy_vm_removal
            )
        return _check_startup(config, _snapshot(config))

    if plan_id is None:
        review = {
            "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "config_sha256": runtime._digest(config),
            "source_hashes": _sources(),
            "snapshot": current(),
        }
        # Only overwrite reviews carry the flag, so earlier create plan IDs keep their contents.
        if overwrite:
            review["overwrite"] = True
            if confirm_legacy_vm_removal:
                review["confirm_legacy_vm_removal"] = True
        review["plan_id"] = runtime._digest(review)
        write_json(directory / f"{review['plan_id']}.json", review)
    else:
        review = read_json(directory / f"{plan_id}.json")
        recorded = review.pop("plan_id")
        if recorded != plan_id or runtime._digest(review) != plan_id:
            raise RuntimeError("Cluster plan ID or contents changed; prepare a fresh plan.")
        review["plan_id"] = recorded
        if review.get("overwrite", False) != overwrite:
            raise RuntimeError(
                "This cluster plan was prepared with a different --overwrite setting; repeat it exactly."
            )
        if review.get("confirm_legacy_vm_removal", False) != confirm_legacy_vm_removal:
            raise RuntimeError("Repeat the reviewed --confirm-legacy-vm-removal setting exactly.")
        if (directory / f"consumed-{plan_id}.json").exists():
            raise RuntimeError(
                "Cluster plan was consumed; inspect the profile and its report before any new plan."
            )
        if (
            review["config_sha256"] != runtime._digest(config)
            or review["source_hashes"] != _sources()
        ):
            raise RuntimeError("Configuration or sources changed; prepare a fresh cluster plan.")
        if review["snapshot"]["blockers"]:
            raise RuntimeError(
                "The reviewed cluster plan is blocked; resolve it and prepare a new plan."
            )
        if execute:
            if overwrite and review["snapshot"]["action"] == "none":
                raise RuntimeError("The reviewed overwrite plan has no change to execute.")
            if current() != review["snapshot"]:
                raise RuntimeError(
                    "Host, Minikube, profile, machine, kubeconfig, or recorded-state evidence changed since review; prepare a fresh plan."
                )
            if overwrite:
                return _execute_overwrite(config, workspace, review, materialize)
            return _execute(config, workspace, review)
    snapshot = review["snapshot"]
    unchanged = overwrite and snapshot["action"] == "none"
    if snapshot["blockers"]:
        status = "blocked"
    elif unchanged:
        status = "unchanged"
    else:
        status = "planned" if plan_id is None else "preview"
    result = {
        "status": status,
        "plan_id": review["plan_id"],
        "review": str(directory / f"{review['plan_id']}.json"),
        "profile": snapshot["profile"],
        "kubeconfig": snapshot["kubeconfig"],
        "minikube": snapshot["minikube"],
        "minikube_home": snapshot["minikube_home"],
        "host": snapshot["host"],
        "cluster": {**config["cluster"]["create"], **config["derived"]["cluster"]},
        "blockers": snapshot["blockers"],
        "command": snapshot["command"],
        "requires_execute": not snapshot["blockers"] and not unchanged,
    }
    if overwrite:
        result["overwrite"] = _overwrite_summary(workspace, snapshot)
    return result


# Inputs: workspace. Outputs: sorted top-level entry names other than the lock and archives.
# Purpose: bind the files a delete plan archives or removes to the review. Dependencies: directory listing.
def _workspace_entries(workspace):
    return sorted(item.name for item in workspace.iterdir() if item.name not in ARCHIVE_KEEP)


# Inputs: workspace and PIDs covered by a proposed delete. Outputs: legacy records and a blocker flag.
# Purpose: check unresolved VMs independently of whether Minikube currently lists the profile.
def _vm_removal_history(workspace, covered=()):
    legacy, unconfirmed = {}, False
    for group in ("cluster", "cluster-delete"):
        for path in sorted((workspace / "plans" / group).glob("consumed-*.json")):
            record = read_json(path)
            if record.get("deletion") not in {"uncertain", "failed"}:
                continue
            evidence = record.get("machine_evidence")
            if group == "cluster" and evidence is None:
                legacy[path.name] = runtime._digest(record)
                continue
            if delete_safety.confirmable(evidence):
                # Machines the proposed delete identifies itself are checked by that delete.
                remaining = delete_safety.without(evidence, covered)
                if not delete_safety.evidence_ids(remaining) or delete_safety.machines_removed(remaining):
                    continue
            unconfirmed = True
    return legacy, unconfirmed


# Inputs: workspace, proposed action snapshot and legacy acknowledgment. Outputs: safe blockers.
# Purpose: bind independently checked legacy attempts to an absent-profile recovery plan.
def _review_vm_history(workspace, snapshot, confirm_legacy_vm_removal):
    covered = delete_safety.evidence_ids(snapshot.get("machine_evidence"))
    legacy, unconfirmed = _vm_removal_history(workspace, covered)
    blockers = []
    if unconfirmed:
        blockers.append("A prior attempt has unconfirmed VM removal. Workspace files are preserved.")
    if legacy:
        if (
            confirm_legacy_vm_removal and not snapshot["profile_exists"]
            and not snapshot["machine_conflicts"] and not snapshot["kubeconfig_conflicts"]
        ):
            snapshot["legacy_vm_removal"] = legacy
        else:
            blockers.append(
                "Earlier overwrite records lack VM evidence. Independently verify VM removal "
                "with the host driver. Once the profile, machine, and kubeconfig records are "
                "absent, prepare an overwrite or archive plan with --confirm-legacy-vm-removal."
            )
    return blockers


# Inputs: workspace, reviewed snapshot and attempt record. Outputs: none or refusal.
# Purpose: verify VM exit for current and prior attempts before handling workspace files.
def _require_vm_history(workspace, snapshot, record):
    if record["deletion"] == "completed":
        # This is the final check before workspace handling; the stored result always reflects it.
        removed, reason = delete_safety.removal(snapshot["machine_evidence"])
        record["machine_check"] = {"removed": removed, "reason": reason, "stage": "final"}
        if not removed:
            record.update(status="uncertain", deletion="uncertain")
            raise RuntimeError(
                f"VM removal could not be confirmed: {reason} Workspace files are unchanged."
            )
    legacy, unconfirmed = _vm_removal_history(workspace)
    if unconfirmed or legacy != snapshot.get("legacy_vm_removal", {}):
        raise RuntimeError(
            "Prior VM removal could not be confirmed. Workspace files are unchanged. Prepare a fresh plan."
        )


# Inputs: the workspace's creation report. Outputs: (Minikube home argument, blocker text or None).
# Purpose: pass Minikube exactly the directory Python inspects. Minikube uses MINIKUBE_HOME as-is when
# its basename is `.minikube` and appends `.minikube` otherwise, so the recorded, resolved data
# directory is passed directly. An alias could be repointed between checks and dispatch, so a
# directory reachable only through one is refused. Dependencies: local paths.
def _delete_home(creation):
    recorded = creation.get("minikube_home")
    if not recorded:
        # _home_blocker reports the missing record; the ambient home is only displayed.
        return _minikube_home(), None
    home = Path(recorded)
    if home.name != ".minikube":
        return home, (
            f"The recorded Minikube home {home} is not named .minikube, so Minikube would use "
            f"{home / '.minikube'} instead; it could be reached only through an alias, which delete refuses."
        )
    if str(home.resolve()) != recorded:
        return home, (
            f"The recorded Minikube home {home} now resolves through a symbolic link to {home.resolve()}; "
            "deletion through an alias that can change before dispatch is refused."
        )
    return home, None


# Inputs: resolved Minikube home, profile name, and reviewed machine names. Outputs: machine records
# that exist for the profile. Purpose: find residual records for every node, including nodes added
# after creation (NAME-mNN), not only the configured ones. Dependencies: directory listing.
def _profile_machine_records(home, name, reviewed=()):
    machines = home / "machines"
    found = {machine for machine in reviewed if _record_exists(machines / machine)}
    with suppress(FileNotFoundError):
        pattern = rf"{re.escape(name)}(?:-m[0-9]{{2,}})?"
        found.update(entry.name for entry in machines.iterdir() if re.fullmatch(pattern, entry.name))
    return sorted(found)


# Inputs: configuration, workspace, file mode, and optional reviewed ID.
# Outputs: delete evidence with action delete, already-absent, or none.
# Purpose: delete only a verified profile this workspace created. Dependencies: _snapshot, _verified_identity.
def _delete_snapshot(config, workspace, files, *, plan_id=None, confirm_legacy_vm_removal=False):
    name = config["cluster"]["name"]
    creation, deleted = _workspace_creation(config, workspace)
    home_argument, home_problem = _delete_home(creation)
    snapshot = _snapshot(config, home=home_argument)
    # The start command and its collision blockers describe a new profile, not this deletion.
    del snapshot["command"]
    entries = _workspace_entries(workspace)
    snapshot.update(
        action="none",
        blockers=[],
        delete_command=None,
        data_loss=None,
        kubeconfig_sha256=None,
        workspace_entries=entries,
        machine_evidence=None,
    )
    blockers = snapshot["blockers"]
    if blocker := home_problem or _home_blocker(workspace, snapshot, creation):
        blockers.append(blocker)
        return snapshot
    if files == "purge":
        # The plan cannot contain its own filename before its ID has been computed.
        exclude = (f"plans/cluster-delete/{plan_id}.json",) if plan_id else ()
        inventory = delete_safety.purge_inventory(workspace, exclude=exclude)
        snapshot["purge_inventory"] = inventory
        if inventory["unknown"]:
            blockers.append(
                "Purge found unknown workspace entries. Move them and prepare a new plan: "
                + ", ".join(inventory["unknown"])
            )
    if not snapshot["profile_exists"]:
        blockers.extend(_review_vm_history(workspace, snapshot, confirm_legacy_vm_removal))
        machines = _profile_machine_records(
            Path(snapshot["minikube_home"]), name, snapshot["machine_conflicts"]
        )
        leftovers = [
            *(f"machine {machine}" for machine in machines),
            *(f"kubeconfig {kind} {name}" for kind in snapshot["kubeconfig_conflicts"]),
        ]
        if leftovers:
            # Records without a profile are not proven to be ours, so they are never cleaned here.
            blockers.append(
                f"Profile {name} is absent but these records remain: {', '.join(leftovers)}. "
                "Inspect and remove them yourself, then prepare a new plan."
            )
        if deleted and files == "keep":
            blockers.append("This workspace already deleted its profile and kept its files.")
        snapshot["action"] = "already-absent"
        return snapshot
    if deleted:
        blockers.append(
            f"This workspace already deleted its profile {name}; the existing profile with that "
            "name was created elsewhere and is never deleted here."
        )
        return snapshot
    kubeconfig = Path(snapshot["kubeconfig"])
    home = Path(snapshot["minikube_home"])
    try:
        config_hash = sha256(kubeconfig)
        if shared := _shared_kubeconfig_contexts(kubeconfig, name):
            blockers.append("Other kubeconfig contexts use profile entries: " + ", ".join(shared))
            return snapshot
        # Check the driver first: without independent exit evidence, a delete can never be confirmed.
        # The profile record names the driver; the check path follows it, not the configuration.
        initial_machine_evidence = delete_safety.machine_evidence(home, name)
        driver = initial_machine_evidence.get("driver")
        if not delete_safety.confirmable(initial_machine_evidence):
            snapshot["machine_evidence"] = initial_machine_evidence
            blockers.append(
                f"Driver {driver} has no independent check that its machines "
                "exited after `minikube delete`, so this skill cannot confirm a deletion. Supported "
                f"drivers: {', '.join(sorted(delete_safety.CONFIRMED_DELETE_DRIVERS))}. "
                "Profile identity and data loss remain unverified. Before any manual deletion, "
                f"verify profile {name} in Minikube home {home} against kubeconfig {kubeconfig}, "
                "and review the data loss."
            )
            return snapshot
        if driver != config["cluster"]["create"]["driver"]:
            snapshot["machine_evidence"] = initial_machine_evidence
            blockers.append(
                f"Profile {name} records driver {driver}, but this workspace created it with driver "
                f"{config['cluster']['create']['driver']}; it is not the profile this workspace "
                "created and is never deleted here."
            )
            return snapshot
        observed = _verified_identity(config, snapshot)
        if not _same_identity(creation["identity"], observed):
            snapshot["identity"] = {
                "recorded": {
                    key: creation["identity"].get(key) for key in ("server", "kube_system_uid")
                },
                "observed": {key: observed[key] for key in ("server", "kube_system_uid")},
            }
            blockers.append(
                f"Profile {name} is not the cluster this workspace created; it is never deleted "
                "here. Inspect it and delete it yourself if that is intended."
            )
            return snapshot
        data_loss = delete_safety.data_loss(config, workspace)
        # Inventory can outlast a VM restart or container replacement; bind the review to the
        # native identifiers at its end.
        machine_evidence = delete_safety.machine_evidence(home, name)
        if machine_evidence != initial_machine_evidence:
            blockers.append(
                "Minikube machine evidence changed during inventory. Prepare a fresh delete plan."
            )
            return snapshot
        if config_hash != sha256(kubeconfig):
            raise RuntimeError("The selected kubeconfig changed during inspection.")
    except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
        # A stopped or unreachable profile cannot prove its identity, so it is never deleted.
        blockers.append(
            f"Cannot verify profile {name}: {error} Start it yourself with `minikube start -p {name}` "
            "and prepare a new plan; an unverified profile is never deleted."
        )
        return snapshot
    # Unmanaged data does not block the plan itself: the same confirmation that names the profile
    # must accept it explicitly, and execution refuses without that acceptance.
    snapshot.update(
        action="delete",
        data_loss=data_loss,
        kubeconfig_sha256=config_hash,
        machine_evidence=machine_evidence,
        # Minikube inherits the same pinned backend variables as the inspection and removal checks.
        delete_command=(
            _minikube_command(
                config, snapshot["minikube"]["path"], snapshot["home_argument"],
                environment=(machine_evidence.get("backend") or {}).get("environment"),
            )
            + ["delete", f"--profile={name}"]
        ),
    )
    blockers.extend(_review_vm_history(workspace, snapshot, confirm_legacy_vm_removal))
    return snapshot


# Inputs: workspace, reviewed inventory, and executing plan ID. Outputs: removed top-level entries.
# Purpose: verify late workspace changes and unlink approved artifacts while the workspace lock is held.
def _purge_workspace(workspace, reviewed, plan_id):
    generated = (
        f"plans/cluster-delete/{plan_id}.json",
        f"plans/cluster-delete/consumed-{plan_id}.json",
    )
    inventory = delete_safety.purge_inventory(workspace, exclude=generated)
    if inventory != reviewed:
        raise RuntimeError("The nested workspace inventory changed after review.")
    removed = _workspace_entries(workspace)
    inventory["files"].extend(generated)
    delete_safety.purge(workspace, inventory)
    if [item.name for item in workspace.iterdir()] == [".operation.lock"]:
        # The held descriptor keeps the lock valid; a concurrent new lock makes rmdir fail harmlessly.
        (workspace / ".operation.lock").unlink()
        with suppress(OSError):
            workspace.rmdir()
    return removed


# Inputs: configuration, workspace, reviewed delete record, the CLI's configure function, and the
# user's recorded confirmation. Outputs: deletion report.
# Purpose: delete once, confirm no records remain, then keep, archive, or purge.
# Dependencies: minikube, kubectl; materialize is passed in to avoid an import cycle.
def _execute_delete(config, workspace, review, materialize, *, confirmation=None):
    plan_id, snapshot = review["plan_id"], review["snapshot"]
    files = review["delete"]["workspace_files"]
    consumed = workspace / "plans" / "cluster-delete" / f"consumed-{plan_id}.json"
    report_path = workspace / "reports" / "cluster-delete.json"
    # The archive is reserved before anything is deleted, so a failure here changes nothing.
    archive = _reserve_archive(workspace, plan_id) if files == "archive" else None
    record = {
        "status": "attempting",
        "plan_id": plan_id,
        "profile": snapshot["profile"],
        "action": snapshot["action"],
        "workspace_files": files,
        "deletion": "not-needed",
        "archive": str(archive) if archive else None,
        "machine_evidence": snapshot["machine_evidence"],
        "confirmation": confirmation,
    }
    if "legacy_vm_removal" in snapshot:
        record["legacy_vm_removal"] = snapshot["legacy_vm_removal"]
    try:
        home = _reviewed_home(snapshot)
        write_json(consumed, record)
        if snapshot["action"] == "delete":
            if sha256(Path(snapshot["kubeconfig"])) != snapshot["kubeconfig_sha256"]:
                raise RuntimeError("The selected kubeconfig changed since review.")
            _record_delete_dispatch(snapshot, home, consumed, record)
            try:
                result = run(snapshot["delete_command"], timeout=DELETE_TIMEOUT_SECONDS)
            except RuntimeError:
                record["status"] = "uncertain"
                raise RuntimeError(
                    "minikube delete did not finish. Inspect the profile; the workspace files are "
                    "unchanged."
                ) from None
            if result.returncode:
                record["deletion"] = "failed"
                raise RuntimeError(
                    "minikube delete failed. The workspace files are unchanged; inspect the "
                    "profile before a new plan."
                )
            # A zero exit code is not evidence: the native VM or container check decides.
            removed, reason = delete_safety.removal(snapshot["machine_evidence"])
            record["machine_check"] = {"removed": removed, "reason": reason}
            if not removed:
                record["status"] = "uncertain"
                raise RuntimeError(
                    f"VM or container removal could not be confirmed: {reason} "
                    "Workspace files are unchanged."
                )
            record["deletion"] = "completed"
            write_json(consumed, record)
        _reviewed_home(snapshot)
        residual = _snapshot(config, home=home)["blockers"]
        # The configured nodes are not the whole profile: check every reviewed machine and any
        # NAME-mNN record, such as a node added after creation.
        configured = set(config["derived"]["cluster"]["nodes"])
        reviewed = (snapshot["machine_evidence"] or {}).get("machines") or []
        residual += [
            f"Minikube machine record {machine} remains."
            for machine in _profile_machine_records(Path(snapshot["minikube_home"]), snapshot["profile"], reviewed)
            if machine not in configured
        ]
        if residual:
            record["residual"] = residual
            raise RuntimeError(
                "Profile, machine, or kubeconfig records remain. The workspace files are unchanged. "
                + " ".join(residual)
            )
        _require_vm_history(workspace, snapshot, record)
    except (RuntimeError, ValueError, OSError):
        if record["status"] == "attempting":
            record["status"] = "failed"
        if archive is not None:
            with suppress(OSError):
                archive.rmdir()
        write_json(consumed, record)
        write_json(report_path, record)
        raise
    except KeyboardInterrupt:
        # A started delete may have removed some machines; the outcome is unknown either way.
        if record["status"] == "attempting":
            record["status"] = "uncertain" if record["deletion"] == "uncertain" else "failed"
        record["interrupted"] = True
        if archive is not None:
            with suppress(OSError):
                archive.rmdir()
        write_json(consumed, record)
        write_json(report_path, record)
        raise
    record.update(status="deleted", deleted_at=dt.datetime.now(dt.timezone.utc).isoformat())
    write_json(consumed, record)
    deletion = "The profile was deleted. " if record["deletion"] == "completed" else ""
    try:
        if files == "keep":
            # A deleted status closes every cluster-contacting action for this workspace.
            creation, _ = _workspace_creation(config, workspace)
            write_json(
                workspace / "reports" / "cluster.json",
                {
                    **creation,
                    "status": "deleted",
                    "deleted_at": record["deleted_at"],
                    "delete_plan_id": plan_id,
                },
            )
            write_json(report_path, record)
        elif files == "archive":
            _archive_workspace(workspace, archive)
            materialize(config, workspace)
            write_json(workspace / "reports" / "cluster-deleted.json", record)
        else:
            record["removed"] = _purge_workspace(workspace, snapshot["purge_inventory"], plan_id)
    except (RuntimeError, ValueError, OSError) as error:
        raise RuntimeError(
            f"{deletion}Handling the workspace files ({files}) failed: {error}. Inspect the "
            "workspace before any new plan."
        ) from None
    return record


# Inputs: delete snapshot. Outputs: statements the operator affirms by confirming the profile name,
# or an empty list when nothing will be deleted. Purpose: the workspace lock coordinates only this
# tool, and Minikube deletes by name, so exclusivity and quiescence must come from the operator.
def _operator_statements(snapshot):
    if snapshot.get("action") != "delete":
        return []
    evidence = snapshot.get("machine_evidence") or {}
    backend = evidence.get("backend")
    target = f"its {evidence.get('driver')} driver backend"
    if backend:
        target += f" ({backend['privilege']} access, identity {backend['fingerprint']})"
    return [
        f"No other Minikube, driver, or tool operation touches profile {snapshot['profile']} or "
        f"{target} until native removal is verified.",
        "No Kubernetes writer changes cluster data from the final inventory through dispatch.",
    ]


# Inputs: reviewed and current delete snapshots. Outputs: changed fields, data-loss object changes by
# UID, newly listed unmanaged data, and new blockers. Purpose: show the reviewer exactly why an
# approval no longer applies. Dependencies: the data_loss shape from delete_safety.
def _delete_drift(reviewed, current):
    changed = sorted(key for key in reviewed.keys() | current.keys() if reviewed.get(key) != current.get(key))
    old, new = reviewed.get("data_loss") or {}, current.get("data_loss") or {}

    # Inputs: one inventory entry. Outputs: a readable identity with its UID.
    def label(item):
        place = f"{item['namespace']}/" if item.get("namespace") else ""
        return f"{item['resource']} {place}{item['name']} (uid {item['uid']})"

    old_objects = {item["uid"]: item for item in old.get("objects") or []}
    new_objects = {item["uid"]: item for item in new.get("objects") or []}
    old_unmanaged, new_unmanaged = old.get("unmanaged") or {}, new.get("unmanaged") or {}
    added_unmanaged = [
        label(item) for item in new_unmanaged.get("objects") or []
        if item["uid"] not in {entry["uid"] for entry in old_unmanaged.get("objects") or []}
    ]
    for key, noun in (
        ("namespaces", "namespace"), ("persistent_volume_claims", "PersistentVolumeClaim"),
        ("persistent_volumes", "PersistentVolume"),
    ):
        added_unmanaged += [
            f"{noun} {name}" for name in new_unmanaged.get(key) or [] if name not in (old_unmanaged.get(key) or [])
        ]
    return {
        "changed": changed,
        "new_unmanaged": added_unmanaged,
        "added_objects": [label(item) for uid, item in sorted(new_objects.items()) if uid not in old_objects],
        "removed_objects": [label(item) for uid, item in sorted(old_objects.items()) if uid not in new_objects],
        "new_blockers": [item for item in current.get("blockers") or [] if item not in (reviewed.get("blockers") or [])],
    }


# Inputs: reviewed delete snapshot. Outputs: whether its data-loss inventory lists unmanaged data.
# Purpose: decide whether execution needs explicit acceptance beyond the profile name. Dependencies: none.
def _lists_unmanaged(snapshot):
    return any(((snapshot.get("data_loss") or {}).get("unmanaged") or {}).values())


# Inputs: machine evidence. Outputs: a sentence naming the post-delete check, or None.
# Purpose: show reviewers how VM or container removal will be confirmed. Dependencies: delete_safety.
def _removal_check(evidence):
    check = delete_safety.DELETE_CHECKS.get((evidence or {}).get("driver"))
    if not delete_safety.confirmable(evidence):
        return None
    return {
        "process": "Each recorded VM process ID must exit.",
        "container": "Each recorded container ID must be absent from a full container listing.",
        "libvirt": "Each recorded libvirt domain UUID must be absent from `virsh list --all --uuid`.",
    }[check] + " Profile, machine, and kubeconfig records must also be gone."


# Inputs: create-mode configuration, workspace, workspace-file mode (default keep), optional reviewed ID,
# execution flag, the user's profile confirmation, unmanaged-data acceptance, and the CLI's configure
# function. Outputs: plan, preview, or deletion report.
# Purpose: reviewed deletion of a profile this workspace created. Dependencies: private plans.
def delete(
    config, workspace, files="keep", plan_id=None, execute=False, include_unmanaged=False,
    materialize=None, *, confirm_legacy_vm_removal=False, confirmed_profile=None,
):
    directory = workspace / "plans" / "cluster-delete"
    if _workspace_creation(config, workspace)[0] is None:
        raise RuntimeError(
            "delete applies only to a profile this workspace created; this workspace has no "
            "complete creation report."
        )
    # Unmanaged-data acceptance belongs to the confirmation, not to the plan, so one plan and one
    # confirmation cover the whole decision.
    options = {"workspace_files": files}
    if confirm_legacy_vm_removal:
        options["confirm_legacy_vm_removal"] = True
    if plan_id is None:
        private_dir(directory)
        review = {
            "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "config_sha256": runtime._digest(config),
            "source_hashes": _sources(),
            "delete": options,
            "snapshot": _delete_snapshot(
                config, workspace, files, confirm_legacy_vm_removal=confirm_legacy_vm_removal,
            ),
        }
        review["plan_id"] = runtime._digest(review)
        write_json(directory / f"{review['plan_id']}.json", review)
    else:
        try:
            review = read_json(directory / f"{plan_id}.json")
        except FileNotFoundError:
            raise RuntimeError("This workspace has no delete plan with that ID.") from None
        recorded = review.pop("plan_id")
        if recorded != plan_id or runtime._digest(review) != plan_id:
            raise RuntimeError("Delete plan ID or contents changed; prepare a fresh plan.")
        review["plan_id"] = recorded
        if review["delete"] != options:
            raise RuntimeError(
                "This delete plan was prepared with different --workspace-files or "
                "--confirm-legacy-vm-removal options; repeat them exactly."
            )
        if (directory / f"consumed-{plan_id}.json").exists():
            raise RuntimeError(
                "Delete plan was consumed; inspect the profile and its report before any new plan."
            )
        if (
            review["config_sha256"] != runtime._digest(config)
            or review["source_hashes"] != _sources()
        ):
            raise RuntimeError("Configuration or sources changed; prepare a fresh delete plan.")
        if review["snapshot"]["blockers"]:
            raise RuntimeError("The reviewed delete plan is blocked; resolve it and prepare a new plan.")
        if execute:
            # The confirmation binds to this reviewed plan; nothing is read or run before it matches.
            reviewed = review["snapshot"]
            if confirmed_profile != reviewed["profile"]:
                raise RuntimeError(
                    f"The confirmed name {confirmed_profile!r} does not match the reviewed profile "
                    f"{reviewed['profile']!r}; minikube delete was not run."
                )
            if _lists_unmanaged(reviewed) and not include_unmanaged:
                raise RuntimeError(
                    "The reviewed plan lists unmanaged data in data_loss. Confirming the profile "
                    "name does not accept that loss; repeat with --include-unmanaged only after the "
                    "user explicitly accepts it. minikube delete was not run."
                )
            if include_unmanaged and not _lists_unmanaged(reviewed):
                raise RuntimeError(
                    "The reviewed plan lists no unmanaged data; omit --include-unmanaged."
                )
            current = _delete_snapshot(
                config, workspace, files, plan_id=plan_id,
                confirm_legacy_vm_removal=confirm_legacy_vm_removal,
            )
            if current != review["snapshot"]:
                # The approval covered the reviewed evidence only. Report the drift and stop; a new
                # approval needs a fresh plan ID, and nothing is retried automatically.
                drift = _delete_drift(review["snapshot"], current)
                path = workspace / "reports" / "cluster-delete-drift.json"
                write_json(path, {"plan_id": plan_id, **drift})
                new = drift["new_unmanaged"]
                detail = f" Newly listed unmanaged data: {'; '.join(new[:10])}" if new else ""
                more = f" (and {len(new) - 10} more)" if len(new) > 10 else ""
                raise RuntimeError(
                    "Host, Minikube, profile, identity, cluster data, or workspace evidence changed "
                    f"since review: {', '.join(drift['changed'])}.{detail}{more} minikube delete was "
                    f"not run. Details: {path}. Ask whether the changed data is expected to be "
                    "deleted; if so, prepare a fresh plan and approve its new plan ID."
                )
            accepted = {
                "profile": confirmed_profile,
                "operator_confirms": _operator_statements(reviewed),
                "unmanaged_data": include_unmanaged,
            }
            return _execute_delete(config, workspace, review, materialize, confirmation=accepted)
    snapshot = review["snapshot"]
    effects = {
        "keep": "Workspace files stay in place and the creation report becomes `deleted`; "
        "cluster actions stop. `cluster --overwrite` can later archive them and recreate the profile.",
        "archive": "Every workspace file moves to the archive directory, and the workspace starts "
        "again empty for a new `cluster` plan.",
        "purge": "Workspace files this skill wrote are removed, including credentials; `archive/` "
        "stays. Removal is an ordinary unlink, not a secure erase.",
    }[files]
    if snapshot["action"] == "delete":
        effects = (
            "All data on the profile is lost, including PersistentVolumes and objects this "
            "environment does not manage. Shared Minikube caches, other profiles, and host mounts "
            "are untouched. " + effects
        )
    unmanaged = _lists_unmanaged(snapshot)
    evidence = snapshot["machine_evidence"]
    return {
        "status": "blocked" if snapshot["blockers"] else "planned" if plan_id is None else "preview",
        "plan_id": review["plan_id"],
        "review": str(directory / f"{review['plan_id']}.json"),
        "profile": snapshot["profile"],
        "kubeconfig": snapshot["kubeconfig"],
        "minikube": snapshot["minikube"],
        "minikube_home": snapshot["minikube_home"],
        "action": snapshot["action"],
        "delete_command": snapshot["delete_command"],
        "workspace_files": files,
        "driver": (evidence or {}).get("driver"),
        "removal_check": _removal_check(evidence),
        # One confirmation: the user types the profile name, which also affirms these operator
        # statements, and, when listed, accepts unmanaged loss.
        "confirmation": {
            "profile": snapshot["profile"],
            "operator_confirms": _operator_statements(snapshot),
            "unmanaged_data_acceptance_required": unmanaged,
        },
        "data_loss": snapshot["data_loss"],
        "machine_evidence": evidence,
        **({"legacy_vm_removal": snapshot["legacy_vm_removal"]} if "legacy_vm_removal" in snapshot else {}),
        "identity": snapshot.get("identity"),
        "effects": effects,
        "blockers": snapshot["blockers"],
        "requires_execute": not snapshot["blockers"],
    }
