#!/usr/bin/env python3
"""Purpose: expose the local-platform workflow through a single validated command boundary."""

import argparse
import json
import re
import shutil
import sys
from pathlib import Path

from config import DEFAULTS, load_config, memory_mib
from io_utils import private_dir, read_json, workspace_lock, write_json
from summary import render, summarize

ROOT = Path(__file__).resolve().parents[1]


# Inputs: normalized config and private workspace. Outputs: configuration summary.
# Purpose: materialize isolated Terraform roots without modifying packaged assets. Dependencies: assets/infra.
def configure(config, workspace):
    saved = workspace / "environment.json"
    if saved.exists():
        previous = read_json(saved)
        # Workspaces saved before cluster creation support lack the new fields; read them as defaults.
        cluster = {
            **{key: DEFAULTS["cluster"][key] for key in ("name", "create")},
            **previous["cluster"],
        }
        if (previous["environment_id"], cluster) != (config["environment_id"], config["cluster"]):
            raise ValueError(
                "This workspace is already bound to another environment or cluster configuration"
            )
        for component, stage in (("postgres", "30-postgres"), ("kafka", "31-kafka")):
            if (workspace / "state" / f"{stage}.tfstate").exists():
                if memory_mib(config[component]["storage"]) < memory_mib(
                    previous[component]["storage"]
                ):
                    raise ValueError(
                        "Existing volumes cannot be shrunk; keep their size or review a separate data migration"
                    )
                if config["storage"] != previous["storage"]:
                    raise ValueError(
                        "Changing storage nodes or class for managed data requires a separate migration"
                    )
        removed = set(previous["derived"]["stages"]) - set(config["derived"]["stages"])
        if any((workspace / "state" / f"{stage}.tfstate").exists() for stage in removed):
            raise ValueError(
                "Disabling a managed stage requires a separate data and ownership migration"
            )
    elif any(item.name not in {".operation.lock", "archive"} for item in workspace.iterdir()):
        # Overwrite archives a previous workspace under archive/; it is history, never adopted.
        raise ValueError("Choose an empty workspace; existing files will not be adopted")
    if (workspace / "archive").exists():
        private_dir(workspace / "archive")
    source = ROOT / "assets" / "infra" / "stacks"
    for directory in ("stages", "state", "plans", "reports", "credentials"):
        private_dir(workspace / directory)
    for stage in config["derived"]["stages"]:
        destination = private_dir(workspace / "stages" / stage)
        expected = {
            path.relative_to(source / stage)
            for path in (source / stage).rglob("*")
            if path.is_file()
        }
        existing = {
            path.relative_to(destination)
            for path in destination.rglob("*")
            if path.is_file() and ".terraform" not in path.relative_to(destination).parts
        }
        unexpected = existing - expected - {Path("environment.auto.tfvars.json")}
        if unexpected:
            raise ValueError(
                "Materialized stage contains files absent from this engine version; review the engine migration before proceeding"
            )
        for path in (source / stage).rglob("*"):
            relative = path.relative_to(source / stage)
            target = destination / relative
            if path.is_symlink() or target.is_symlink():
                raise ValueError("Stage assets cannot contain symbolic links")
            if path.is_dir():
                private_dir(target)
            else:
                private_dir(target.parent)
                shutil.copyfile(path, target)
                target.chmod(0o600)
        write_json(destination / "environment.auto.tfvars.json", {"environment": config})
    write_json(saved, config)
    interfaces = connection_contract(config, workspace)
    write_json(workspace / "reports" / "interfaces.json", interfaces)
    return {
        "status": "configured",
        "environment_id": config["environment_id"],
        "stages": config["derived"]["stages"],
        "workspace": str(workspace),
        "interfaces": interfaces,
        "runtime_acceptance": "not-executed",
    }


# Inputs: normalized config and optional workspace. Outputs: non-sensitive application integration
# contract. Purpose: provide consistent endpoints and credential references, plus the latest observed
# KubeRay isolation evidence. Dependencies: naming contract and reports/kuberay-isolation.json.
def connection_contract(config, workspace=None):
    derived = config["derived"]
    result = {
        "application_namespace": config["application"]["namespace"],
        "service_account": config["application"]["service_account"],
        "status": "planned-not-connectivity-verified",
    }
    if config["postgres"]["enabled"]:
        result["postgres"] = {
            "host": f"{derived['postgres_name']}-rw.{derived['namespace']}.svc.cluster.local",
            "port": 5432,
            "database": config["application"]["database"],
            "sslmode": "verify-full",
            "secret": f"{derived['postgres_name']}-client",
            "secret_keys": ["username", "password", "ca.crt"],
            "required_pod_labels": {"local-k8s-platform/access-postgres": "true"},
        }
    if config["kafka"]["enabled"]:
        name = derived["kafka_name"]
        result["kafka"] = {
            "bootstrap_servers": f"{name}-kafka-bootstrap.{config['kafka']['namespace']}.svc.cluster.local:9093",
            "security_protocol": "SSL",
            "topics": config["kafka"]["topics"],
            "consumer_group": config["kafka"]["consumer_group"],
            "producer_secret": f"{name}-producer-client",
            "consumer_secret": f"{name}-consumer-client",
            "secret_keys": ["user.crt", "user.key", "ca.crt"],
            "required_pod_labels": {"local-k8s-platform/access-kafka": "true"},
        }
    if config["gpu"]["enabled"]:
        resource = derived["gpu_resource"]
        result["gpu"] = {
            "resource_name": resource,
            "nodes": config["gpu"]["nodes"],
            "slots_per_node": config["gpu"]["slots"],
            "container_resources": {"requests": {resource: "1"}, "limits": {resource: "1"}},
            "sharing": "Slots share one render device without GPU memory isolation.",
        }
    if config["kuberay"]["enabled"]:
        # The model project owns its image, RayService and HTTP endpoint in this namespace.
        result["kuberay"] = {
            "namespace": derived["kuberay_namespace"],
            "apis": ["ray.io/v1 RayService", "ray.io/v1 RayCluster"],
            "operator": "KubeRay v1.8.x (packaged v1.8.0 or a reused compatible Operator)",
            "pod_security": "restricted; set a restricted securityContext on Ray containers",
            "serve_port": derived["ray_serve_port"],
            "client_pod_labels": {derived["ray_serve_access_label"]: "true"},
            "client_namespaces": [
                config["application"]["namespace"],
                derived["validation_namespace"],
            ],
            "network": (
                "Ray Pods reach other Ray Pods and DNS only. PostgreSQL, Kafka, the Kubernetes "
                "API and external egress need a separate reviewed policy."
            ),
            "not_granted": ["database credentials", "Kafka credentials"],
            # Isolation is a live observation; never claim it before planning or inspection saw it.
            "isolation": {"state": "not-observed"},
        }
        evidence = workspace / "reports" / "kuberay-isolation.json" if workspace else None
        if evidence is not None and evidence.is_file():
            result["kuberay"]["isolation"] = read_json(evidence)
    return result


# Inputs: CLI arguments. Outputs: argparse namespace. Purpose: validate the command interface once.
# Dependencies: argparse; configuration contents are validated by load_config.
def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    config_help = "Configuration file. delete may omit it to reuse the workspace's saved configuration."
    parser.add_argument("--config", type=Path, help=config_help)
    parser.add_argument("--workspace", required=True, type=Path)
    actions = parser.add_subparsers(dest="action", required=True)
    for name in ("configure", "inspect", "verify"):
        actions.add_parser(name)
    cluster = actions.add_parser("cluster")
    cluster.add_argument("--plan-id")
    cluster.add_argument("--execute", action="store_true")
    cluster.add_argument("--overwrite", action="store_true")
    legacy_removal_help = "Confirm independent host verification for earlier overwrite attempts without PID records."
    cluster.add_argument("--confirm-legacy-vm-removal", action="store_true", help=legacy_removal_help)
    delete = actions.add_parser("delete")
    delete.add_argument("--workspace-files", default="keep", choices=("keep", "archive", "purge"))
    profile_help = "Profile to delete. Optional for planning; required with --execute as the user's confirmation."
    delete.add_argument("--profile", help=profile_help)
    unmanaged_help = "With --execute: accept the unmanaged data loss that the reviewed plan lists."
    delete.add_argument("--include-unmanaged", action="store_true", help=unmanaged_help)
    delete.add_argument("--confirm-legacy-vm-removal", action="store_true", help=legacy_removal_help)
    delete.add_argument("--plan-id")
    delete.add_argument("--execute", action="store_true")
    plan = actions.add_parser("plan")
    plan.add_argument("--stage", required=True)
    plan.add_argument("--plugin-dir", type=Path)
    apply = actions.add_parser("apply")
    apply.add_argument("--stage", required=True)
    apply.add_argument("--plan-id", required=True)
    apply.add_argument("--execute", action="store_true")
    prerequisites = actions.add_parser("prerequisites")
    prerequisites.add_argument(
        "--component", choices=("all", "strimzi", "monitoring", "kuberay", "openssl"), default="all"
    )
    prerequisites.add_argument("--plan-id")
    prerequisites.add_argument("--execute", action="store_true")
    smoke = actions.add_parser("gpu-smoke")
    smoke.add_argument("--execute", action="store_true")
    functional = actions.add_parser("acceptance")
    functional.add_argument("--component", required=True, choices=("postgres", "kafka"))
    functional.add_argument("--plan-id")
    functional.add_argument("--execute", action="store_true")
    credentials = actions.add_parser("credentials")
    credentials.add_argument("--component", choices=("postgres", "kafka"))
    mode = credentials.add_mutually_exclusive_group()
    mode.add_argument("--prepare", action="store_true")
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--expiry", action="store_true")
    backup = actions.add_parser("backup")
    backup.add_argument("--backup-dir", required=True, type=Path)
    backup.add_argument("--with-fixture", action="store_true")
    backup.add_argument("--plan-id")
    backup.add_argument("--execute", action="store_true")
    restore = actions.add_parser("restore")
    restore.add_argument("--backup", required=True, type=Path)
    restore.add_argument("--target-database")
    restore.add_argument("--keep-target", action="store_true")
    restore.add_argument("--plan-id")
    restore.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    if args.config is None and args.action != "delete":
        parser.error(f"{args.action} requires --config")
    if args.action == "delete":
        if args.execute and not args.profile:
            parser.error("delete --execute requires --profile with the name the user confirmed")
        if args.include_unmanaged and not args.execute:
            parser.error("--include-unmanaged accepts a reviewed plan's unmanaged data; use it with --execute")
    if args.action == "cluster" and args.confirm_legacy_vm_removal and not args.overwrite:
        parser.error("--confirm-legacy-vm-removal requires cluster --overwrite")
    if args.action == "delete" and args.confirm_legacy_vm_removal and args.workspace_files != "archive":
        parser.error("--confirm-legacy-vm-removal requires delete --workspace-files archive")
    if args.action == "credentials":
        if args.expiry and args.component:
            parser.error("credentials --expiry checks every enabled component; omit --component")
        # Expiry covers every enabled component; other credential modes default to PostgreSQL.
        args.component = args.component or ("all" if args.expiry else "postgres")
    if args.action == "restore" and args.target_database is not None:
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", args.target_database):
            parser.error("restore --target-database must be a lowercase SQL identifier")
    if args.action == "credentials" and args.component == "kafka" and args.prepare:
        parser.error("Kafka source credentials are prepared by Strimzi, not this tool")
    if args.action in {"prerequisites", "cluster", "delete", "acceptance", "backup", "restore"}:
        if args.execute and not args.plan_id:
            parser.error(f"{args.action} --execute requires --plan-id")
        if args.plan_id and not re.fullmatch(r"[0-9a-f]{64}", args.plan_id):
            parser.error(f"{args.action} --plan-id must be a SHA-256 identifier")
    return args


# Inputs: parsed CLI arguments. Outputs: whether the action reads or changes Kubernetes.
# Purpose: identify actions that need an existing cluster. Dependencies: the argparse contract.
def contacts_cluster(args):
    if args.action in {"inspect", "verify", "plan", "apply"}:
        return True
    if args.action == "credentials":
        return args.execute or args.expiry
    if args.action == "gpu-smoke":
        return args.execute
    if args.action in {"acceptance", "backup", "restore"}:
        # Previewing a saved plan reads only the workspace; planning and execution read the cluster.
        return args.plan_id is None or args.execute
    return args.action == "prerequisites" and args.component != "openssl"


# Inputs: optional CLI argv. Outputs: process exit status. Purpose: dispatch one locked operation.
# Dependencies: config validation, private workspace, and the requested runtime module.
def main(argv=None):
    try:
        args = arguments(argv)
        if args.workspace.is_symlink():
            raise ValueError("Workspace cannot be a symbolic link")
        workspace = args.workspace.expanduser().resolve()
        if workspace == ROOT or ROOT.is_relative_to(workspace) or workspace.is_relative_to(ROOT):
            raise ValueError("Workspace must be outside the installed skill and cannot contain it")
        if args.config is None:
            # delete reuses the resolved configuration this workspace saved, so the user names only
            # the profile. configure() still compares it with the workspace binding.
            saved = workspace / "environment.json"
            if saved.is_symlink() or not saved.is_file():
                raise ValueError(
                    f"Workspace {workspace} has no saved configuration, so it cannot locate a "
                    "created profile; choose the workspace that created it or pass --config"
                )
            config = load_config(saved)
        else:
            config = load_config(args.config)
        if args.action in {"plan", "apply"} and args.stage not in config["derived"]["stages"]:
            raise ValueError("Stage is not enabled by this configuration")
        if args.action == "credentials" and args.component != "all" and not config[args.component]["enabled"]:
            raise ValueError("The requested credential component is disabled")
        if args.action in {"backup", "restore"} and not config["postgres"]["enabled"]:
            raise ValueError(f"The {args.action} action requires postgres.enabled")
        if args.action == "prerequisites" and args.component != "all":
            component = {
                "strimzi": "kafka",
                "monitoring": "monitoring",
                "kuberay": "kuberay",
                "openssl": "postgres",
            }[args.component]
            if not config[component]["enabled"]:
                raise ValueError("The requested prerequisite component is disabled")
        if args.action == "acceptance" and not config[args.component]["enabled"]:
            raise ValueError("The requested acceptance component is disabled")
        if args.action == "gpu-smoke" and not config["gpu"]["enabled"]:
            raise ValueError("The GPU smoke test requires gpu.enabled")
        if args.action in {"cluster", "delete"} and config["cluster"]["mode"] != "create":
            raise ValueError(
                f"The {args.action} action requires cluster.mode=create and an explicit cluster.name"
            )
        if args.action == "delete" and args.profile is not None and args.profile != config["cluster"]["name"]:
            # A wrong name never selects another target; this workspace locates exactly one profile.
            raise ValueError(
                f"Workspace {workspace} created profile {config['cluster']['name']!r}, not "
                f"{args.profile!r}; minikube delete was not run. Choose the workspace that created "
                f"{args.profile!r} or confirm the listed profile."
            )
        if args.action == "backup":
            from recovery import backup_root as resolve_backup_root

            backup_root = resolve_backup_root(args.backup_dir, workspace, ROOT)
        if args.action == "restore":
            if args.backup.is_symlink():
                raise ValueError("The backup path cannot be a symbolic link")
            restore_source = args.backup.expanduser().resolve()
        with workspace_lock(workspace):
            configured = configure(config, workspace)
            if contacts_cluster(args) and config["cluster"]["mode"] == "create":
                from cluster import created

                # The creation report is live workspace state, so it is checked per operation.
                if not created(config, workspace):
                    raise ValueError(
                        "The Minikube cluster is not created yet or its creation identity is unavailable; check the cluster report"
                    )
            if args.action == "configure":
                report = configured
            elif args.action == "cluster":
                from cluster import cluster

                report = cluster(
                    config,
                    workspace,
                    args.plan_id,
                    args.execute,
                    overwrite=args.overwrite,
                    confirm_legacy_vm_removal=args.confirm_legacy_vm_removal,
                    materialize=configure,
                )
            elif args.action == "delete":
                from cluster import delete

                report = delete(
                    config,
                    workspace,
                    args.workspace_files,
                    args.plan_id,
                    args.execute,
                    include_unmanaged=args.include_unmanaged,
                    confirm_legacy_vm_removal=args.confirm_legacy_vm_removal,
                    confirmed_profile=args.profile,
                    materialize=configure,
                )
            elif args.action == "credentials" and args.expiry:
                from credentials import expiry

                report = expiry(config, workspace)
            elif args.action == "credentials":
                from credentials import credentials

                report = credentials(
                    config, workspace, args.component, prepare=args.prepare, execute=args.execute
                )
            elif args.action in {"backup", "restore"}:
                import recovery

                if args.action == "backup":
                    report = recovery.backup(
                        config, workspace, backup_root, args.with_fixture, args.plan_id, args.execute
                    )
                else:
                    report = recovery.restore(
                        config, workspace, restore_source, args.target_database,
                        args.keep_target, args.plan_id, args.execute,
                    )
            elif args.action == "acceptance":
                from acceptance import acceptance

                report = acceptance(
                    config, workspace, args.component, args.plan_id, args.execute
                )
            elif args.action == "gpu-smoke":
                from gpu import smoke

                report = smoke(config, workspace, args.execute)
            elif args.action == "prerequisites":
                from prerequisites import prerequisites

                report = prerequisites(
                    config, workspace, args.component, args.plan_id, args.execute
                )
            else:
                import runtime

                if args.action == "plan":
                    report = runtime.plan(config, workspace, args.stage, args.plugin_dir)
                elif args.action == "apply":
                    report = runtime.apply(
                        config, workspace, args.stage, args.plan_id, args.execute
                    )
                else:
                    report = getattr(runtime, args.action)(config, workspace)
        # The summary is derived from the report alone; it never reads the cluster again.
        # A summary defect must not turn a finished action into an error, so it is isolated.
        try:
            report["summary"] = summarize(args, report)
            view = render(report["summary"])
        except (KeyError, TypeError, ValueError, AttributeError):
            report.pop("summary", None)
            view = "Summary unavailable for this report; read the JSON output."
        print(json.dumps(report, indent=2, sort_keys=True))
        # stdout stays one JSON document for tools; the readable view goes to stderr.
        print(view, file=sys.stderr)
        return 2 if report.get("status") in {"blocked", "failed", "fail"} else 0
    except (ValueError, RuntimeError, OSError, KeyError, json.JSONDecodeError) as error:
        print(json.dumps({"status": "blocked", "error": str(error)}), file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        message = "Interrupted. Check the workspace reports for the outcome before retrying."
        print(json.dumps({"status": "interrupted", "error": message}), file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
