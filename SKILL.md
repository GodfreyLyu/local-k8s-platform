---
name: local-k8s-platform
description: Create a new, explicitly named Minikube cluster or reuse an existing one, prepare missing prerequisites, and configure PostgreSQL, Kafka, an optional GPU device plugin, and an optional KubeRay Operator on it. Use for local Kubernetes platform setup, GPU plugin installation on krunkit nodes, preparing a cluster for a model project's RayService, reviewed installation plans, and readiness checks. Application and model releases are outside its scope.
---
<!-- Purpose: Route local platform requests through validated configuration and packaged execution tools. -->

# Local Kubernetes Platform

Configure one platform environment per Minikube cluster. Reuse an existing cluster, or create a new profile with an explicit name through a reviewed plan. This release requires Calico. Reuse compatible Strimzi, Prometheus, and KubeRay installations. Prepare missing Operators, a minimal Prometheus instance, and local OpenSSL through reviewed prerequisite plans. Required manifests, Terraform files, and Python scripts are included.

Use English for maintained documentation and code comments. Respond in the user's preferred language.

## Select the work

- For configuration, defaults, or component choices, read [configuration.md](references/configuration.md).
- To create a new Minikube cluster, read [Create a Minikube cluster](references/operations.md#create-a-minikube-cluster).
- To delete a cluster this workspace created, read [Delete a created cluster](references/operations.md#delete-a-created-cluster).
- For small-model local training and existing Minikube CSI storage, read [local-training.md](references/local-training.md).
- To install the GPU device plugin or run the GPU smoke test, read [gpu.md](references/gpu.md).
- To prepare a cluster for a model project's RayService (KubeRay), alone or in an existing environment, read [kuberay.md](references/kuberay.md).
- Before inspecting a cluster, deploying resources, or writing credentials, read the relevant procedure in [operations.md](references/operations.md).
- For missing Operators, monitoring setup, or local OpenSSL, read [prerequisites.md](references/prerequisites.md).
- For implementation changes or scope decisions, read [design.md](references/design.md).
- For offline Terraform checks or provider startup errors, read [validation.md](references/validation.md) and use `scripts/validate.py`.

Support a single PostgreSQL StatefulSet, a single Strimzi KRaft node, an optional GPU device plugin that advertises the krunkit render node as `devic.es/dri`, and an optional KubeRay v1.8 Operator (`kuberay.enabled`) that watches one dedicated Ray namespace. Enable any combination of these; a GPU-only or KubeRay-only environment disables monitoring and storage. KubeRay prepares only the Operator, CRDs, and an isolated namespace; the model project owns its image, RayService, Ray Pods, GPU requests, and HTTP endpoint. Local storage and monitoring integration are optional. Cluster creation never starts an existing profile. It recreates a profile only through an explicitly requested, separately authorized `cluster --overwrite` plan, and deletes one only through such a `cluster --overwrite` or `delete` plan, in both cases for a profile this workspace created. Operator replacement, HTTPS ingress, CNPG, PITR, and application releases are outside this version's scope. Explain unsupported requests rather than trying to enable them through configuration.

## Present each step

Every successful action prints its JSON report on stdout and a readable summary block on stderr. The same data is in the report's `summary` field. Show the block to the user after each step, before asking for any authorization. It has the same sections every time:

- `Target`: the context, API server, and kube-system UID the step reads or changes.
- `Current state`: what the step observed, such as profile state, drift, reused installations, or check results.
- `Will add` / `Will change` / `Will delete`: planned creations, field-level `before -> after` updates, and deletions, including data loss and workspace file handling. After execution these become `Added` / `Changed` / `Deleted`. An empty delete section states why the step cannot delete.
- `Unchanged`, `Blockers`, `Note`, and `Next`: the exact follow-up command, marked when it needs authorization.

The summary is built from the report only and never contacts the cluster. Offline steps say `Kubernetes not contacted`. Errors keep the single JSON error on stderr.

## Form an explicit configuration

1. Identify the cluster mode, context or new cluster name, environment ID, data services, storage, application namespace, and resource budget. Use the request and available evidence. Never invent a cluster name; ask for one when a new cluster is wanted.
2. Copy `assets/environment.example.json` (existing cluster), `assets/environment.create.example.json` (new cluster), or `assets/environment.kuberay.example.json` (KubeRay only) outside the packaged assets. To add KubeRay to an existing environment, add `"kuberay": {"enabled": true}` to its current configuration and keep its workspace. Keep passwords and private keys out of the copy.
3. Use `scripts/platform.py`. It checks inputs and fills in defaults. Pass that resolved configuration to later steps. Do not add a second set of input checks or unrelated shell commands.
4. Use one private workspace for the environment and cluster. Keep packaged assets unchanged. Apply later configuration changes through the same workspace.

Examples run from this skill's root. Replace `environment.json` and `/private/path/foo-dev` with the selected configuration and workspace.

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev configure
```

`configure` is offline. Review selected stages, resource estimates, names, and planned interfaces before contacting Kubernetes.

## Create the cluster (new clusters only)

With `cluster.mode=create`, the explicit `cluster.name` becomes the Minikube profile and the kubeconfig context. Later cluster actions require the identity recorded during creation.

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev cluster
```

The plan reads the Minikube version, profile list, machine records, and kubeconfig entry names. Present the profile name, kubeconfig, driver, nodes, CPUs, memory, disk, Kubernetes version, CNI, addons, and the exact command. A conflicting profile, machine record, or kubeconfig entry blocks creation. A krunkit start also requires its machine and client socket paths to fit the Unix socket limit. Review `MINIKUBE_HOME` and, for libkrun 1.19 or later, `TMPDIR`. Obtain authorization for that exact plan, then run `cluster --plan-id REVIEWED_PLAN_ID --execute`. This authorization is separate from prerequisites, Terraform changes, and Secret writes.

The result suggests `network.api_server_cidrs` for the new cluster. Review them and add them to the configuration before Kafka prerequisites or planning. A failed or interrupted start or an unverified identity keeps the profile for inspection. Report the `failure` stage, first error, and log paths from `reports/cluster.json`, then stop. Run krunkit starts from an unrestricted shell: a sandbox that blocks the macOS vmnet service makes vmnet-helper fail with `VMNET_FAILURE`.

### Overwrite a created cluster

Use this only when the user asks to recreate or overwrite the cluster. It applies only to a profile this workspace created.

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev cluster --overwrite
```

The plan compares the profile with the workspace's records and reports one action:

- `recreate-missing`: the profile no longer exists.
- `overwrite`: the profile is readable, but its identity or a recorded object differs. The plan includes `minikube delete`.
- `unchanged`: everything matches. There is nothing to execute.

A stopped or unreachable profile blocks. For a running profile, the API queried from its control plane and the chosen context must return the same cluster UID. Present the reviewed Minikube home, action, differences, delete command, and effects. A deleted profile loses its data, and prerequisites, stages, and credentials need new plans. Obtain authorization for that plan, then run `cluster --overwrite --plan-id REVIEWED_PLAN_ID --execute`. Execution reserves the archive and checks PIDs again immediately before deletion. It confirms that recorded VM processes from this and earlier attempts have exited and host records are clear before archiving and starting the replacement. An unchanged profile can be reported without PID evidence. For older attempts without PID records, follow the [legacy recovery procedure](references/operations.md#recover-an-older-overwrite-without-pid-evidence). Overwriting a drifted profile on any driver other than krunkit blocks at planning. For other drivers, `delete` the profile first; `cluster --overwrite` then plans `recreate-missing`, which runs no delete.

### Delete a created cluster

Use this only when the user asks to delete the cluster, for example "delete cluster atlas-dev". It applies only to a profile this workspace created. Locate the workspace whose creation report names that profile; the user does not supply a driver, container runtime, Kubernetes version, node settings, configuration file, or plan ID. Plan with the workspace's saved configuration:

```sh
python3 -B scripts/platform.py --workspace /private/path/foo-dev delete --profile atlas-dev
```

`--profile` is optional when planning; a name that differs from the workspace's profile stops before any tool runs. The plan reads the Minikube home recorded at creation (passed to Minikube directly, never through an alias) and the configured kubeconfig, then the live profile record. That record's `Driver` selects the post-delete check: VM process IDs for `krunkit`, `vfkit`, and `qemu2`; node container IDs for `docker` and `podman`; libvirt domain UUIDs for `kvm2`. The plan reports `delete` for a running profile whose identity matches the creation report, or `already-absent` when the profile no longer exists and cleanup evidence allows it. A stopped, unreadable, or mismatched profile blocks, as do a driver that differs from the creation configuration, leftover machine or kubeconfig records, and shared kubeconfig references.

Workspace files default to `keep`: they stay in place and the creation report becomes `deleted`, which stops cluster actions. Offer the advanced modes only when the user asks for them: `--workspace-files archive` moves the files to `archive/` and leaves an empty workspace for a new `cluster` plan; `--workspace-files purge` removes the files this skill wrote, including credentials, never `archive/` or unknown files, and unknown files block the plan.

Present one confirmation: the profile, Minikube home, driver, its backend and privilege mode when it has one, the machines and the labeled volumes and networks Minikube will delete, the removal check, delete command, workspace handling, and the `data_loss` inventory with object UIDs. The summary lists unmanaged objects by identity and names the exact JSON inventory (`snapshot.data_loss` in the review file) for anything longer. Ask the user to confirm the profile name. Say that the confirmation also affirms `confirmation.operator_confirms`: nothing else touches the profile or its driver backend until removal is verified, and no Kubernetes writer changes cluster data from the final inventory through dispatch. When `confirmation.unmanaged_data_acceptance_required` is true, list that unmanaged data in the same request and ask the user to accept its loss explicitly; the name alone does not accept it. After that answer, run the summary's `Next` command, which repeats the plan's options and adds the confirmation:

```sh
python3 -B scripts/platform.py --workspace /private/path/foo-dev delete --workspace-files keep --profile atlas-dev --plan-id REVIEWED_PLAN_ID --execute
```

Add `--include-unmanaged` only after that explicit acceptance. A wrong name or a missing acceptance refuses before `minikube delete`. A zero exit code is not enough: the workspace changes only after the final native check confirms that every recorded VM, container, volume, and network is gone and the profile, machine, and kubeconfig records are clear. Otherwise the result is `uncertain`, the workspace is preserved, and `machine_check.reason` gives the reason.

If execution reports that evidence changed since review, nothing was deleted. Show the user the reported changes from `reports/cluster-delete-drift.json`, especially `new_unmanaged`, and ask whether that data is expected to be deleted. Only after the user says yes, prepare a fresh plan, present it as above, and obtain approval for its new plan ID; when it lists unmanaged data, its execution needs `--include-unmanaged` again. Never reuse the old approval or retry automatically.

The workspace lock covers planning through native removal verification for this tool only. It cannot stop Minikube, the driver, or Kubernetes clients run elsewhere, and Minikube deletes by name, so the final identity check does not make deletion atomic. The operator's confirmation covers that window.

## Prepare prerequisites

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev prerequisites
```

This prepares a plan for enabled components. It reuses compatible installations and lists missing resources and local package commands. It does not install anything. Use `--component openssl` for local preparation without contacting Kubernetes. Use `--component kuberay` to add KubeRay to an existing environment with a plan that contains only KubeRay changes. If no changes are needed, continue to `inspect`.

Present the target, plan ID, reused resources, namespace, versions, resource requests, requested memory, and exact changes. Include cluster-scoped CRDs and RBAC, which the summary marks `cluster-scoped`. For KubeRay, also present the target namespace the model project should use and the Operator's watch scope. Obtain any missing authorization for that plan. Then execute it with `prerequisites --plan-id REVIEWED_PLAN_ID --execute`. This authorization is separate from later Terraform changes and Secret writes.

Do not replace, upgrade, or adopt existing Operators. Stop on conflicts or stale plans. Preserve partial installations and prepare a fresh plan before resuming. An installed Operator or a Ready Prometheus Pod does not establish scrape health or alert delivery.

## Inspect and plan

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev inspect
```

Check current capacity, StorageClass behavior, ownership, namespaces, and required CRDs. Stop when the evidence is missing. Do not set an ownership flag or treat resource requests as measured free capacity.

Plan a stage only after its prerequisites are ready. Begin with `00-bootstrap`. Use `05-storage-csi` for an existing CSI driver, or `05-storage` for a new Local Path controller. Plan `20-gpu` after bootstrap when GPU is enabled. Prepare PostgreSQL credentials before planning that stage. Add monitors and rules after the selected data services are ready.

Use the small defaults for new local environments: PostgreSQL and Kafka each request a 1Gi PVC. Read the capacity report by Pod and storage node. Reuse current Operators and CSI where compatible. Keep model files, training data, and checkpoint budgets separate. Existing volumes, Topic partitions, and retention settings need their own migration review before any reduction.

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev plan --stage 00-bootstrap
```

Present actual changes, target cluster, stage, plan ID, prerequisites, and unresolved checks. A successful plan does not establish runtime readiness.

## Execute the reviewed change

Follow the session's authorization and the plan review procedure in `operations.md`. Selecting the skill or preparing files does not authorize Kubernetes changes. Replace `REVIEWED_PLAN_ID` below with the ID from the saved plan.

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev apply --stage 00-bootstrap --plan-id REVIEWED_PLAN_ID
```

This shows a preview. Present each change's `fields`, the key before and after values. Add `--execute` only when that exact change is authorized. Stop on stale-plan, ownership, capacity, or target failures. An update whose live configuration changed after review invalidates the plan; report the kept reason and create a new plan. If a write fails, or Terraform times out or is interrupted, `reports/applied-<stage>.json` names this plan with `uncertain` or `failed`, its exit code, and the diagnostics path. Report partial results and inspect actual state before a new plan.

`credentials` previews PostgreSQL Secret references. `credentials --prepare` creates local material. `credentials --execute` writes source and application Secrets. Use `credentials --component kafka --execute` after Strimzi has prepared the selected users. Read the credential procedure first. Rotation and application rollout are separate operations.

`credentials --expiry` is read-only. It reports each certificate's expiry and remaining days, copies that no longer match their source, and the application Pods that use each Secret. Renewal and rotation are manual. Follow the order and recovery points in [Credential expiry and renewal](references/operations.md#credential-expiry-and-renewal), and get separate authorization for each Secret or database change.

## Back up and restore PostgreSQL

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev backup --backup-dir /private/path/backups --with-fixture
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev restore --backup /private/path/backups/BACKUP_DIRECTORY
```

Both commands plan first; add `--plan-id REVIEWED_PLAN_ID --execute` after authorization. The backup directory must be outside the Minikube home, the workspace, and the skill. A backup has a checksummed manifest; failed or incomplete dumps get none and cannot be restored. Restore requires a local Docker engine on a Unix socket. It replays a verified private snapshot into a network-isolated container, checks row counts and the fixture, then removes the container by ID unless `--keep-target` is given. Present source, target, and writes from the plan. Kafka messages and offsets have no backup; explain the [Kafka data recovery boundary](references/operations.md#kafka-data-recovery-boundary) when recovery comes up.

## Verify and hand off

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev verify
```

`verify` is read-only. It reports baseline readiness per object: each Kafka Topic, User, and PVC, each enabled component's PodMonitor and alert rules, and for KubeRay the target namespace, Operator rollout, effective watch scope, and each served Ray API. Functional results are reported separately; KubeRay Operator scrape health, RayService HTTP predictions, and GPU execution are separate items, and the last two belong to the model project. When Prometheus is readable through the API server pod proxy, it also checks actual targets, samples, and rules; otherwise those items stay pending with the reason. A failed functional check fails the command.

Functional acceptance for PostgreSQL and Kafka runs through a reviewed plan:

```sh
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev acceptance --component postgres
```

Present the plan's target, `client_image`, `fixtures`, `reads`, `writes`, `cleanup`, `untouched`, and `time_limits`. Obtain authorization for that plan, then run `acceptance --component postgres --plan-id REVIEWED_PLAN_ID --execute`. It creates labeled fixtures and one restricted client Pod. PostgreSQL checks cover `verify-full`, wrong-CA and login rejection, and application role limits. Kafka checks cover mTLS, fixture produce/consume, and ACL rejection. Cleanup uses the recorded UID as a deletion precondition and confirms the Kafka fixture consumer group is absent. Leftover Kubernetes fixtures block new runs in the owning environment. With GPU enabled, `gpu-smoke --execute` creates and then deletes one test Pod and needs its own authorization. NetworkPolicy allowed/denied traffic, alert delivery, and GPU workloads have no runner; backup and restore counts after an isolated drill confirms a fixture from the current data volume. Leave them pending until authorized tests provide evidence. See [Verification and acceptance](references/operations.md#verification-and-acceptance).

Return the resolved configuration, created cluster profile if any, executed stages, plan IDs, and endpoints. Include required application labels, application-local Secret references, and remaining acceptance work. Keep credential values out of responses, logs, Terraform inputs, and state. Mark unexecuted checks as pending. Report full usability only after the relevant acceptance checks pass.
