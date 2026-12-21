<!-- Purpose: Record completed checks, native Terraform results, and the limits of the evidence. -->

# Validation

This report includes build checks from 2026-11-14 for the small local profile, prerequisite automation, and existing-CSI storage, and live runs from 2026-11-22 and 2026-11-23 on the `skill-test` Minikube profile. The 2026-11-26 entries cover the verify checks, the functional acceptance runner, recovery, plan review records, and delete driver support, offline only. The 2026-11-28 entry covers overwrite driver support, offline only. The 2026-11-30 entry covers delete for every creatable driver, offline only. The 2026-12-07 entry covers optional KubeRay preparation, offline and static only. The results cover implementation, static validation, a selected-cluster read-only preflight, cluster creation, prerequisites, and deployment of every stage with passing readiness checks. The 2026-12-17 to 2026-12-21 entries cover live runs on the recreated two-node `skill-test` profile (workspace `skill-test-r3`): data stages, functional acceptance, the backup and restore drill, and the KubeRay Operator. Each row keeps its own date and scope; counts in older rows describe the build of that date. Alert delivery, NetworkPolicy traffic, Operator scrape health, and Ray workloads remain pending.

## Results

| Check | Result |
|---|---|
| Offline Python tests | 134 passed on Python 3.13 on 2026-11-23, after the live-run fixes (previously 128, then 109). Coverage includes capacity placement, CSI checks, data migration guards, stage scopes, prerequisites, configuration, private I/O, credentials, startup, validation orchestration, cluster creation, image platforms, and container Pod Security settings. |
| Prerequisite orchestration | 24 tests passed with private fake kubectl, Homebrew, and OpenSSL tools. Cases include missing future storage, permissions before CRD discovery, reuse, conflicts, budgets, plan integrity, and partial recovery. Linux package commands were checked without installation. |
| Capacity placement | Eight isolated tests covered the three-node capacity pattern, effective Pod requests, shared disk accounting, taints, and joint allocation. A low-disk control node did not block worker volumes. |
| Vendored CRD schemas | All 10 Strimzi schemas and all 10 Prometheus Operator schemas matched their official downloaded bundles. Source and packaged checksums matched. |
| Minimal Prometheus schema | The rendered instance passed the packaged v1 JSON schema. An invalid replica type was rejected. This check did not evaluate Kubernetes CEL or admission. |
| Kafka manifest schemas | Exact NodePool and Topic HCL expressions were evaluated in a provider-free console. CSI and reused-class cases passed the packaged v1 schemas. The CSI NodePool included the selected worker affinity. |
| Python compatibility | All maintained Python files parsed with Python 3.10 grammar. The new behavior was executed on Python 3.13. |
| Local certificate preparation | OpenSSL generated and verified temporary certificates. A second run reused the credentials. Test material was removed afterward. |
| Earlier agent trial | The original build's PostgreSQL-only trial produced the expected stages and application settings. It made no calls to external tools. |
| Python lint and formatting | Ruff checks passed. Ruff is optional for development; the runtime needs no third-party Python packages. |
| Skill structure and documentation | The skill validator, relative links, and required file and function comments passed inspection. |
| Portable package | Reproducibility and runtime-file exclusions passed. All 64 source hashes were checked in a temporary archive. Its extracted CLI configured the CSI profile with an empty external-tool PATH. |
| Terraform formatting | All six stage roots passed recursive format checking. |
| Native provider check | Schema loading passed with Terraform `1.15.8` and Kubernetes provider `2.38.0`. |
| Native configuration matrix (2026-11-14) | All 18 profiles and 63 stage instances passed, with zero errors and zero warnings. The GPU profiles were added on 2026-11-23; see the GPU device plugin row for the 20-profile, 71-instance run. |
| Typed input contracts | All six exact stage variable declarations accepted normalized input in provider-free, resource-free console fixtures. Twelve negative cases rejected a missing kubeconfig or an invalid context type. |
| Selected-cluster preflight | The private small profile passed read-only inspection. The estimate placed PostgreSQL and its 1Gi volume on one worker, Kafka and its 1Gi volume on the other, and the Entity Operator on the control node. No resources were created. |
| Cluster creation (2026-11-22) | 11 isolated tests passed with private fake minikube and kubectl tools. They covered create-mode input checks, the exact reviewed `minikube start` arguments, blocking existing valid/stopped/invalid profiles and contexts, plan invalidation, consumed plans, failed starts without deletion, the pre-creation gate, and legacy workspace bindings. A read-only plan against the local minikube v1.39.0 produced the expected command and blocked the existing `minikube` profile. No cluster was created. |
| Live cluster creation (2026-11-22) | Reviewed `cluster --execute` created the three-node krunkit profile `skill-test` (Kubernetes v1.37.0, arm64). All nodes became Ready, Calico reached 3/3, and `hostpath.csi.k8s.io` registered. Read-only `inspect` passed every cluster check and blocked only on the missing Strimzi Operator. |
| Live prerequisites, first attempt (2026-11-22) | All 49 reviewed resources were created. Strimzi became Ready after a 191-second image pull, which exceeded the 180-second wait. Prometheus Operator v0.95.1 never started: its pinned image existed only for linux/amd64. Fixes: v0.95.2 pins, recorded image platforms with an `image_platforms` preflight check, and a 600-second readiness wait. |
| Image platforms | All nine pinned digests were read from their registry indexes. Each now supports linux/amd64 and linux/arm64. Upstream v0.95.2 CRD schemas and ClusterRole rules equal the vendored resources. |
| Live prerequisites repair (2026-11-22) | A fresh plan reported false drift on the Strimzi Deployment because the API server stores `1000m` as `1`; resource quantities are now compared numerically. The 15 label-verified v0.95.1 operator objects were deleted with separate authorization. During CRD deletion the 3072 MiB control-plane node ran out of memory (VM root filesystem in RAM, about 1.2 GiB) and kube-apiserver restarted. `cluster.create.memory_mib` now has a 4096 MiB minimum, and the profile is being recreated at that size. |
| Live rebuild (2026-11-22) | After the user deleted the 3072 MiB profile, a reviewed plan recreated `skill-test` at 4096 MiB per node (control plane 1402 MiB available before prerequisites). The reviewed prerequisites plan created all 49 resources: Strimzi 1.3.0 and Prometheus Operator v0.95.2 became Ready, and Prometheus v3.16.0 reconciled. A fresh plan afterwards reported zero changes. Minikube set the kubeconfig current context to the new profile despite `--keep-context=true`; the previous current context was most likely empty. |
| Live data stages (2026-11-22) | `00-bootstrap`, `05-storage-csi`, and PostgreSQL credentials applied as reviewed. The first `30-postgres` apply was rejected by the restricted Pod Security profile: kubernetes provider v2.38.0 sends an omitted container `run_as_non_root` as `false`, overriding the Pod value. Terraform waited until the 600-second limit, and the stage was recorded as `uncertain`. Container security contexts now set `run_as_non_root = true` (guarded by `tests/test_pod_security.py`). With authorization, the untracked StatefulSet (no Pod, no data) and the stale state lock were removed; a fresh plan created only the StatefulSet, and PostgreSQL 17.11 became Ready on `skill-test-m03` with a bound 1Gi volume. |
| Live Kafka and monitoring (2026-11-22) | `31-kafka` applied; Strimzi reconciled Kafka, both topics, and both users to Ready in 340 seconds, and the Kafka client handoff published two application Secrets. The `40-monitoring` preflight then counted the Strimzi entity operator (same image) as a second cluster Operator; operator detection now skips Deployments labeled `strimzi.io/cluster` or owned by a `kafka.strimzi.io` resource. After the fix, `40-monitoring` applied and `verify` passed every readiness check. Prometheus reported both PodMonitor targets up (`pg_up` = 1, Kafka series present) and evaluated all three rules as inactive. |
| GPU device plugin (2026-11-23) | 11 isolated tests in `tests/test_gpu.py` passed with fake kubectl and minikube. They covered GPU-only and combined configurations, input rejection, node-pinned capacity forecasts, foreign-plugin and stale-registration blocking, the render-device probe, rollout and slot registration, DaemonSet plan review, the restricted smoke Pod, smoke cleanup on success, failure and unschedulable cases, leftover-Pod blocking, and smoke evidence bound to the plugin generation. The full offline suite passed 145 tests on Python 3.13. The native matrix with a local provider mirror passed all 20 profiles and 71 stage instances, with zero errors and zero warnings, including both GPU profiles. The plugin image digest and platforms (linux/amd64, linux/arm64, linux/arm) were read from Docker Hub. No cluster was contacted during these offline checks. |
| GPU live acceptance (2026-11-23) | On the existing three-node krunkit `skill-test` profile (arm64, Kubernetes v1.37.0), `inspect` found `/dev/dri/renderD128` on all three nodes and no other plugin. The reviewed `20-gpu` plan created only the namespace, NetworkPolicy and DaemonSet. All three plugin Pods became Ready under the NetworkPolicy, and every node advertised `devic.es/dri` capacity and allocatable 1. `verify` passed `20-gpu` and all existing stages. `gpu-smoke --execute` passed on `skill-test-m02` and deleted its Pod. A second `verify` accepted the smoke evidence. Apply returned before the new DaemonSet was Ready, so `verify` is the readiness gate. Vulkan and inference remain pending. |
| Verify and functional acceptance (2026-11-26, offline) | 24 focused tests passed using fake kubectl and Kafka tools. They cover per-object verification after denied reads and timeouts, alert-only rule comparisons, pending sharded Prometheus evidence, Kafka metadata and offset-commit flags, consumer-group absence after deletion, UID-conditional cleanup under replacement, environment-scoped leftovers, source Secret rotation, and client image binding. The full suite passed 216 tests on Python 3.10.11. A loopback fake API confirmed that kubectl sends the UID precondition and returns nonzero on conflict. Checks against live client images and services remain pending. |
| PostgreSQL recovery and credential expiry (2026-11-26, offline) | 16 focused tests passed with fake Kubernetes and Docker commands and real temporary OpenSSL certificates. They cover fixture ownership, isolated replay of a private verified snapshot, incremental hashing, cleanup failures, pending evidence without a fixture, PVC and PV identity, and full CA bundle comparison. The full suite passed 232 tests on Python 3.10.11. Live Kubernetes and isolated PostgreSQL startup and replay remain pending. |
| Terraform plan review and apply records (2026-11-26, offline) | 32 runtime tests passed with fake Terraform and kubectl. Regression cases cover an intervening write during Terraform planning, sensitive descendants in saved reviews and previews, tight-cluster replanning without crediting an interrupted apply as successful, and stable diagnostics across plan archival. The full suite passed 241 tests on Python 3.10.11. Live Terraform interruption and drift against real controllers remain pending. |
| Delete driver support (2026-11-26, offline) | 4 new tests passed with fake Minikube and kubectl, alongside the existing delete tests. They cover a krunkit VM restart during the data-loss inventory, unsupported drivers (`vfkit`, `docker`, `qemu2`) blocked at planning for keep, archive, and purge with no delete command or cluster read, a saved plan without process IDs refused at execution, and timeout and Ctrl-C after `minikube delete` started: `uncertain` reports, kept files, a consumed plan, and cleanup blocked until the VM process is gone. Existing tests still cover krunkit success, a surviving VM process, residual records, and keep, archive, and purge. The full suite passed 245 tests on Python 3.13.13. Live deletion remains pending. |
| Overwrite driver support (2026-11-28, offline) | 4 new tests passed with fake Minikube and kubectl. They cover drifted `vfkit` and `docker` profiles blocked at planning with no delete or start, a krunkit PID change during the state comparison, a saved overwrite plan without PIDs refused at execution, and a surviving krunkit process, timeout, or Ctrl-C after `minikube delete`: `uncertain` records, no archive, no replacement start, and `recreate-missing` blocked until the process exits. The full suite passed 249 tests on Python 3.13.13. Live overwrite remains pending. |
| Overwrite recovery and late PID checks (2026-11-28, offline) | 17 overwrite-focused tests passed, including four new cases for a PID change after the execution comparison, surviving VM evidence from an earlier attempt, legacy records without PID evidence, and a readable unchanged profile with an unreadable PID file. A separate fake-tool run confirmed legacy recreation through the reviewed confirmation option. The full suite passed 253 tests on Python 3.13.13. Live overwrite remains pending. |
| Delete for every creatable driver (2026-11-30, offline) | 9 new tests passed with fake Minikube, kubectl, docker, podman, virsh, and ps, alongside the updated delete tests. `docker` and `podman` profiles go from a plan made with only the workspace (saved configuration, default `keep`, no driver or runtime input) to a verified deletion after the user confirms the name. `vfkit`, `qemu2` (including Linux's truncated `qemu-system-aar` command name), and `kvm2` (domain UUIDs read with `LC_ALL=C`) reach verified deletions with `archive`. Refusals before `minikube delete`: a wrong or differently cased name, a profile name that another workspace owns, a missing unmanaged-data acceptance, acceptance on a plan that lists no unmanaged data, a changed container ID, domain UUID, or PID after approval, a profile driver that differs from the creation configuration, and the existing identity, shared-kubeconfig, and inventory cases. A zero exit code with a surviving container, domain, or QEMU process, or an unreadable container or domain listing, records `uncertain` with the reason and keeps the workspace and the `created` report; cleanup stays blocked until the check clears. An ambient `MINIKUBE_HOME` that differs from the creation record is ignored in favor of the recorded home. Parser tests reject stopped or unlabeled containers, malformed IDs, remote libvirt URIs, stopped domains, foreign PID owners, and malformed listings. The full suite passed 273 tests on Python 3.13.13. Live deletion on `vfkit`, `qemu2`, `docker`, `podman`, and `kvm2` remains pending, and so does live deletion on krunkit with this build. |
| Delete review fixes (2026-12-05, offline) | 7 new tests passed, and the existing delete fakes now write libmachine records, labeled volumes and networks, separate Docker contexts, and Podman rootful and rootless stores with a fake `sudo`. Covered:<br>• A docker profile whose plan, `minikube delete` (pinned `DOCKER_CONTEXT`), and checks all use one daemon. A changed ambient context or a replaced daemon behind the same context invalidates the plan, and a daemon swap during deletion records `uncertain`.<br>• Linux Podman through `sudo -n` as Minikube does, blocked when `MINIKUBE_ROOTLESS` selects another store or Minikube's `rootless` config disagrees.<br>• A missing node record and a kvm2 machine `ConnectionURI` that differs from the reviewed one, both blocked before dispatch.<br>• A node added after creation, reviewed and then detected as a residual record.<br>• Labeled containers, volumes, or networks that are not the profile's own, blocked; volumes left behind, recorded as `uncertain`.<br>• Unmanaged data that appears after approval: refused with the new items named and saved to `reports/cluster-delete-drift.json`, then a fresh plan that needs its own acceptance.<br>• A final removal check that fails after a passing first check, stored as the final `machine_check`.<br>• A recorded home not named `.minikube` or reached through a symbolic link, refused.<br>• The confirmation summary listing unmanaged objects by UID with a pointer to the exact JSON inventory.<br>The node-container label check now expects the profile name, as Minikube writes it. The full suite passed 280 tests on Python 3.13.13. Live runs on every driver remain pending. |
| KubeRay release and bundle (2026-12-07) | KubeRay `v1.8.0` was selected. The `kuberay-operator-1.8.0.tgz` chart matched its official index digest and was rendered with Helm `v4.1.1` for a single watched namespace. The result has four `ray.io` CRDs, namespaced RBAC, no cluster RBAC, and no webhooks. The operator index digest and its linux/amd64 and linux/arm64 platforms were read from quay.io. Upstream builds with `k8s.io` `v0.37.0` and runs end-to-end tests on kind `v1.35.0`. `tests/test_images.py` binds the packaged JSON to its recorded checksum, image pin, watch flag, and requests. |
| KubeRay offline orchestration (2026-12-07, offline) | 15 tests in `tests/test_kuberay.py` passed with fake kubectl and OpenSSL. They cover unchanged behavior without the field, a KubeRay-only plan with exact creations, and an empty repeat plan. They add KubeRay to a workspace with PostgreSQL, Strimzi, Prometheus, CSI storage, GPU, Terraform state, Secrets, and PVCs: exact KubeRay-only creations, no other object or state change, empty repeat plans for every component, and three-way Operator discovery. They also cover budget and measured-capacity blockers, compatible external reuse (cluster-wide and foreign namespace), incompatible, overlapping, `--config`, and foreign partial installations, shared CRDs, owned partial resume, stale plans, Ray namespace isolation, verify separating Operator rollout from missing, unestablished, or unserved APIs, scrape health from Prometheus targets, the summary review details, and the packaged example. The full suite passed 296 tests on Python 3.13.13 and on Python 3.10.11. Ruff passed. The package built reproducibly with the new files. |
| KubeRay review fixes (2026-12-07, offline) | 11 regression tests were added to `tests/test_kuberay.py`, and 5 existing KubeRay tests were updated for the new behavior. They cover the Operator Serve-port probe in both policy directions, Go flag forms and `$(VAR)` expansion with blocking of unresolved scopes, external namespace isolation reported as unverified through the plan summary, `inspect`, `verify`, and `interfaces.json`, owned isolation drift (removed `restricted` label, added allow-all egress, broadened peer, extra policy) before writes and in readiness reports, full LabelSelectors, a reused Operator inside the owned namespace, unexpected owned Operator identity, exact shared CRD schemas, digest-only image trust, scrape evidence tied to the Operator Pod IP and metrics port, the README bootstrap order, and the packaged image check only for managed installs. The full suite passed 307 tests on Python 3.13.13 and on Python 3.10.11. The Terraform format check passed and the package built reproducibly. Ruff reports one existing import-order finding in `tests/test_summary.py`, which this change does not touch. |
| KubeRay native matrix (2026-12-07) | All 22 profiles and 78 stage instances passed with Terraform `1.15.8` and Kubernetes provider `2.38.0`, with zero errors and zero warnings. This includes `kuberay-only` (`00-bootstrap`) and `kuberay-with-gpu-both-monitoring-on-storage-csi` (six stages), which validate the bootstrap Ray Serve client egress rule. No cluster was contacted. |
| Live data stages on the rebuilt profile (2026-12-17 to 2026-12-19) | `skill-test` was recreated as two krunkit nodes (control plane `skill-test`, worker `skill-test-m02`, 4096 MiB each, Kubernetes v1.37.0, arm64) because of host disk and memory limits; storage and data workloads are pinned to `skill-test-m02`. `inspect` passed all 21 checks. Reviewed plans applied without replanning: PostgreSQL `credentials --execute` (5 Secrets, none overwritten), `31-kafka` (9 added, 0 changed, 0 destroyed; Kafka, both topics, and both users Ready about 6 minutes after apply), `30-postgres` (7 added; PostgreSQL 17.11 2/2 Ready on `skill-test-m02` with a bound 1Gi Retain volume), the Kafka client handoff (2 Secrets), and `40-monitoring` (3 added). The Strimzi cluster operator restarted once during the first Kafka reconcile after a 300-second wait for the broker Pod and then completed. `verify` passed all 18 baseline checks: both PodMonitor targets up, `pg_up` = 1, `kafka_under_replicated_partitions` = 0, and all three rules loaded and inactive. |
| Live functional acceptance (2026-12-19) | `acceptance --component postgres` (run `a29b2d`) passed 8 of 8: `verify-full` TLS, wrong CA and plaintext rejected, limited application role, rolled-back write, privilege escalation denied, admin over the network and the application role on `postgres` rejected. `acceptance --component kafka` (run `a68139`) passed 6 of 6: mTLS metadata, client certificate required, one-message round-trip, fixture and producer topic denials, and consumer group denial. Both client Pods ran on `skill-test-m02`; all fixtures were deleted by UID, the fixture consumer group was confirmed absent, and the validation namespace was left empty. |
| Live backup and restore drill (2026-12-19 and 2026-12-21) | `backup --with-fixture` wrote a verified 1726-byte dump with one fixture row and removed the fixture schema afterwards. The first restore attempt (2026-12-21) failed before creating a container: `docker create` has a 120-second timeout, and the cold pull of the 667 MB pinned `postgres:17.11` image ran past it. Nothing was left behind. After a separate pull of the same digest (69 seconds), a fresh reviewed plan restored the dump into an isolated container with no network in about 6 seconds: row counts and the fixture matched, and the container was removed. `verify` accepted `postgres_backup_restore` for the current cluster, PVC, and PV UIDs. Pulling the image before `docker create` remains a follow-up. |
| Live KubeRay Operator (2026-12-21) | With `kuberay.enabled` set, the reviewed `prerequisites --component kuberay` plan created exactly 19 objects: namespace `skill-test-ray`, 7 NetworkPolicies, 4 `ray.io` CRDs, 2 Roles and 2 RoleBindings, and the Operator ServiceAccount, Deployment, and Service. No cluster RBAC or webhooks. Operator v1.8.0 became available on `skill-test-m02` about 60 seconds after the start. `00-bootstrap` added the two Ray Serve client egress policies (2 added), and the other stages replanned empty. An unmanaged workload in the application namespace was unchanged. `verify` passed all 23 baseline checks, including `kuberay_namespace` (owned, no isolation findings), `kuberay_operator`, `kuberay_watch_scope`, and both `kuberay_api` checks (`served`), and passed `kuberay_namespace_isolation`. `kuberay_operator_scrape` stays pending because the skill creates no PodMonitor or ServiceMonitor for the Operator. |
| Live acceptance | Readiness and scraping passed on `skill-test` (2026-11-22, and again on the rebuilt profile on 2026-12-19). Functional acceptance for PostgreSQL and Kafka passed on 2026-12-19, and the backup and restore drill passed on 2026-12-21. KubeRay Operator installation, served APIs, watch scope, and namespace isolation passed on 2026-12-21. Still pending: alert delivery and NetworkPolicy traffic (no runner), GPU workload execution, Operator scrape health (no Operator monitor), and RayService reconciliation, Ray Serve HTTP, and Ray GPU execution, which need a model workload and more cluster capacity than the two-node profile has. |

## Prerequisite checks

The fake Kubernetes runner used private temporary files. It simulated CRD
establishment, Operator rollouts, and Prometheus reconciliation. No test created
live Kubernetes resources or installed host packages. Real OpenSSL was used only
for temporary certificate generation and verification in the credential tests.

Prerequisite tests also checked that separate component plans count already managed
resources toward the memory budget. Create-only execution preserved successful
resources after an injected failure. A consumed plan could not run again. A fresh
plan resumed the unchanged owned resources.

The official Strimzi `1.3.0` and Prometheus Operator `v0.95.2` bundles were checked
before conversion to packaged JSON. Image digests were read from the official
release or registry. The local Prometheus profile uses `v3.16.0`. These source
checks establish provenance and schema consistency. They do not prove that the
images run correctly in a selected cluster.

The small profile requests 1088Mi for data services and exporters and 2Gi for its
two volumes. The selected cluster's existing Operators and CSI driver were reused
in the preflight. This estimate does not reserve the proposed placement. Startup,
connections, memory pressure, and training workloads still need runtime evidence.

## Native Terraform run (2026-11-14)

This section describes the 18-profile run before the GPU stage existed. The 2026-11-23 run with a local provider mirror passed 20 profiles and 71 stage instances; see the results table.

The report returned `status=pass`, `provider_probe=pass`, and `cases_passed=cases_planned=63`.

The audit checked every command result. All 63 initializations and all 63 validations exited 0. Each validation returned `valid=true`, no errors, no warnings, and an empty diagnostic list.

These static checks cover attribute references and configuration consistency. The additional console fixtures evaluate actual input conversion against each stage's explicit `object` type. They contain no providers, resources, or remote backend.

All 27 stage source files and lockfiles matched the copies used by the native run. Generated variables used the selected storage modes. Coverage included every Terraform root:

| Stage | Passing profile instances |
|---|---:|
| `00-bootstrap` | 18 |
| `05-storage` | 6 |
| `05-storage-csi` | 6 |
| `30-postgres` | 12 |
| `31-kafka` | 12 |
| `40-monitoring` | 9 |

[Native validation evidence](native-validation.json) lists profile coverage and source hashes. It stores the report digest and digests for all 126 command diagnostics. Private workspaces and raw TRACE logs are excluded from the package.

These results establish static Terraform and provider-schema consistency. They do not prove live CRD compatibility, service connectivity, permissions, network isolation, alert delivery, or recovery.

## I/O documentation review

The documentation review used `io_utils.py` and its actual callers as the reference. All 14 JSON storage tests and six boundary tests passed on Python 3.10. Seven temporary probe groups also passed. They covered literal arguments, stdin, child permissions, nonzero exits, timeouts, environment filtering, and path-check limits.

These checks do not establish crash recovery or complete protection against concurrent path changes. See [Artifact I/O and subprocesses](io.md) for the implemented limits.

## Run the checks

Run the offline suite from the repository root:

```sh
python3 -B -m unittest discover -s tests -v
```

Check Terraform formatting:

```sh
terraform fmt -check -recursive assets/infra
```

For the validation matrix, choose a new private report directory outside the repository:

```sh
python3 -B scripts/validate.py --report-dir "$HOME/local-k8s-validation/new-run"
```

The runner first checks provider communication. It then validates PostgreSQL-only, Kafka-only, and combined profiles. Each runs with monitoring off/on and storage reuse/create/csi. Two GPU profiles follow: GPU-only, and GPU with both data services, monitoring, and CSI storage. Two KubeRay profiles close the matrix: KubeRay-only, and KubeRay with GPU, both data services, monitoring, and CSI storage. That gives 22 profiles and 78 selected stage instances.

The runner uses explicit variable files. It needs a Terraform release whose `validate -help` lists `-var-file`; the tested release is `1.15.8`.

The runner does not call Kubernetes or run plan, apply, or credential commands. Provider installation may contact the registry. Add `--plugin-dir /path/to/mirror` to use an offline provider mirror.

Check `report.json` and the private diagnostics after each run. Static validation and live acceptance are separate results.

## Provider startup in a restricted environment

The first run failed before loading the provider schema. TRACE logging showed this error; the temporary path is shortened here:

```text
plugin init error: listen unix <temporary-directory>/plugin<id>: bind: operation not permitted
```

A minimal configuration with only `required_providers` and the lockfile failed in the same way. It contained no platform resources or Kubernetes connection. The execution environment denied the local socket used for provider RPC.

The same provider loaded successfully in the user's native terminal. The complete matrix then passed without changes to the pinned provider or Terraform assets.

If the provider probe hits this permission error, the runner returns `blocked` with `local_socket_denied`. It stops before the stage matrix. A later stage failure is recorded against that case, and the runner continues with other cases. Other provider failures keep their own diagnostic category.

## Packaging

The archive includes a source manifest and the published validation evidence. It excludes private runtime files. You can unpack it and run offline configuration without the original project directory.

Generated application settings remain marked `planned-not-connectivity-verified`. Deployment and functional tests must provide the remaining evidence.
