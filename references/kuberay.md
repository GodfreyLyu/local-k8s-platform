<!-- Purpose: Explain optional KubeRay preparation, reuse, isolation, capacity, evidence, and the model-project handoff. -->

# KubeRay for model serving

Set `kuberay.enabled=true` to prepare a cluster for a separate model project that later deploys a `RayService` and serves predictions over HTTP. This skill installs or reuses the KubeRay Operator, its CRDs, and an isolated Ray namespace. The model project owns its model image, `RayService`, Ray head and worker Pods, model weights, GPU requests, and HTTP endpoint.

KubeRay works alone or next to PostgreSQL, Kafka, monitoring, any storage mode, and the GPU device plugin. The field defaults to `false`; configurations without it behave as before.

## Pinned release

| Item | Value |
|---|---|
| Release | KubeRay `v1.8.0` (2026-11-26), from the official `kuberay-operator` Helm chart `1.8.0` |
| Chart archive | `kuberay-operator-1.8.0.tgz`, SHA-256 `5a52af6c…f17da29f`, matching the official chart index |
| Operator image | `quay.io/kuberay/operator:v1.8.0@sha256:3c3fa129…16d42a58` (index for `linux/amd64` and `linux/arm64`) |
| APIs | `ray.io/v1` `RayService`, `RayCluster`, `RayJob`; `RayCronJob` is installed but its feature gate stays off |
| Kubernetes | Built with `k8s.io` `v0.37.0`; upstream end-to-end tests run on kind `v1.35.0`. The project accepts `1.35`–`1.37`. |

`v1.8.0` was chosen over `v1.7.3` because only `v1.8` sets `RAY_AUTH_MODE=disabled` on Ray containers when `authOptions` is unset. Ray `2.61` enables token authentication by default, so a RayService on `v1.7.x` with current Ray images fails authentication. The packaged manifests are rendered from the chart without a runtime Helm dependency. See the [version record](../assets/infra/versions.json) and [NOTICE](../assets/prerequisites/NOTICE.md).

## Configuration

| Field | Meaning |
|---|---|
| `kuberay.enabled` | Select the KubeRay prerequisite. Default `false`. |
| `kuberay.namespace` | Namespace where the model project deploys `RayService`. Default `<environment_id>-ray`. It must differ from every other namespace this environment uses and from system namespaces. |
| `network.api_server_cidrs` | Required for a new Operator: its egress policy allows only these API server `/32` addresses. |

A complete KubeRay-only configuration is [environment.kuberay.example.json](../assets/environment.kuberay.example.json). It disables PostgreSQL, Kafka, monitoring, GPU, and storage, and needs no database credentials or volumes. `00-bootstrap` still owns the application and validation namespaces that may call Ray Serve.

To add KubeRay to an existing environment, keep the same configuration file and workspace and add one block:

```json
"kuberay": {"enabled": true}
```

Raise `budget.max_memory_requests_mib` by 128 if the current total leaves less room. Nothing else in the configuration changes, so existing Terraform state, Secrets, PVCs, StorageClasses, monitoring selectors, and the GPU plugin stay as they are.

## Commands

Run from the skill root with the environment's configuration and workspace.

```sh
# Offline: resolve the configuration and record interfaces (includes the Ray namespace).
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev configure

# 1. Plan only the KubeRay prerequisite (read-only; saves a plan ID).
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev prerequisites --component kuberay

# Optional: preview the saved plan again without contacting Kubernetes.
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev prerequisites --component kuberay --plan-id PREREQUISITE_PLAN_ID

# 2. After authorization of that exact plan:
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev prerequisites --component kuberay --plan-id PREREQUISITE_PLAN_ID --execute

# 3. Plan the bootstrap stage and preview its saved plan; this is a different plan ID.
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev plan --stage 00-bootstrap
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev apply --stage 00-bootstrap --plan-id BOOTSTRAP_PLAN_ID

# 4. After authorization of that bootstrap plan:
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev apply --stage 00-bootstrap --plan-id BOOTSTRAP_PLAN_ID --execute

# 5. Read-only checks.
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev inspect
python3 -B scripts/platform.py --config environment.json --workspace /private/path/foo-dev verify
```

`prerequisites` without `--component` includes KubeRay whenever it is enabled. In an existing environment, `--component kuberay` keeps the prerequisite plan limited to KubeRay. The bootstrap plan is still required there: it adds one `<environment_id>-ray-serve-client` egress NetworkPolicy in each of the application and validation namespaces so labeled clients can leave their default-deny namespaces for Ray Serve. In a fresh environment the same plan also creates those namespaces. Present each plan and get its own authorization before adding `--execute`.

## What the plan shows

The summary and the JSON report list:

- `Target`: context, API server, and `kube-system` UID.
- `plan ID` and `packaged kuberay version`.
- `KubeRay target namespace for the model project`, the mode (`install`, `resume`, `reuse`, or `installed`), the Operator, and its effective watch scope.
- `Ray namespace isolation`: `planned` (this plan creates it), `managed` (matches the reviewed policies), `external-verified`, or `external-unverified` with the missing controls. An external namespace is never changed.
- Each creation. Cluster-scoped objects (the namespace and four CRDs) are marked `cluster-scoped` and listed in `cluster_scoped_changes`. The Operator Deployment shows its requests (`100m` CPU, `128Mi` memory) in `resource_requests`.
- `Unchanged`: reused installations, such as `kuberay-operator`, `kuberay-crds`, or `kuberay-namespace`.
- `memory requested by managed prerequisites`.

A new installation creates, in order: the namespace, its NetworkPolicies, the four `ray.io` CRDs, two Roles and two RoleBindings in the Ray namespace, the ServiceAccount, the Deployment, and the metrics Service. It creates no ClusterRole, ClusterRoleBinding, or webhook. The Operator runs `--watch-namespace <kuberay.namespace>`, so its permissions and its watch cover only that namespace.

Execution rechecks the cluster identity, ownership, capacity, plan contents, sources, and configuration. Any difference rejects the plan before the first write. Objects are created with atomic `kubectl create` and never patched, replaced, adopted, or deleted.

## Ownership, reuse, and blockers

The prerequisite plan is the single owner of the Ray namespace. `00-bootstrap` never creates it; it only names it in the client egress rule. Configuration rejects a `kuberay.namespace` that equals the application, data, validation, GPU, storage, Kafka, or monitoring namespace.

Planning lists Deployments in all namespaces and finds KubeRay Operators by image (`kuberay/operator`) or container name (`kuberay-operator`). Strimzi and Prometheus Operators are matched by their own images, so the three are told apart in both directions.

The effective watch scope follows the Go flag rules the Operator uses: `-watch-namespace` or `--watch-namespace`, with a separate or `=` value, the last occurrence winning; no value or an empty one watches every namespace. Kubernetes `$(VAR)` expansion is applied from the container `env`, including a `metadata.namespace` field reference; `$$` escapes. A value from a ConfigMap, Secret, `envFrom`, or an undefined variable cannot be established, and neither can a `--config` file. Any such Operator blocks planning before reuse or installation is decided.

An image with `@sha256:` is compatible only when the digest is the packaged index or one of its recorded platform digests; a `v1.8.x` tag next to an unknown digest is not enough. Tag-only `quay.io/kuberay/operator:v1.8.x` images remain accepted.

| Live state | Result |
|---|---|
| No Operator watches the Ray namespace, no foreign Ray CRDs | `install`: create the packaged Operator and namespace. |
| One healthy, known external `v1.8.x` Operator watches the Ray namespace (cluster-wide or listed) in another namespace | `reuse`: keep its ownership; create only the namespace and its policies when absent. The head ingress rule admits that Operator's namespace and its full Pod selector, including `matchExpressions`, in one peer. |
| That Operator lives in an existing external namespace | `reuse` both; nothing is created. Isolation is reported as `external-verified` only when the namespace enforces Pod Security `restricted`, has a NetworkPolicy that denies all ingress and egress, and has no rule admitting every peer and port; otherwise `external-unverified`. |
| A reused Operator runs inside this environment's own Ray namespace | `reuse` with a scoped egress policy for that Operator's selector (API server `/32` addresses, Ray head ports 8265 and 8000) before the namespace default deny. Blocked when it watches other namespaces, serves webhooks, or the API addresses are not configured. |
| This environment's own partial installation, unchanged | `resume`: create only the missing objects. |
| Another Operator watches other namespaces and its CRDs match `v1.8.0` exactly | `install` the namespaced Operator and share the CRDs without claiming them. |
| External Operator watching the namespace runs another release, an unknown digest, or is not ready | Blocked; no second Operator is installed. |
| A covering Deployment carries this environment's labels but is not `<kuberay.namespace>/kuberay-operator` | Blocked as drift; no second controller is created. |
| Two Operators would watch the Ray namespace | Blocked as overlapping controllers. |
| An Operator's watch scope cannot be established | Blocked before any reuse or install decision. |
| Ray CRDs without any Operator and without this environment's labels | Blocked as a foreign partial installation. |
| Shared CRDs whose group, names, versions, or validation schema (including `x-kubernetes-validations`) differ from `v1.8.0` | Blocked. Fields the API server defaults outside the schema, such as `conversion.strategy: None`, are accepted. |
| The namespace exists without this environment's labels and no compatible Operator watches it | Blocked; choose another `kuberay.namespace`. |
| Owned isolation weakened: the `restricted` label removed, a policy rule or peer added or changed, or an unexpected policy in the namespace | Blocked as isolation drift; nothing is patched. Omitted TCP protocols and numeric ports written as strings are treated as the same policy. |
| An owned object drifted | Blocked; it is never patched. |
| `network.api_server_cidrs` misses a discovered API address | Blocked, naming the missing `/32` values. |

After a failed or interrupted execution, `reports/prerequisites-kuberay.json` records each result. The plan is consumed. Inspect the cluster, then prepare a fresh plan; it resumes only this environment's unchanged objects.

## Network isolation

The Ray namespace enforces Pod Security `restricted`. KubeRay copies the Ray container's `securityContext` to the containers it injects. Give Ray containers `runAsNonRoot`, `allowPrivilegeEscalation: false`, dropped capabilities, and the `RuntimeDefault` seccomp profile.

| Policy in `<kuberay.namespace>` | Allows |
|---|---|
| `<env>-default-deny` | Nothing: every Pod starts with no ingress and no egress. |
| `<env>-dns` | DNS egress to the configured DNS Pods. |
| `<env>-ray-nodes` | Ray Pods (`ray.io/is-ray-node=yes`) to and from each other. |
| `<env>-ray-head-operator` | Ray head Pods (`ray.io/node-type=head`) receive TCP 8265 (dashboard) and TCP 8000 (Serve) from the Operator peer only: its namespace and Pod selector in one peer. KubeRay v1.8 probes the head's Serve port before it labels the head as a Serve endpoint. |
| `<env>-ray-serve-clients` | Ray Serve Pods (`ray.io/serve=true`) receive TCP 8000 from Pods labeled `local-k8s-platform/access-ray-serve=true` in the application and validation namespaces. |
| `<env>-kuberay-operator` | An Operator inside the Ray namespace (packaged, or reused under the rules above): egress to the API server `/32` addresses on 443/8443 and to Ray head Pods on 8265 and 8000. |
| `<env>-kuberay-metrics` | With monitoring enabled: Prometheus Pods reach the in-namespace Operator metrics port 8080. |

Ray Pods get no route to PostgreSQL, Kafka, the Kubernetes API, or external networks. PostgreSQL and Kafka keep their own ingress rules and accept only labeled clients from the application and validation namespaces. Installing KubeRay grants no database or Kafka credentials. A model that downloads weights, uses the Ray autoscaler (which needs the API server), or reads data services needs its own reviewed NetworkPolicy and credentials from the model project. Serving on a port other than 8000 also needs a policy.

Calico enforces these rules. Allowed and denied traffic still have no automated runner.

## Capacity

The packaged Operator requests 128Mi of memory and 100m CPU, with a 512Mi memory limit. That request counts toward `budget.max_memory_requests_mib` together with already managed prerequisites. Externally reused Operators are excluded from the budget but use measured node capacity. Repeated plans count each installed Operator once.

| Selection | Requested memory |
|---|---|
| KubeRay only | 128Mi |
| Default data services with monitoring (1088Mi) + Strimzi, Prometheus Operator, and Prometheus (756Mi) + KubeRay | 1972Mi, within the 2048Mi default |
| Same with GPU on one node (32Mi) | 2004Mi |

Ray head and worker Pods, object store memory, model weights, and GPU requests belong to the later RayService. Planning does not reserve them. Size the cluster for them separately.

## Monitoring, storage, and GPU

- Monitoring: no monitor for the Operator is created. Add a PodMonitor or ServiceMonitor explicitly if you want Operator metrics. `verify` reports `kuberay_operator_scrape` from actual Prometheus targets. It counts only targets whose Pod is a Running Pod of the covering Operator Deployment (through its ReplicaSet owner references) and whose address is that Pod's IP and the Operator container's metrics port (`http`, 8080). Sidecar endpoints and similarly named Deployments do not count. The result is `pass` when every matching target is up, `fail` when any is down, and `pending` when monitoring is off, Prometheus is unreadable, the Operator Pods or port cannot be identified, or no target matches.
- Storage: the Operator uses no volume. Existing StorageClasses and PVCs are not read or changed. RayService volumes belong to the model project.
- GPU: a Ray worker requests `devic.es/dri: 1` like any other Pod. The plugin and its slots are unchanged. GPU execution of a model is a separate capability that the model project must prove.

## Readiness and evidence

`inspect` adds `kuberay_installation` with the target namespace and its isolation, the Operator and its rollout, its version and ownership, its effective watch scope, and the state of each Ray API. It checks `api_server_egress` whenever an Operator runs inside this environment's Ray namespace. Its image architecture check includes the packaged KubeRay image only when the packaged Operator is (or will be) installed; a reused external build is not judged by the packaged image index.

Planning, `inspect`, and `verify` write the latest isolation evidence to `reports/kuberay-isolation.json` and the `kuberay.isolation` field of `reports/interfaces.json`. Before any observation that field says `not-observed`.

`verify` reports separate baseline checks:

| Check | Pass condition |
|---|---|
| `kuberay_namespace` | The Ray namespace exists (`owned` or `external`) and owned isolation is neither `drift` nor `incomplete`. |
| `kuberay_operator` | One compatible `v1.8.x` Operator watches it and its rollout is `available`. |
| `kuberay_watch_scope` | That Operator's scope includes the namespace (`*` means all). |
| `kuberay_api:rayservices.ray.io` / `kuberay_api:rayclusters.ray.io` | The CRD is `served`; otherwise `missing`, `not-established`, or `not-served`. |

It also reports four functional items that stay separate from Operator readiness: `kuberay_namespace_isolation` (`pass` for `managed` or `external-verified`, `pending` for `external-unverified`, `fail` for owned drift), `kuberay_operator_scrape`, `ray_service_http`, and `ray_gpu_execution`. The last two stay `pending` because the model project owns them. Configuration evidence for isolation does not prove traffic behavior; that stays with the NetworkPolicy items.

## Handoff to the model project

`reports/interfaces.json` gains a `kuberay` block: the namespace, served APIs, Pod Security level, Serve port, client Pod label, client namespaces, and network limits. Give the model project:

1. The namespace for `RayService` objects.
2. A restricted `securityContext` for Ray containers.
3. The client label `local-k8s-platform/access-ray-serve=true` for in-cluster callers in the application namespace, and the Serve port 8000.
4. The GPU resource `devic.es/dri` when GPU is enabled.
5. The rule that any extra egress, credentials, or ports need their own reviewed change.

The Serve endpoint KubeRay creates is `<rayservice>-serve-svc.<namespace>.svc.cluster.local:8000`. `kubectl port-forward` works for local testing.

## Remaining live acceptance

Offline tests use fake kubectl. These items need a run on the selected Minikube environment:

- Creating the CRDs and Operator, and the rollout becoming available on the node architecture.
- The Operator reconciling a sample `RayService` under the namespace's policies and Pod Security level, including its Serve probe of a head-only cluster on port 8000 under Calico before the head receives `ray.io/serve=true`.
- HTTP prediction from a labeled client Pod, and rejection without the label.
- Prometheus scraping the real Operator metrics endpoint after a monitor is added, and the target labels matching the Pod IP and port this check expects.
- GPU execution in a Ray worker on krunkit.
- Reuse of a real external Operator, if one exists.
