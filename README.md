# `k8` — Deterministic Control Plane for Distributed Compute & Frontier MLOps

> **Foundational Systems Thesis:**  
> 1. **Dual-State Determinism:** Every production AI system is a stochastic, dual-state distributed state machine governed simultaneously by **Code ($\mathcal{C}$)**, **Data ($\mathcal{D}$)**, and **Weights ($\mathcal{W}$)** — formally expressed as $\mathcal{S} = f(\mathcal{C}, \mathcal{D}, \mathcal{W})$.  
> 2. **Declarative Convergence:** Imperative cluster mutations (`kubectl apply` from local shells) introduce unversioned state drift. Only cryptographically signed, Git-reconciled state transitions survive at planetary scale.  
> 3. **Reproducibility Invariant:** If a model inference endpoint, distributed training run, or cluster network topology cannot be deterministically reconstructed from a single Git commit `SHA`, it is considered broken.

[![Governance](https://shields.io)](https://github.com)
[![Control Plane](https://shields.io)](https://kubernetes.io)
[![Reconciliation](https://shields.io)](https://github.com)
[![Security](https://shields.io)](https://github.com)
[![FinOps](https://shields.io)](https://github.com)

---

## 0. Architectural Abstract

Modern ML platforms collapse in production not from flawed neural architectures, but from **control-plane entropy**: unpinned dependencies, training-serving feature skew, silent embedding drift, and unmanaged GPU memory fragmentation.

**`k8`** is an uncompromising, first-principles systems engineering showcase built from bare metal up. Beginning with an atomic container scheduling primitive (`hello-pod.yaml`) governed by strict trunk-based Pull Request gates, this repository systematically constructs a **self-healing, zero-trust, FinOps-optimized Kubernetes & MLOps infrastructure**. Every layer is engineered to satisfy strict mathematical bounds on **availability**, **tail latency ($P_{99}$)**, **cryptographic provenance**, and **cost-per-token**.

---

## 1. End-to-End Multi-Plane Systems Topology

```text
====================================================================================================
                             PLANE 0: CRYPTOGRAPHIC SOURCE OF TRUTH (GIT)
  [Engineer / Agent] ──(feat/* branch)──▶ [PR Gate: yamllint + kubeconform + Trivy] ──▶ [main]
====================================================================================================
                                                 │
                                  (Continuous Reconciliation Loop)
                                                 ▼
====================================================================================================
                          PLANE 1: KUBERNETES ORCHESTRATION & GITOPS KERNEL
  ┌──────────────────────────────────────────────────────────────────────────────────────────────┐
  │  [ArgoCD Controller] ──▶ Reconciles Desired State ──▶ [Kyverno Admission Policy Webhook]     │
  │  [Karpenter Provisioner] ──▶ JIT Node & Spot GPU Scheduling ──▶ [Cilium eBPF CNI Mesh]       │
  └──────────────────────────────────────────────────────────────────────────────────────────────┘
          │                                      │                                      │
          ▼                                      ▼                                      ▼
┌───────────────────┐                  ┌───────────────────┐                  ┌───────────────────┐
│ PLANE 2: DATA &   │                  │ PLANE 3: TRAINING │                  │ PLANE 4: FRONTIER │
│ FEATURE FABRIC    │                  │ & LINEAGE SPINE   │                  │ INFERENCE ENGINE  │
│                   │                  │                   │                  │                   │
│ • LakeFS / DVC    │ ──(Immutable)──▶ │ • Kubeflow / Ray  │ ──(Safetensors)▶ │ • vLLM / Triton   │
│   Byte-Snapshots  │    Data Hash     │ • PyTorch FSDP    │    + SHA-256     │   PagedAttention  │
│ • Feast Store     │                  │ • MLflow Registry │                  │ • KServe Canary   │
│   (Parquet/Redis) │                  │   (Postgres + S3) │                  │ • KEDA Scale-to-0 │
└───────────────────┘                  └───────────────────┘                  └───────────────────┘
          ▲                                                                             │
          │                       PLANE 5: CLOSED-LOOP TELEMETRY                        │
          └───────(Automated Retrain Trigger ◀── Prometheus + NVIDIA DCGM + OTel)───────┘
====================================================================================================
```

---

## 2. Non-Negotiable Systems Invariants

Every manifest, pipeline, and controller committed to `kitavidouglas/k8` is mathematically constrained by five core invariants:

| Invariant | Formal Contract | Enforcement & Verification Mechanism |
| :--- | :--- | :--- |
| **I. Artifact Immutability** | `tag(image) != :latest` AND `hash(weights) == SHA-256` | Mutable container tags and unhashed model weights are rejected at admission by **Kyverno** policies. |
| **II. Bounded Compute** | `0 < Requests(r) <= Limits(r) < Infinity` | Every container declares deterministic CPU, RAM, ephemeral storage, and `://nvidia.com` bounds to prevent kernel `OOMKiller` cascades. |
| **III. Controller Supervision** | `Kind(workload) != Pod` *(in production)* | Raw `Pod` manifests exist strictly in Horizon I sandbox verification; production workloads require `Deployment`, `StatefulSet`, or `Job` controllers. |
| **IV. Zero-Trust Least Privilege** | `Capabilities(pod) == ∅` AND `UID != 0` | Default-deny L3/L4 `NetworkPolicies`, read-only root filesystems, non-root execution, and ephemeral OIDC/IRSA tokens (zero static credentials). |
| **V. Deterministic MTTR** | `MTTR(rollback) <= 60 seconds` | Any corrupted deployment or degraded model revision is atomically reverted via `git revert` on `main` + ArgoCD reconciliation. |

---

## 3. Deep-Dive Architectural Engineering Across the Stack

### A. Control Plane & Kernel Mechanics (`etcd` $\rightarrow$ `kubelet`)
* **State Serialization:** Every declarative YAML submitted to `kube-apiserver` undergoes authentication, RBAC authorization, mutating/validating admission webhooks, and protobuf serialization into `etcd` via Raft consensus.
* **Bin-Packing & QoS Classes:** By setting `requests == limits` for critical inference workloads, Kubernetes assigns the **`Guaranteed` Quality of Service (QoS) class**, pinning CPU cores (`cpuset` static policy) and isolating workloads from noisy-neighbor eviction under memory pressure.
* **Graceful Termination Lifecycle:** Pods implement `preStop` lifecycle hooks (`sleep 5`) synchronized with `terminationGracePeriodSeconds` so in-flight HTTP/gRPC requests drain completely before `kube-proxy` / eBPF endpoints remove the pod IP from load-balancing tables.

### B. Training-Serving Parity & Feature Determinism
* **Eliminating Skew:** Offline batch transformations (Apache Spark / Polars) and online low-latency feature lookups (FastAPI / Rust microservices) share unified transformation definitions via **Feast**, preventing silent distribution shifts between training and inference.
* **Cryptographic Lineage:** Every training run logs its exact `git_commit_sha`, `dataset_lakefs_commit`, hyperparameter vector, and evaluation confusion matrix to **MLflow**, serializing weights in zero-copy **`safetensors`** format to prevent arbitrary pickle deserialization exploits.

### C. High-Throughput Inference & GPU Memory Economics
* **KV-Cache Optimization:** Large Language Model endpoints utilize **vLLM** with **PagedAttention**, eliminating external memory fragmentation in GPU High-Bandwidth Memory (HBM) and achieving up to 24x higher throughput via continuous iteration-level batching.
* **Hardware Partitioning & Elasticity:** Development workloads utilize **NVIDIA MIG (Multi-Instance GPU)** hardware partitioning, while production endpoints combine **KEDA** (scaling replicas based on Prometheus queue depth / tokens-per-second) with **Karpenter** (provisioning spot GPU instances in sub-45 seconds and consolidating underutilized nodes).

---

## 4. Repository Directory Topology

```text
k8/
├── hello-pod.yaml                  # [Horizon I] Atomic container scheduling & lifecycle primitive
├── manifests/                      # [Horizon II] Production Deployments, Services, Ingress & PDBs
│   ├── base/                       # Canonical environment-agnostic Kustomize base manifests
│   └── overlays/                   # Declarative environment mutations (dev, staging, prod)
├── platform/                       # [Horizon III] ArgoCD ApplicationSets, Kyverno policies & RBAC
├── pipelines/                      # [Horizon IV] Kubeflow/Ray distributed FSDP training & MLflow
├── serving/                        # [Horizon V] vLLM/Triton inference engines, KServe & KEDA
├── observability/                  # [Horizon V] Prometheus rules, NVIDIA DCGM & drift monitors
└── .github/workflows/              # Automated PR CI gates (yamllint, kubeconform, Trivy)
```

---

### Horizon I: Kernel Primitives & Scheduling Mechanics *(Completed)*
* [x] **Cryptographic Trunk Governance:** Enforce branch protection rulesets on `main` requiring PR-gated merges.
* [x] **Atomic Scheduling Primitive (`hello-pod.yaml`):** Deploy a `Guaranteed` QoS, rootless, digest-pinned Pod with `preStop` lifecycle drainage.
* [x] **Automated PR Validation Gate:** Enforce `yamllint`, `kubeconform` schema validation, and `Trivy` misconfiguration scanning on every pull request.
