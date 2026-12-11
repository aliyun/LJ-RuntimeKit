# LJ-RuntimeKit

LJ-RuntimeKit is a set of open-source Kubernetes components for managing heterogeneous accelerator resources (GPU, PPU, etc.) in cloud-native environments. It works alongside the LJ Runtime Kit daemon to provide device discovery, resource scheduling, monitoring, and lifecycle management.

## Documentation

Product documentation for Lingjun Intelligent Computing:
<https://help.aliyun.com/zh/intelligent-computing-lingjun/product-introduction-2>

## Components

| Component | Description |
|:--|:--|
| **LJ-RuntimeKit-Device-Plugin** | Kubernetes Device Plugin that registers accelerator devices with kubelet via gRPC, handling device discovery, health monitoring, and allocation. |
| **LJ-RuntimeKit-Scheduler-Framework** | Out-of-tree Scheduler Framework plugin that provides topology-aware scoring, time-sharing scheduling, and MIG-aware placement for heterogeneous resources. |
| **LJ-RuntimeKit-Exporter** | Prometheus exporter that collects accelerator metrics (utilization, memory, temperature, etc.) via gRPC and exposes them as standard Prometheus endpoints. |
| **LJ-RuntimeKit-Controller** | Kubernetes controller that watches node label changes and manages the enable/disable lifecycle of runtime components on target nodes via Job-based agents. |
| **LJ-RuntimeKit-JobController** | Controller for profiling and ComputeDomain (DRA + IMEX) jobs targeting PPU1.5 (890P) ICNLink workloads, including the node agent that runs them. |
| **Migration-Controller** | Control plane for container live migration, providing the `migration.io` CRDs and their controllers. |
| **Migration-Worker** | Data-plane worker pods that perform checkpoint and restore during container live migration. |

The IMEX / ComputeDomain implementation in this repository targets **PPU1.5 (890P)** for multi-node PPU memory sharing over **PPU ICNLink**. It requires compatible node Runtime services, drivers, and an IMEX daemon; the open-source orchestration components alone do not provide the node-side or hardware capabilities.

## Quick Start

### Using Pre-built Images

Pre-built container images are available for each component. Deploy using the unified deployment script:

```bash
# Deploy all components with a matching image tag
lj_runtimekit_version=v1.14.0-k8s1.34 ./deploy/deploy-all.sh deploy

# Deploy specific components with the same tag
lj_runtimekit_version=v1.14.0-k8s1.34 ./deploy/deploy-all.sh deploy --components=device-plugin,scheduler,exporter,controller

# Undeploy all components (no image pull or version required)
./deploy/deploy-all.sh undeploy
```

The deployment script and manifests are located in the `deploy/` directory at the repository root. Deployment requires Bash 4+, `kubectl`, and a configured `crictl`. The script pulls the selected components' images (including auxiliary images) before applying any manifests, using `lj_runtimekit_version` as the full image tag without modifying the YAML files. If unset, the tags in the manifests are used.

`crictl pull` caches images only in the current node's configured container runtime; other cluster nodes still need registry access.

### Building from Source

Each component can be built independently:

```bash
cd LJ-RuntimeKit-<Component>
make build     # Build binary
make docker    # Build container image
```

See each component's README for detailed build instructions.

## Configuration Customization

Device Plugin, Scheduler Framework, and Exporter support lightweight configuration customization via ConfigMap without rebuilding images. Protocol constants such as extended resource names and node label keys are externalized in `protocol.yaml`, mounted into containers at `/etc/aliyun-gpu-protocol/protocol.yaml`.

Example — customize resource names:

```yaml
# protocol.yaml (ConfigMap data)
resources:
  gpu: "alibabacloud.com/gpu"
  gpu-core: "alibabacloud.com/gpu-core.percentage"
  gpu-memory: "alibabacloud.com/gpu-memory.percentage"
```

The ConfigMap is set to `optional: true` — components fall back to compiled defaults when it is absent. Changes must be applied consistently across all three components.

## Kubernetes Version Compatibility

The Scheduler Framework is compiled as an out-of-tree plugin against `k8s.io/kubernetes`. Use the provided script to switch target versions:

```bash
cd LJ-RuntimeKit-Scheduler-Framework
./hack/download-deps.sh v1.34.0
go mod tidy && go mod vendor
make build
```

Pre-built images are currently available for: **v1.34, v1.35, v1.37**.

## License

See [LICENSE](LICENSE) for details.
