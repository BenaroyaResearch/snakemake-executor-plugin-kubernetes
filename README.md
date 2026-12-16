# snakemake-executor-plugin-kubernetes

A snakemake executor plugin for submission of jobs to Kubernetes.

## Pod settings (BRI fork)

All are unset by default, which leaves job pods as they were.

- `--kubernetes-priority-class-name NAME`: sets the pod's `priorityClassName`. The
  PriorityClass must exist in the cluster.
- `--kubernetes-node-selector KEY=VALUE ...`: labels a node must carry, added to the
  pod's `nodeSelector`. A job's `machine_type` resource still sets
  `node.kubernetes.io/instance-type` and wins over an entry for that key.
- `--kubernetes-preferred-node-labels KEY=VALUE[:WEIGHT] ...`: node labels to prefer.
  Each adds a preferred node affinity term (weight 1-100, default 50) beside the
  built-in `brivmrc.org/role=hpc` term (weight 100).
- `--kubernetes-supplemental-groups GID ...`: extra group ids in the pod's
  `securityContext.supplementalGroups`, e.g. an access group an NFS export checks.
  They merge with `runAsUser`/`runAsGroup`/`fsGroup`.

In a profile:

```yaml
kubernetes-priority-class-name: bri-pipeline-critical
kubernetes-node-selector:
  - brivmrc.org/role=hpc
kubernetes-preferred-node-labels:
  - brivmrc.org/tier=1:100
kubernetes-supplemental-groups: [64739]
```
