# Kubernetes table APIs (batch 1)

Copy `src/main/java/com/apmosys/kubernetes/*` into your project. All files are new; your existing ones are untouched.
It uses your `EsQueryService`, `CommonUtils.parseInstant` and `ServiceResponse`.

Add to application.properties (match your real index patterns):

    elasticsearch.metricsindex=metrics-*     # you already have this
    elasticsearch.logsindex=logs-*           # new

**Not compiled or run yet** (Maven Central was not reachable where this was written). Run `mvn compile` first.

## Request

All are POST under `/api/k8s/table`:

    {
      "hostName": "crc",
      "st": "<start>", "et": "<end>",     // same format CommonUtils.parseInstant accepts
      "namespaces": ["netraa-layered"],    // optional
      "pods": [],                          // optional: containers, pods, podVolumes, logs
      "size": 100                          // logs only, max 1000
    }

## Endpoints

| Endpoint | Screen | Always null for now |
|---|---|---|
| /pvcs | Namespace details > PVC | usedBytes, usedPercent |
| /containers | Pod details > Containers | - (limits and reason are null when not set) |
| /pods | Node details > Pods, workload pods | - |
| /podVolumes | Pod details > Volume mounts | path, type, source, readOnly |
| /nodes | Nodes table | - |
| /nodeConditions | Node details > Conditions | since; NetworkUnavailable status |
| /namespaces | Namespaces table | storage, cpuThrottling.value, oomKills.value, alerts, alertLevel |
| /services | Services table | ports (externalIp is null unless there is an ingress IP) |
| /logs | Logs tab | - |

## Units and field names
- Numbers are raw: `cpuMillicores`, `memoryBytes`, `capacityBytes`. Format them in Angular ("28.2 mCores", "71 MiB").
- Frontend mock names differ in places: `ns` -> `namespace`, `mem` -> `memoryBytes`, `cpu` -> `cpuMillicores`,
  log `msg` -> `message`, `time` -> `timestamp`.
- Namespaces table `cpu` / `memory` are percent of node allocatable.

## How values are chosen
- Tables show current state: the latest value in the 5 minutes before `et` (LATEST_WINDOW in TableHelper).
  An `et` with no data in those 5 minutes returns an empty list. Logs use the whole st-et range.
- `hostName` matches `kubernetes.node.name`; documents without it (PVC, PV, service) match `host.name`.
- With more than one node this needs a change: namespace, deployment and similar documents carry the node
  of the collector, and PVC / service documents are cluster-wide.
- Node requests count running containers only.
- Up to 1000 values per grouping level.

## Check on your cluster
These fields were not in your samples: kubernetes.container.cpu.limit.cores, kubernetes.container.memory.limit.bytes,
kubernetes.container.status.reason, kubernetes.service.ingress_ip.
If Elasticsearch rejects an unmapped field, remove that line from the service.

## Next batch
Workloads (Deployment and DaemonSet data exists; no StatefulSet, Job or CronJob datasets in your sample),
service details, and the usage charts. Not collected in your sample: Kubernetes events, processes, quotas.
Cluster list is skipped as requested.

## Seen in your existing code
- `ServiceMetricsService` has `value.booleanValuae()`; it should be `booleanValue()`.
- `extractMetric` rounds to 2 decimals, so 0.005 cores becomes 0.01. The new tables do not use it.
- Your log sample splits one .NET log entry over several documents; multiline settings on the agent would fix that.
