# Kubernetes count APIs

Count / summary cards for each Kubernetes page. They are built on the table services
(`/api/k8s/table/*`), so a card and its table always agree.

All are GET under `/api/k8s/count`. Every call takes `hostName`, `st`, `et` (yyyyMMddHHmm).
Detail pages add only what the page already has in its URL query params:

| Endpoint | Extra params |
|---|---|
| /cluster, /nodes, /namespaces, /workloads | none |
| /node | `node` |
| /namespace | `namespace` |
| /workload | `namespace`, `type` (Deployment, DaemonSet, StatefulSet, ReplicaSet, Job, CronJob), `workload` |
| /pod | `pod`, optional `namespace` |

Example: `GET /api/k8s/count/workload?hostName=crc&namespace=openshift-dns&type=DaemonSet&workload=dns-default&st=202611241000&et=202611241045`

Counts show current state: the latest value in the 5 minutes before `et` (TableHelper.LATEST_WINDOW).
Only `restartsInWindow` on /pod uses the whole st-et range.

Pod details: node-details and workload-details link to pod-details with only `pod` in the URL.
Pod names are unique per namespace, so add `namespace` to those links in the frontend
(`onPodClick`) and pass it here.

## Endpoints

| Endpoint | Frontend page / fields | null for now |
|---|---|---|
| /cluster | kubernetes-clusters `clusterSummaryMap`: totalNodes, totalPods, podsRunning/Pending/Failed, namespaces, deployments, deploymentsHealthy/Unhealthy, services, health | - |
| /nodes | kubernetes-node cards: totalNodes, healthyNodes(+Pct), nodesWithIssues(+Pct), pod phases, podCapacity, podsUsed, podCapacityUtilizedPct, cpuUsagePct/UsedCores/AllocatableCores, memoryUsagePct/UsedGiB/AllocatableGiB, cpuRequestsPct/UsedCores, `nodeHealth` [Ready, NotReady, Unknown], `nodeConditions` [{label, ready, total}] | - |
| /node | node-details `kpis`: cpuAllocatableCores, cpuUsagePct, memoryAllocatableBytes, memoryUsagePct, podsCurrent/Allocatable/Pct, diskUsed/Capacity/UsagePct, conditionsHealthy/Total/Status | networkInBps, networkOutBps |
| /namespaces | kubernetes-namespace tiles: totalNamespaces, namespacesWithIssues, issuesPercent, pod phases, podsUsagePercent, cpuUsagePercent (+cores), memoryUsagePercent (+GiB), storageRequestedGiB | storageUsagePercent, storageUsedGiB |
| /namespace | namespace-details `stats`: pods {running/total}, deployments, statefulSets, daemonSets, jobsCronJobs {ready, total, pct, status}, services {total, byType}, pvcs {total, bound, requestedGiB, capacityGiB} | pvcs.usedGiB, pvcs.usedPct |
| /workloads | kubernetes-workload: totalWorkloads, healthyWorkloads, workloadsWithIssues, updatingWorkloads (+pct), pod phases, `byType` (type tabs), `byStatus`, `byNamespace` (sorted, take top 5) | - |
| /workload | workload-details `kpis`: replicasReady/Desired, pod phases, cpu and memory total + avg per pod, restartsTotal, status, statusReason | cpuChangePct, memoryChangePct ("vs last 2h") |
| /pod | pod-details: containersReady/Total, status, statusDetail, restartsTotal, restartsInWindow | - |

Pod phase fields everywhere: `totalPods, podsRunning, podsPending, podsFailed, podsSucceeded, podsUnknown`.

## Workload status rules (WorkloadStateService)

| Kind | ready / desired | Status |
|---|---|---|
| Deployment | available / desired | Updating if updated < desired, Degraded if available < desired, else Healthy |
| DaemonSet | ready / desired | Degraded if ready < desired or unavailable > 0 |
| StatefulSet | ready / desired | Updating if generation observed < desired, Degraded if ready < desired |
| ReplicaSet | ready / desired | only ReplicaSets with desired > 0 are counted (old revisions are skipped) |
| Job | succeeded / completions | Completed if status.complete, Degraded if status.failed, else Healthy (running) |
| CronJob | - | Healthy; statusReason "Suspended" when suspended |

"Healthy workloads" counts Healthy + Completed.
Frontend status labels differ (Running / Pending / Failed / Updating); map them in Angular or tell me which you want.

## Known gaps
- StatefulSet, Job and CronJob datasets are not in your sample. Those kinds return 0 rows; if Elasticsearch
  rejects their unmapped fields, WorkloadStateService catches it and returns no rows.
- Pods of a CronJob are owned by its Jobs, so /workload with kind CronJob shows 0 pods.
- Node network rate needs a rate calculation over time (counters are 0 on crc anyway).
- "vs last 2h" changes need a second time range; planned with the usage charts.
