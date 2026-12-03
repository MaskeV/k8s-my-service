package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.json.JsonData;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

import static com.apmosys.kubernetes.util.DocPath.*;
import static com.apmosys.kubernetes.util.EsQueryService.timerangeFilter;

/**
 * Table APIs for the inner Kubernetes pages (nodes, namespaces, pods, containers, PVCs, PVs, services).
 *
 * Scope: everything is filtered by host.name (the "hostName" param), the same way the existing
 * APIs work. On a single-node cluster host.name == node name, so this is the whole cluster.
 * nodeName additionally filters on kubernetes.node.name for the datasets that have it.
 *
 * Every table shows the latest document per object inside [st, et]. Keep the window short
 * (default 10 min) so deleted pods do not show up as current.
 *
 * Fields the frontend wants but the data does not have are returned as null, and each response
 * lists them under "missingFields" with what would be needed to fill them.
 */
@Service
@RequiredArgsConstructor
public class K8sTableService {

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    @Value("${k8s.cluster.field:host.name}")
    private String clusterField;

    @Value("${k8s.tables.window-minutes:10}")
    private long defaultWindowMinutes;

    private static final int MAX_TERMS = 10000;

    // Datasets
    private static final String DS_STATE_CONTAINER = "kubernetes.state_container";
    private static final String DS_CONTAINER = "kubernetes.container";
    private static final String DS_STATE_POD = "kubernetes.state_pod";
    private static final String DS_POD = "kubernetes.pod";
    private static final String DS_STATE_NODE = "kubernetes.state_node";
    private static final String DS_NODE = "kubernetes.node";
    private static final String DS_STATE_NAMESPACE = "kubernetes.state_namespace";
    private static final String DS_STATE_SERVICE = "kubernetes.state_service";
    private static final String DS_STATE_DEPLOYMENT = "kubernetes.state_deployment";
    private static final String DS_STATE_REPLICASET = "kubernetes.state_replicaset";
    private static final String DS_STATE_PVC = "kubernetes.state_persistentvolumeclaim";
    private static final String DS_STATE_PV = "kubernetes.state_persistentvolume";
    private static final String DS_VOLUME = "kubernetes.volume";

    /** Which optional filters apply to a dataset. */
    private record Filters(boolean namespace, boolean node, boolean pod) {
        static final Filters NONE = new Filters(false, false, false);
        static final Filters NS = new Filters(true, false, false);
        static final Filters NS_NODE_POD = new Filters(true, true, true);
        static final Filters NODE = new Filters(false, true, false);
    }

    /** Request scope shared by all tables. */
    public record Scope(String hostName, Instant start, Instant end, String namespace, String nodeName, String podName) {
        Scope withoutNamespace() {
            return new Scope(hostName, start, end, null, nodeName, podName);
        }
    }

    public Scope scope(String hostName, String st, String et, String namespace, String nodeName, String podName) {
        Instant end = blank(et) ? Instant.now() : CommonUtils.parseInstant(et);
        Instant start = blank(st) ? end.minus(Duration.ofMinutes(defaultWindowMinutes)) : CommonUtils.parseInstant(st);
        return new Scope(hostName, start, end, trimToNull(namespace), trimToNull(nodeName), trimToNull(podName));
    }

    // =================================================================== public API

    public ServiceResponse getPvcs(Scope s) throws IOException {
        return ok(table(s, pvcRows(s), mapOf(
                "used", "Filled only when a running pod mounts the PVC (kubelet reports it in kubernetes.volume with kubernetes.persistentvolumeclaim.name). Otherwise null.")));
    }

    public ServiceResponse getPvs(Scope s) throws IOException {
        return ok(table(s, pvRows(s), mapOf(
                "reclaimPolicy", "Not collected by Metricbeat state_persistentvolume.",
                "accessModes", "Not on the PV; taken from the bound PVC when there is one.")));
    }

    public ServiceResponse getContainers(Scope s) throws IOException {
        return ok(table(s, containerRows(s), mapOf(
                "cpuPctOfLimit / memPctOfLimit", "null when the container has no CPU/memory limit set.")));
    }

    public ServiceResponse getPods(Scope s) throws IOException {
        return ok(table(s, podRows(s), mapOf(
                "qosClass", "Not collected by Metricbeat state_pod.")));
    }

    public ServiceResponse getNodes(Scope s) throws IOException {
        List<Map<String, Object>> rows = nodeRows(s);
        Map<String, Object> out = table(s, rows, mapOf());
        out.put("summary", nodeSummary(rows, podRows(s)));
        return ok(out);
    }

    public ServiceResponse getNamespaces(Scope s) throws IOException {
        return ok(table(s, namespaceRows(s), mapOf(
                "podsTotal", "Shows the total pod count. The intended value (pod quota) needs the state_resourcequota metricset, which is not enabled.",
                "cpuThrottling", "Needs CPU CFS throttling metrics (cAdvisor), not collected by the Metricbeat kubernetes module.",
                "alerts / alertLevel", "No alert source connected yet.",
                "storage", "Percent of PVC capacity used. null when no PVC in the namespace reports usage.")));
    }

    public ServiceResponse getServices(Scope s) throws IOException {
        return ok(table(s, serviceRows(s), mapOf(
                "ports", "Not collected by Metricbeat state_service.")));
    }

    // =================================================================== PVC / PV

    private List<Map<String, Object>> pvcRows(Scope s) throws IOException {
        List<Map<String, Object>> pvcs = latestDocs(s, DS_STATE_PVC, Filters.NS,
                "kubernetes.namespace", "kubernetes.persistentvolumeclaim.name");
        Map<String, Map<String, Object>> pvByName = indexBy(latestDocs(s, DS_STATE_PV, Filters.NONE,
                "kubernetes.persistentvolume.name"), d -> str(d, "kubernetes.persistentvolume.name"));
        Map<String, Map<String, Object>> usageByPvc = indexBy(latestDocs(s, DS_VOLUME, Filters.NS,
                        "kubernetes.namespace", "kubernetes.persistentvolumeclaim.name"),
                d -> str(d, "kubernetes.namespace") + "/" + str(d, "kubernetes.persistentvolumeclaim.name"));

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : pvcs) {
            String ns = str(d, "kubernetes.namespace");
            String name = str(d, "kubernetes.persistentvolumeclaim.name");
            String volumeName = str(d, "kubernetes.persistentvolumeclaim.volume_name");
            Double requested = num(d, "kubernetes.persistentvolumeclaim.request_storage.bytes");
            Map<String, Object> pv = pvByName.get(volumeName);
            Double capacity = pv != null ? num(pv, "kubernetes.persistentvolume.capacity.bytes") : null;
            if (capacity == null) capacity = requested;

            Map<String, Object> usage = usageByPvc.get(ns + "/" + name);
            Double usedBytes = usage != null ? num(usage, "kubernetes.volume.fs.used.bytes") : null;
            Double volCapacity = usage != null ? num(usage, "kubernetes.volume.fs.capacity.bytes") : null;
            Double usedPct = pct(usedBytes, volCapacity != null ? volCapacity : capacity);
            Instant created = instant(d, "kubernetes.persistentvolumeclaim.created");

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", name);
            r.put("namespace", ns);
            r.put("status", str(d, "kubernetes.persistentvolumeclaim.phase"));
            r.put("capacity", gib(capacity));
            r.put("used", usedBytes == null ? null : withPct(gib(usedBytes), usedPct));
            r.put("storageClass", str(d, "kubernetes.persistentvolumeclaim.storage_class"));
            r.put("accessMode", str(d, "kubernetes.persistentvolumeclaim.access_mode"));
            r.put("volumeName", volumeName);
            r.put("age", age(created, s.end()));
            // raw values for sorting / charts
            r.put("capacityBytes", toLong(capacity));
            r.put("requestedBytes", toLong(requested));
            r.put("usedBytes", toLong(usedBytes));
            r.put("usedPct", usedPct);
            r.put("createdAt", created == null ? null : created.toString());
            rows.add(r);
        }
        rows.sort(byKeys("namespace", "name"));
        return rows;
    }

    private List<Map<String, Object>> pvRows(Scope s) throws IOException {
        List<Map<String, Object>> pvs = latestDocs(s, DS_STATE_PV, Filters.NONE, "kubernetes.persistentvolume.name");
        Map<String, Map<String, Object>> pvcByVolume = indexBy(latestDocs(s, DS_STATE_PVC, Filters.NONE,
                        "kubernetes.namespace", "kubernetes.persistentvolumeclaim.name"),
                d -> str(d, "kubernetes.persistentvolumeclaim.volume_name"));

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : pvs) {
            String name = str(d, "kubernetes.persistentvolume.name");
            Double capacity = num(d, "kubernetes.persistentvolume.capacity.bytes");
            Map<String, Object> pvc = pvcByVolume.get(name);

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", name);
            r.put("status", str(d, "kubernetes.persistentvolume.phase"));
            r.put("capacity", gib(capacity));
            r.put("storageClass", str(d, "kubernetes.persistentvolume.storage_class"));
            r.put("claim", pvc == null ? null : str(pvc, "kubernetes.namespace") + "/" + str(pvc, "kubernetes.persistentvolumeclaim.name"));
            r.put("accessModes", pvc == null ? null : str(pvc, "kubernetes.persistentvolumeclaim.access_mode"));
            r.put("reclaimPolicy", null);
            r.put("capacityBytes", toLong(capacity));
            rows.add(r);
        }
        rows.sort(byKeys("name"));
        return rows;
    }

    // =================================================================== containers

    private List<Map<String, Object>> containerRows(Scope s) throws IOException {
        List<Map<String, Object>> states = latestDocs(s, DS_STATE_CONTAINER, Filters.NS_NODE_POD,
                "kubernetes.pod.uid", "kubernetes.container.name");
        Map<String, Map<String, Object>> usage = indexBy(latestDocs(s, DS_CONTAINER, Filters.NS_NODE_POD,
                        "kubernetes.pod.uid", "kubernetes.container.name"),
                d -> str(d, "kubernetes.pod.uid") + "/" + str(d, "kubernetes.container.name"));

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : states) {
            String podUid = str(d, "kubernetes.pod.uid");
            String name = str(d, "kubernetes.container.name");
            Map<String, Object> u = usage.getOrDefault(podUid + "/" + name, Map.of());

            Double cpuCores = nanoToCores(num(u, "kubernetes.container.cpu.usage.nanocores"));
            Double memBytes = num(u, "kubernetes.container.memory.workingset.bytes");
            Double cpuLimit = num(d, "kubernetes.container.cpu.limit.cores");
            Double memLimit = num(d, "kubernetes.container.memory.limit.bytes");
            Double cpuPct = pct(cpuCores, cpuLimit);
            Double memPct = pct(memBytes, memLimit);

            String phase = str(d, "kubernetes.container.status.phase");
            String reason = str(d, "kubernetes.container.status.reason");
            Boolean ready = bool(d, "kubernetes.container.status.ready");
            Instant started = instant(u, "kubernetes.container.start_time");

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", name);
            r.put("image", firstNonNull(str(d, "container.image.name"), str(d, "kubernetes.container.image")));
            r.put("state", reason != null && !"running".equalsIgnoreCase(phase)
                    ? capitalize(phase) + " (" + reason + ")" : capitalize(phase));
            r.put("ready", Boolean.TRUE.equals(ready) ? "1/1" : "0/1");
            r.put("restarts", toLong(num(d, "kubernetes.container.status.restarts")));
            r.put("cpuUsage", withPct(mCores(cpuCores), cpuPct));
            r.put("memUsage", withPct(mem(memBytes), memPct));
            // context
            r.put("podName", str(d, "kubernetes.pod.name"));
            r.put("podUid", podUid);
            r.put("namespace", str(d, "kubernetes.namespace"));
            r.put("node", str(d, "kubernetes.node.name"));
            r.put("containerId", str(d, "kubernetes.container.id"));
            r.put("phase", phase);
            r.put("readyBool", ready);
            r.put("lastTerminatedReason", str(d, "kubernetes.container.status.last_terminated_reason"));
            r.put("age", age(started, s.end()));
            r.put("startTime", started == null ? null : started.toString());
            // raw values
            r.put("cpuUsageCores", round3(cpuCores));
            r.put("memoryUsageBytes", toLong(memBytes));
            r.put("cpuRequestCores", num(d, "kubernetes.container.cpu.request.cores"));
            r.put("cpuLimitCores", cpuLimit);
            r.put("memoryRequestBytes", toLong(num(d, "kubernetes.container.memory.request.bytes")));
            r.put("memoryLimitBytes", toLong(memLimit));
            r.put("cpuPctOfLimit", cpuPct);
            r.put("memPctOfLimit", memPct);
            rows.add(r);
        }
        rows.sort(byKeys("namespace", "podName", "name"));
        return rows;
    }

    // =================================================================== pods

    private List<Map<String, Object>> podRows(Scope s) throws IOException {
        List<Map<String, Object>> states = latestDocs(s, DS_STATE_POD, Filters.NS_NODE_POD, "kubernetes.pod.uid");
        Map<String, Map<String, Object>> usage = indexBy(latestDocs(s, DS_POD, Filters.NS_NODE_POD, "kubernetes.pod.uid"),
                d -> str(d, "kubernetes.pod.uid"));
        Map<String, List<Map<String, Object>>> containersByPod = containerRows(s).stream()
                .collect(Collectors.groupingBy(c -> String.valueOf(c.get("podUid"))));
        Map<String, String> rsToDeployment = new HashMap<>();
        for (Map<String, Object> rs : latestDocs(s, DS_STATE_REPLICASET, Filters.NS,
                "kubernetes.namespace", "kubernetes.replicaset.name")) {
            String dep = str(rs, "kubernetes.deployment.name");
            if (dep != null) rsToDeployment.put(str(rs, "kubernetes.namespace") + "/" + str(rs, "kubernetes.replicaset.name"), dep);
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : states) {
            String uid = str(d, "kubernetes.pod.uid");
            String ns = str(d, "kubernetes.namespace");
            Map<String, Object> u = usage.getOrDefault(uid, Map.of());
            List<Map<String, Object>> containers = containersByPod.getOrDefault(uid, List.of());

            long readyCount = containers.stream().filter(c -> Boolean.TRUE.equals(c.get("readyBool"))).count();
            long restarts = containers.stream().mapToLong(c -> c.get("restarts") == null ? 0 : ((Number) c.get("restarts")).longValue()).sum();
            Double cpuCores = nanoToCores(num(u, "kubernetes.pod.cpu.usage.nanocores"));
            Double memBytes = num(u, "kubernetes.pod.memory.working_set.bytes");
            Instant started = instant(u, "kubernetes.pod.start_time");
            String[] owner = owner(d, ns, rsToDeployment);

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", str(d, "kubernetes.pod.name"));
            r.put("ns", ns);                                   // node-details table uses "ns"
            r.put("namespace", ns);
            r.put("status", capitalize(str(d, "kubernetes.pod.status.phase")));
            r.put("ready", containers.isEmpty() ? null : readyCount + "/" + containers.size());
            r.put("restarts", containers.isEmpty() ? null : restarts);
            r.put("cpu", mCores(cpuCores));
            r.put("mem", mem(memBytes));
            r.put("age", age(started, s.end()));
            r.put("node", str(d, "kubernetes.node.name"));
            r.put("ip", str(d, "kubernetes.pod.ip"));
            // context
            r.put("uid", uid);
            r.put("hostIp", str(d, "kubernetes.pod.host_ip"));
            r.put("statusReason", str(d, "kubernetes.pod.status.reason"));
            r.put("podReady", bool(d, "kubernetes.pod.status.ready"));
            r.put("workloadType", owner[0]);
            r.put("workload", owner[1]);
            r.put("qosClass", null);
            r.put("labels", map(d, "kubernetes.labels"));
            r.put("startTime", started == null ? null : started.toString());
            // raw values
            r.put("cpuCores", round3(cpuCores));
            r.put("memoryBytes", toLong(memBytes));
            r.put("containerCount", containers.size());
            r.put("readyContainers", readyCount);
            r.put("restartCount", restarts);
            r.put("oomKilledContainers", containers.stream()
                    .filter(c -> "OOMKilled".equalsIgnoreCase(String.valueOf(c.get("lastTerminatedReason")))).count());
            rows.add(r);
        }
        rows.sort(byKeys("namespace", "name"));
        return rows;
    }

    /** [type, name] of the controller that owns the pod. A ReplicaSet owned by a Deployment is shown as the Deployment. */
    private static String[] owner(Map<String, Object> d, String ns, Map<String, String> rsToDeployment) {
        String dep = str(d, "kubernetes.deployment.name");
        if (dep != null) return new String[]{"Deployment", dep};
        String rs = str(d, "kubernetes.replicaset.name");
        if (rs != null) {
            String viaRs = rsToDeployment.get(ns + "/" + rs);
            return viaRs != null ? new String[]{"Deployment", viaRs} : new String[]{"ReplicaSet", rs};
        }
        String ds = str(d, "kubernetes.daemonset.name");
        if (ds != null) return new String[]{"DaemonSet", ds};
        String sts = str(d, "kubernetes.statefulset.name");
        if (sts != null) return new String[]{"StatefulSet", sts};
        String job = str(d, "kubernetes.job.name");
        if (job != null) return new String[]{"Job", job};
        return new String[]{null, null};
    }

    // =================================================================== nodes

    private List<Map<String, Object>> nodeRows(Scope s) throws IOException {
        Scope cluster = s.withoutNamespace();
        List<Map<String, Object>> states = latestDocs(cluster, DS_STATE_NODE, Filters.NODE, "kubernetes.node.name");
        Map<String, Map<String, Object>> usage = indexBy(latestDocs(cluster, DS_NODE, Filters.NODE, "kubernetes.node.name"),
                d -> str(d, "kubernetes.node.name"));
        List<Map<String, Object>> pods = podRows(cluster);
        List<Map<String, Object>> containers = containerRows(cluster);

        Map<String, Long> activePodsByNode = pods.stream()
                .filter(p -> isActivePod(p.get("status")))
                .collect(Collectors.groupingBy(p -> String.valueOf(p.get("node")), Collectors.counting()));
        Map<String, double[]> requestsByNode = new HashMap<>();   // [cpu cores, memory bytes]
        for (Map<String, Object> c : containers) {
            if (!"running".equalsIgnoreCase(String.valueOf(c.get("phase")))) continue;
            double[] acc = requestsByNode.computeIfAbsent(String.valueOf(c.get("node")), k -> new double[2]);
            acc[0] += c.get("cpuRequestCores") == null ? 0 : ((Number) c.get("cpuRequestCores")).doubleValue();
            acc[1] += c.get("memoryRequestBytes") == null ? 0 : ((Number) c.get("memoryRequestBytes")).doubleValue();
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : states) {
            String name = str(d, "kubernetes.node.name");
            Map<String, Object> u = usage.getOrDefault(name, Map.of());
            Map<String, Object> labels = nodeLabels(d);

            Boolean ready = bool(d, "kubernetes.node.status.ready");
            boolean memPressure = Boolean.TRUE.equals(bool(d, "kubernetes.node.status.memory_pressure"));
            boolean diskPressure = Boolean.TRUE.equals(bool(d, "kubernetes.node.status.disk_pressure"));
            boolean pidPressure = Boolean.TRUE.equals(bool(d, "kubernetes.node.status.pid_pressure"));

            Double cpuAlloc = num(d, "kubernetes.node.cpu.allocatable.cores");
            Double memAlloc = num(d, "kubernetes.node.memory.allocatable.bytes");
            Double cpuUsed = nanoToCores(num(u, "kubernetes.node.cpu.usage.nanocores"));
            Double memUsed = num(u, "kubernetes.node.memory.workingset.bytes");
            Double fsUsed = num(u, "kubernetes.node.fs.used.bytes");
            Double fsCap = num(u, "kubernetes.node.fs.capacity.bytes");
            double[] req = requestsByNode.getOrDefault(name, new double[2]);
            Instant started = instant(u, "kubernetes.node.start_time");

            String status = !Boolean.TRUE.equals(ready) ? "NotReady"
                    : (memPressure || diskPressure || pidPressure) ? "Warning" : "Ready";
            String condition = !Boolean.TRUE.equals(ready) ? "NotReady"
                    : memPressure ? "MemoryPressure" : diskPressure ? "DiskPressure" : pidPressure ? "PIDPressure" : "Ready";

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", name);
            r.put("status", status);
            r.put("role", roles(labels));
            r.put("version", str(d, "kubernetes.node.kubelet.version"));
            r.put("podsUsed", activePodsByNode.getOrDefault(name, 0L));
            r.put("podsTotal", toLong(num(d, "kubernetes.node.pod.allocatable.total")));
            r.put("cpuUsage", pct(cpuUsed, cpuAlloc));
            r.put("memoryUsage", pct(memUsed, memAlloc));
            r.put("cpuRequests", pct(req[0], cpuAlloc));
            r.put("memoryRequests", pct(req[1], memAlloc));
            r.put("condition", condition);
            // context
            r.put("os", str(labels, "kubernetes_io/os"));
            r.put("arch", str(labels, "kubernetes_io/arch"));
            r.put("unschedulable", bool(d, "kubernetes.node.status.unschedulable"));
            r.put("diskUsage", pct(fsUsed, fsCap));
            r.put("age", age(started, s.end()));
            r.put("labels", labels);
            // raw values
            r.put("cpuUsedCores", round3(cpuUsed));
            r.put("cpuAllocatableCores", cpuAlloc);
            r.put("cpuCapacityCores", num(d, "kubernetes.node.cpu.capacity.cores"));
            r.put("cpuRequestedCores", round3(req[0]));
            r.put("memoryUsedBytes", toLong(memUsed));
            r.put("memoryAllocatableBytes", toLong(memAlloc));
            r.put("memoryCapacityBytes", toLong(num(d, "kubernetes.node.memory.capacity.bytes")));
            r.put("memoryRequestedBytes", (long) req[1]);
            r.put("fsUsedBytes", toLong(fsUsed));
            r.put("fsCapacityBytes", toLong(fsCap));
            rows.add(r);
        }
        rows.sort(byKeys("name"));
        return rows;
    }

    private Map<String, Object> nodeSummary(List<Map<String, Object>> nodes, List<Map<String, Object>> pods) {
        int total = nodes.size();
        long healthy = nodes.stream().filter(n -> "Ready".equals(n.get("status"))).count();
        long running = pods.stream().filter(p -> "Running".equals(p.get("status"))).count();
        long pending = pods.stream().filter(p -> "Pending".equals(p.get("status"))).count();
        long failed = pods.stream().filter(p -> "Failed".equals(p.get("status"))).count();
        long active = pods.stream().filter(p -> isActivePod(p.get("status"))).count();
        double podCap = sum(nodes, "podsTotal");
        double cpuUsed = sum(nodes, "cpuUsedCores"), cpuAlloc = sum(nodes, "cpuAllocatableCores");
        double memUsed = sum(nodes, "memoryUsedBytes"), memAlloc = sum(nodes, "memoryAllocatableBytes");
        double gib = 1024d * 1024d * 1024d;

        return mapOf(
                "totalNodes", total,
                "healthyNodes", healthy,
                "healthyNodesPct", pct((double) healthy, (double) total),
                "nodesWithIssues", total - healthy,
                "nodesWithIssuesPct", pct((double) (total - healthy), (double) total),
                "totalPods", pods.size(),
                "podsRunning", running,
                "podsPending", pending,
                "podsFailed", failed,
                "podCapacity", (long) podCap,
                "podCapacityUtilizedPct", pct((double) active, podCap),
                "cpuUsagePct", pct(cpuUsed, cpuAlloc),
                "cpuUsageUsed", round1(cpuUsed),
                "cpuUsageTotal", round1(cpuAlloc),
                "memoryUsagePct", pct(memUsed, memAlloc),
                "memoryUsageUsedGiB", round1(memUsed / gib),
                "memoryUsageTotalGiB", round1(memAlloc / gib));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> nodeLabels(Map<String, Object> stateNode) {
        Map<String, Object> l = map(stateNode, "kubernetes.labels");
        return l.isEmpty() ? map(stateNode, "kubernetes.node.labels") : l;
    }

    /** node-role_kubernetes_io/worker -> "worker"; several roles are joined with ", ". */
    private static String roles(Map<String, Object> labels) {
        String r = labels.keySet().stream()
                .filter(k -> k.startsWith("node-role_kubernetes_io/"))
                .map(k -> k.substring("node-role_kubernetes_io/".length()))
                .sorted()
                .collect(Collectors.joining(", "));
        return r.isEmpty() ? null : r;
    }

    // =================================================================== namespaces

    private List<Map<String, Object>> namespaceRows(Scope s) throws IOException {
        List<Map<String, Object>> namespaces = latestDocs(s, DS_STATE_NAMESPACE, Filters.NS, "kubernetes.namespace");
        Map<String, List<Map<String, Object>>> podsByNs = groupBy(podRows(s), "namespace");
        Map<String, List<Map<String, Object>>> pvcsByNs = groupBy(pvcRows(s), "namespace");
        Map<String, List<Map<String, Object>>> servicesByNs = groupBy(serviceRows(s), "namespace");
        Map<String, Long> deploymentsByNs = latestDocs(s, DS_STATE_DEPLOYMENT, Filters.NS,
                "kubernetes.namespace", "kubernetes.deployment.name").stream()
                .collect(Collectors.groupingBy(d -> String.valueOf(str(d, "kubernetes.namespace")), Collectors.counting()));

        // Cluster totals are the denominator for the namespace CPU / memory percentages.
        double clusterCpu = 0, clusterMem = 0;
        for (Map<String, Object> n : latestDocs(s.withoutNamespace(), DS_STATE_NODE, Filters.NODE, "kubernetes.node.name")) {
            clusterCpu += Optional.ofNullable(num(n, "kubernetes.node.cpu.allocatable.cores")).orElse(0d);
            clusterMem += Optional.ofNullable(num(n, "kubernetes.node.memory.allocatable.bytes")).orElse(0d);
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : namespaces) {
            String ns = str(d, "kubernetes.namespace");
            List<Map<String, Object>> pods = podsByNs.getOrDefault(ns, List.of());
            List<Map<String, Object>> pvcs = pvcsByNs.getOrDefault(ns, List.of());

            long running = pods.stream().filter(p -> "Running".equals(p.get("status"))).count();
            long unhealthy = pods.stream().filter(p -> !"Running".equals(p.get("status")) && !"Succeeded".equals(p.get("status"))).count();
            long restarts = (long) sum(pods, "restartCount");
            long oom = (long) sum(pods, "oomKilledContainers");
            double cpuCores = sum(pods, "cpuCores");
            double memBytes = sum(pods, "memoryBytes");
            boolean anyPvcUsage = pvcs.stream().anyMatch(p -> p.get("usedBytes") != null);
            Double storagePct = anyPvcUsage ? pct(sum(pvcs, "usedBytes"),
                    pvcs.stream().filter(p -> p.get("usedBytes") != null).mapToDouble(p -> numOr0(p.get("capacityBytes"))).sum()) : null;
            boolean terminating = Boolean.TRUE.equals(bool(d, "kubernetes.state_namespace.status.terminating"));
            Instant created = instant(d, "kubernetes.state_namespace.created.sec");

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", ns);
            r.put("cluster", s.hostName());
            r.put("status", (unhealthy > 0 || oom > 0 || terminating) ? "Warning" : "Healthy");
            r.put("podsUsed", running);
            r.put("podsTotal", pods.size());
            r.put("deployments", deploymentsByNs.getOrDefault(ns, 0L));
            r.put("services", servicesByNs.getOrDefault(ns, List.of()).size());
            r.put("cpu", pct(cpuCores, clusterCpu));
            r.put("memory", pct(memBytes, clusterMem));
            r.put("storage", storagePct);
            r.put("restarts", metric(restarts, restarts >= 10 ? "high" : restarts > 0 ? "med" : ""));
            r.put("unhealthyPods", metric(unhealthy, unhealthy > 0 ? "high" : ""));
            r.put("cpuThrottling", metric(null, ""));
            r.put("oomKills", metric(oom, oom > 0 ? "high" : ""));
            r.put("alerts", null);
            r.put("alertLevel", "none");
            // context
            r.put("phase", terminating ? "Terminating" : "Active");
            r.put("age", age(created, s.end()));
            r.put("createdAt", created == null ? null : created.toString());
            r.put("pvcs", pvcs.size());
            // raw values
            r.put("cpuCores", round3(cpuCores));
            r.put("memoryBytes", (long) memBytes);
            r.put("storageUsedBytes", anyPvcUsage ? (long) sum(pvcs, "usedBytes") : null);
            r.put("storageRequestedBytes", (long) sum(pvcs, "requestedBytes"));
            rows.add(r);
        }
        rows.sort(byKeys("name"));
        return rows;
    }

    private static Map<String, Object> metric(Long value, String sev) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("value", value);
        m.put("sev", sev);
        return m;
    }

    // =================================================================== services

    private List<Map<String, Object>> serviceRows(Scope s) throws IOException {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map<String, Object> d : latestDocs(s, DS_STATE_SERVICE, Filters.NS,
                "kubernetes.namespace", "kubernetes.service.name")) {
            Instant created = instant(d, "kubernetes.service.created");
            String external = firstNonNull(str(d, "kubernetes.service.external_ip"),
                    str(d, "kubernetes.service.load_balancer_ip"), str(d, "kubernetes.service.external_name"));

            Map<String, Object> r = new LinkedHashMap<>();
            r.put("name", str(d, "kubernetes.service.name"));
            r.put("namespace", str(d, "kubernetes.namespace"));
            r.put("type", str(d, "kubernetes.service.type"));
            r.put("clusterIp", str(d, "kubernetes.service.cluster_ip"));
            r.put("externalIp", external == null ? "-" : external);
            r.put("ports", null);
            r.put("age", age(created, s.end()));
            r.put("selectors", map(d, "kubernetes.selectors"));
            r.put("labels", map(d, "kubernetes.labels"));
            r.put("createdAt", created == null ? null : created.toString());
            rows.add(r);
        }
        rows.sort(byKeys("namespace", "name"));
        return rows;
    }

    // =================================================================== query core

    /**
     * Latest _source per unique combination of keyFields in one dataset.
     * Built as nested terms aggregations with a top_hits(size 1, newest first) at the bottom.
     */
    private List<Map<String, Object>> latestDocs(Scope s, String dataset, Filters f, String... keyFields) throws IOException {
        Aggregation agg = Aggregation.of(a -> a.topHits(th -> th
                .size(1)
                .sort(so -> so.field(fs -> fs.field("@timestamp").order(SortOrder.Desc)))));
        for (int i = keyFields.length - 1; i >= 0; i--) {
            final String field = keyFields[i];
            final Aggregation child = agg;
            final String childName = (i == keyFields.length - 1) ? "doc" : "k" + (i + 1);
            agg = Aggregation.of(a -> a.terms(t -> t.field(field).size(MAX_TERMS)).aggregations(childName, child));
        }
        final Aggregation root = agg;

        SearchRequest req = SearchRequest.of(r -> r.index(index)
                .size(0)
                .query(query(s, dataset, f))
                .aggregations("k0", root));
        SearchResponse<Void> resp = client.search(req, Void.class);

        List<Map<String, Object>> out = new ArrayList<>();
        collect(resp.aggregations().get("k0"), 0, keyFields.length, out);
        return out;
    }

    @SuppressWarnings("unchecked")
    private static void collect(Aggregate agg, int depth, int levels, List<Map<String, Object>> out) {
        if (agg == null) return;
        if (depth == levels) {
            if (!agg.isTopHits()) return;
            List<Hit<JsonData>> hits = agg.topHits().hits().hits();
            if (!hits.isEmpty() && hits.get(0).source() != null) {
                out.add(hits.get(0).source().to(Map.class));
            }
            return;
        }
        if (!agg.isSterms()) return;   // unmapped field (dataset not collected) -> no rows
        String childName = (depth + 1 == levels) ? "doc" : "k" + (depth + 1);
        for (StringTermsBucket b : agg.sterms().buckets().array()) {
            collect(b.aggregations().get(childName), depth + 1, levels, out);
        }
    }

    private Query query(Scope s, String dataset, Filters f) {
        return Query.of(q -> q.bool(b -> {
            b.filter(x -> x.term(t -> t.field(clusterField).value(s.hostName())));
            b.filter(x -> x.term(t -> t.field("data_stream.dataset").value(dataset)));
            b.filter(timerangeFilter(s.start(), s.end()));
            if (f.namespace() && s.namespace() != null) {
                b.filter(x -> x.term(t -> t.field("kubernetes.namespace").value(s.namespace())));
            }
            if (f.node() && s.nodeName() != null) {
                b.filter(x -> x.term(t -> t.field("kubernetes.node.name").value(s.nodeName())));
            }
            if (f.pod() && s.podName() != null) {
                b.filter(x -> x.term(t -> t.field("kubernetes.pod.name").value(s.podName())));
            }
            return b;
        }));
    }

    // =================================================================== small helpers

    private static Map<String, Object> table(Scope s, List<Map<String, Object>> rows, Map<String, Object> missing) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("rows", rows);
        out.put("total", rows.size());
        out.put("missingFields", missing);
        out.put("window", Map.of("st", s.start().toString(), "et", s.end().toString()));
        return out;
    }

    private static ServiceResponse ok(Object data) {
        ServiceResponse r = new ServiceResponse();
        r.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        r.setServiceResponse(data);
        return r;
    }

    private static Map<String, Map<String, Object>> indexBy(List<Map<String, Object>> docs,
                                                          java.util.function.Function<Map<String, Object>, String> key) {
        Map<String, Map<String, Object>> m = new HashMap<>();
        for (Map<String, Object> d : docs) {
            String k = key.apply(d);
            if (k != null) m.put(k, d);
        }
        return m;
    }

    private static Map<String, List<Map<String, Object>>> groupBy(List<Map<String, Object>> rows, String field) {
        return rows.stream().collect(Collectors.groupingBy(r -> String.valueOf(r.get(field))));
    }

    private static Comparator<Map<String, Object>> byKeys(String... keys) {
        Comparator<Map<String, Object>> c = Comparator.comparing(m -> String.valueOf(m.get(keys[0])));
        for (int i = 1; i < keys.length; i++) {
            final String k = keys[i];
            c = c.thenComparing(m -> String.valueOf(m.get(k)));
        }
        return c;
    }

    private static boolean isActivePod(Object status) {
        return !"Succeeded".equals(status) && !"Failed".equals(status);
    }

    private static double sum(List<Map<String, Object>> rows, String field) {
        return rows.stream().mapToDouble(r -> numOr0(r.get(field))).sum();
    }

    private static double numOr0(Object v) {
        return v instanceof Number n ? n.doubleValue() : 0;
    }

    private static Double nanoToCores(Double nano) {
        return nano == null ? null : nano / 1e9;
    }

    private static Long toLong(Double v) {
        return v == null ? null : v.longValue();
    }

    @SafeVarargs
    private static <T> T firstNonNull(T... values) {
        for (T v : values) if (v != null) return v;
        return null;
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    private static String trimToNull(String s) {
        return blank(s) ? null : s.trim();
    }

    /** Insertion-ordered map that allows null values (Map.of does not). */
    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }
}
