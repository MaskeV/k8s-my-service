package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.K8sCountService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.List;

/**
 * Count / summary cards of the Kubernetes pages. Same request body as /api/k8s/table.
 */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/count")
@RequiredArgsConstructor
public class K8sCountController {

    private final K8sCountService countService;

    /** Cluster overview tiles. */
    @PostMapping("/cluster")
    public ResponseEntity<ServiceResponse> cluster(@RequestBody CountRequest r) throws IOException {
        return ok(countService.getClusterCounts(r.getHostName(), r.getSt(), r.getEt()));
    }

    /** Nodes page cards, node health and node conditions. */
    @PostMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestBody CountRequest r) throws IOException {
        return ok(countService.getNodesCounts(r.getHostName(), r.getSt(), r.getEt()));
    }

    /** Node details KPI cards (hostName = node name). */
    @PostMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestBody CountRequest r) throws IOException {
        return ok(countService.getNodeCounts(r.getHostName(), r.getSt(), r.getEt()));
    }

    /** Namespaces page stat tiles. */
    @PostMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestBody CountRequest r) throws IOException {
        return ok(countService.getNamespacesCounts(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces()));
    }

    /** Namespace details stat cards (namespaces = [one namespace]). */
    @PostMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestBody CountRequest r) throws IOException {
        return ok(countService.getNamespaceCounts(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces()));
    }

    /** Workloads page cards, type tabs, status and per-namespace counts. */
    @PostMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestBody CountRequest r) throws IOException {
        return ok(countService.getWorkloadsCounts(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces()));
    }

    /** Workload details KPI cards (namespaces = [namespace], kind, name). */
    @PostMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestBody CountRequest r) throws IOException {
        if (r.getKind() == null || r.getName() == null) {
            return error("kind and name are required");
        }
        return ok(countService.getWorkloadCounts(r.getHostName(), r.getSt(), r.getEt(),
                r.getNamespaces(), r.getKind(), r.getName()));
    }

    /** Pod details summary (namespaces = [namespace], pods = [pod]). */
    @PostMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestBody CountRequest r) throws IOException {
        if (r.getPods() == null || r.getPods().isEmpty()) {
            return error("pods is required");
        }
        return ok(countService.getPodCounts(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces(), r.getPods()));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }

    private ResponseEntity<ServiceResponse> error(String message) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_FAIL);
        response.setServiceResponse(message);
        return ResponseEntity.badRequest().body(response);
    }

    @Data
    public static class CountRequest {
        private String hostName;          // node name (same as host name for now)
        private String st;
        private String et;
        private List<String> namespaces;
        private List<String> pods;
        private String kind;              // workload only: Deployment, DaemonSet, StatefulSet, ReplicaSet, Job, CronJob
        private String name;              // workload only
    }
}
