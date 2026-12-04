package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.K8sCountService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

/**
 * Count / summary cards of the Kubernetes pages.
 *
 * Every call takes hostName, st, et (yyyyMMddHHmm), like the other GET APIs.
 * Detail pages add only what the page already has in its URL:
 *   node details      -> node
 *   namespace details -> namespace
 *   workload details  -> namespace, type, workload
 *   pod details       -> pod (+ namespace when known)
 */
@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/count")
@RequiredArgsConstructor
public class K8sCountController {

    private final K8sCountService countService;

    /** Cluster overview tiles. */
    @GetMapping("/cluster")
    public ResponseEntity<ServiceResponse> cluster(@RequestParam String hostName,
                                                   @RequestParam String st,
                                                   @RequestParam String et) throws IOException {
        return ok(countService.getClusterCounts(hostName, st, et));
    }

    /** Nodes page cards, node health and node conditions. */
    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String hostName,
                                                 @RequestParam String st,
                                                 @RequestParam String et) throws IOException {
        return ok(countService.getNodesCounts(hostName, st, et));
    }

    /** Node details KPI cards. */
    @GetMapping("/node")
    public ResponseEntity<ServiceResponse> node(@RequestParam String hostName,
                                                @RequestParam String node,
                                                @RequestParam String st,
                                                @RequestParam String et) throws IOException {
        // Single-node cluster: the node is the host. With more nodes, hostName picks the cluster
        // and node the node; TableHelper already filters on kubernetes.node.name.
        return ok(countService.getNodeCounts(node, st, et));
    }

    /** Namespaces page stat tiles. */
    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String hostName,
                                                      @RequestParam String st,
                                                      @RequestParam String et) throws IOException {
        return ok(countService.getNamespacesCounts(hostName, st, et));
    }

    /** Namespace details stat cards. */
    @GetMapping("/namespace")
    public ResponseEntity<ServiceResponse> namespace(@RequestParam String hostName,
                                                     @RequestParam String namespace,
                                                     @RequestParam String st,
                                                     @RequestParam String et) throws IOException {
        return ok(countService.getNamespaceCounts(hostName, st, et, namespace));
    }

    /** Workloads page cards, type tabs, status and per-namespace counts. */
    @GetMapping("/workloads")
    public ResponseEntity<ServiceResponse> workloads(@RequestParam String hostName,
                                                     @RequestParam String st,
                                                     @RequestParam String et) throws IOException {
        return ok(countService.getWorkloadsCounts(hostName, st, et));
    }

    /** Workload details KPI cards. type = Deployment | DaemonSet | StatefulSet | ReplicaSet | Job | CronJob. */
    @GetMapping("/workload")
    public ResponseEntity<ServiceResponse> workload(@RequestParam String hostName,
                                                    @RequestParam String namespace,
                                                    @RequestParam String type,
                                                    @RequestParam String workload,
                                                    @RequestParam String st,
                                                    @RequestParam String et) throws IOException {
        return ok(countService.getWorkloadCounts(hostName, st, et, namespace, type, workload));
    }

    /** Pod details summary. namespace is optional: links from node / workload details only pass the pod. */
    @GetMapping("/pod")
    public ResponseEntity<ServiceResponse> pod(@RequestParam String hostName,
                                               @RequestParam String pod,
                                               @RequestParam(required = false) String namespace,
                                               @RequestParam String st,
                                               @RequestParam String et) throws IOException {
        return ok(countService.getPodCounts(hostName, st, et, namespace, pod));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }
}
