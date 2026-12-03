package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.K8sTableService;
import com.apmosys.kubernetes.service.K8sTableService.Scope;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;

/**
 * Table APIs for the inner Kubernetes pages.
 *
 * Common params:
 *   hostName  required. Same as the existing APIs (host.name). On a single-node cluster it equals the node name.
 *   st, et    optional, yyyyMMddHHmm. Default: the last 10 minutes. Each table shows the latest state per object in this window.
 *   namespace optional filter.
 *   nodeName  optional filter on kubernetes.node.name (pods, containers, nodes).
 *   podName   optional filter on kubernetes.pod.name (pods, containers).
 *
 * Response (inside serviceResponse): { rows: [...], total, missingFields: {field: why}, window: {st, et} }
 */
@RestController
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/tables")
public class K8sTableController {

    private final K8sTableService service;

    /** Namespace details -> PVCs table. */
    @GetMapping("/pvcs")
    public ResponseEntity<ServiceResponse> pvcs(@RequestParam String hostName,
                                                @RequestParam(required = false) String st,
                                                @RequestParam(required = false) String et,
                                                @RequestParam(required = false) String namespace) throws IOException {
        return ServiceResponse.wrapResponse(service.getPvcs(service.scope(hostName, st, et, namespace, null, null)));
    }

    /** Persistent volumes (cluster scoped). */
    @GetMapping("/pvs")
    public ResponseEntity<ServiceResponse> pvs(@RequestParam String hostName,
                                               @RequestParam(required = false) String st,
                                               @RequestParam(required = false) String et) throws IOException {
        return ServiceResponse.wrapResponse(service.getPvs(service.scope(hostName, st, et, null, null, null)));
    }

    /** Pod details -> Containers table. Pass podName (and namespace) for one pod. */
    @GetMapping("/containers")
    public ResponseEntity<ServiceResponse> containers(@RequestParam String hostName,
                                                      @RequestParam(required = false) String st,
                                                      @RequestParam(required = false) String et,
                                                      @RequestParam(required = false) String namespace,
                                                      @RequestParam(required = false) String nodeName,
                                                      @RequestParam(required = false) String podName) throws IOException {
        return ServiceResponse.wrapResponse(service.getContainers(service.scope(hostName, st, et, namespace, nodeName, podName)));
    }

    /** Node details / workload details -> Pods table. */
    @GetMapping("/pods")
    public ResponseEntity<ServiceResponse> pods(@RequestParam String hostName,
                                                @RequestParam(required = false) String st,
                                                @RequestParam(required = false) String et,
                                                @RequestParam(required = false) String namespace,
                                                @RequestParam(required = false) String nodeName,
                                                @RequestParam(required = false) String podName) throws IOException {
        return ServiceResponse.wrapResponse(service.getPods(service.scope(hostName, st, et, namespace, nodeName, podName)));
    }

    /** Nodes page -> nodes table + summary cards. */
    @GetMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestParam String hostName,
                                                 @RequestParam(required = false) String st,
                                                 @RequestParam(required = false) String et,
                                                 @RequestParam(required = false) String nodeName) throws IOException {
        return ServiceResponse.wrapResponse(service.getNodes(service.scope(hostName, st, et, null, nodeName, null)));
    }

    /** Namespaces page -> namespaces table. */
    @GetMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestParam String hostName,
                                                      @RequestParam(required = false) String st,
                                                      @RequestParam(required = false) String et,
                                                      @RequestParam(required = false) String namespace) throws IOException {
        return ServiceResponse.wrapResponse(service.getNamespaces(service.scope(hostName, st, et, namespace, null, null)));
    }

    /** Namespace details / workload details -> Services table. */
    @GetMapping("/services")
    public ResponseEntity<ServiceResponse> services(@RequestParam String hostName,
                                                    @RequestParam(required = false) String st,
                                                    @RequestParam(required = false) String et,
                                                    @RequestParam(required = false) String namespace) throws IOException {
        return ServiceResponse.wrapResponse(service.getServices(service.scope(hostName, st, et, namespace, null, null)));
    }
}
