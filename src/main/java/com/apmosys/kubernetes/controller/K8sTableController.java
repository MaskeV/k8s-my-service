package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.*;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.List;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/table")
@RequiredArgsConstructor
public class K8sTableController {

    private final PvcTableService pvcTableService;
    private final ContainerTableService containerTableService;
    private final PodTableService podTableService;
    private final NodeTableService nodeTableService;
    private final NamespaceTableService namespaceTableService;
    private final ServiceTableService serviceTableService;
    private final LogTableService logTableService;

    @PostMapping("/pvcs")
    public ResponseEntity<ServiceResponse> pvcs(@RequestBody TableRequest r) throws IOException {
        return ok(pvcTableService.getPvcs(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces()));
    }

    @PostMapping("/containers")
    public ResponseEntity<ServiceResponse> containers(@RequestBody TableRequest r) throws IOException {
        return ok(containerTableService.getContainers(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces(), r.getPods()));
    }

    @PostMapping("/pods")
    public ResponseEntity<ServiceResponse> pods(@RequestBody TableRequest r) throws IOException {
        return ok(podTableService.getPods(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces(), r.getPods()));
    }

    @PostMapping("/podVolumes")
    public ResponseEntity<ServiceResponse> podVolumes(@RequestBody TableRequest r) throws IOException {
        return ok(podTableService.getPodVolumes(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces(), r.getPods()));
    }

    @PostMapping("/nodes")
    public ResponseEntity<ServiceResponse> nodes(@RequestBody TableRequest r) throws IOException {
        return ok(nodeTableService.getNodes(r.getHostName(), r.getSt(), r.getEt()));
    }

    @PostMapping("/nodeConditions")
    public ResponseEntity<ServiceResponse> nodeConditions(@RequestBody TableRequest r) throws IOException {
        return ok(nodeTableService.getConditions(r.getHostName(), r.getSt(), r.getEt()));
    }

    @PostMapping("/namespaces")
    public ResponseEntity<ServiceResponse> namespaces(@RequestBody TableRequest r) throws IOException {
        return ok(namespaceTableService.getNamespaces(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces()));
    }

    @PostMapping("/services")
    public ResponseEntity<ServiceResponse> services(@RequestBody TableRequest r) throws IOException {
        return ok(serviceTableService.getServices(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces()));
    }

    @PostMapping("/logs")
    public ResponseEntity<ServiceResponse> logs(@RequestBody TableRequest r) throws IOException {
        return ok(logTableService.getLogs(r.getHostName(), r.getSt(), r.getEt(), r.getNamespaces(), r.getPods(), r.getSize()));
    }

    private ResponseEntity<ServiceResponse> ok(Object data) {
        ServiceResponse response = new ServiceResponse();
        response.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        response.setServiceResponse(data);
        return ResponseEntity.ok(response);
    }

    @Data
    public static class TableRequest {
        private String hostName;   // node name (same as host name for now)
        private String st;
        private String et;
        private List<String> namespaces;
        private List<String> pods;
        private Integer size;      // logs only
    }
}
