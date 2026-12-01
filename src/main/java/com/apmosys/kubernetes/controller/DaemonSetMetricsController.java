package com.apmosys.kubernetes.controller;

import java.io.IOException;
import java.util.List;


import com.apmosys.kubernetes.service.DaemonSetMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;



import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/daemonset")
@RequiredArgsConstructor
public class DaemonSetMetricsController {

    private final DaemonSetMetricsService daemonSetsMetricsService;

    @PostMapping("/replicasDesired")
    public ResponseEntity<ServiceResponse> getDaemonSets(@RequestBody DaemonSetsMetricsRequest request) throws IOException {
         return ResponseEntity.ok(daemonSetsMetricsService.getKubernetesDaemonSetDesired(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDaemonSetNames()));

    }

    @PostMapping("/replicasAvailable")
    public ResponseEntity<ServiceResponse> getDaemonSetsAvailable(@RequestBody DaemonSetsMetricsRequest request) throws IOException {

       return ResponseEntity.ok(daemonSetsMetricsService.getKubernetesDaemonSetsAvailable(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDaemonSetNames()));
    }

    @PostMapping("/replicasUnavailable")
    public ResponseEntity<ServiceResponse> getDaemonSetsUnavailable(@RequestBody DaemonSetsMetricsRequest request) throws IOException {

      return ResponseEntity.ok(daemonSetsMetricsService.getKubernetesDaemonSetsUnavailable(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDaemonSetNames()));
    }

    @PostMapping("/replicasReady")
    public ResponseEntity<ServiceResponse> getDaemonSetsReady(@RequestBody DaemonSetsMetricsRequest request) throws IOException {

     return ResponseEntity.ok(daemonSetsMetricsService.getKubernetesDaemonSetsReady(
             request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDaemonSetNames()));

    }

    @PostMapping("/replicasSummary")
    public ResponseEntity<ServiceResponse> getDaemonSetsReplicaSummary(@RequestBody DaemonSetsMetricsRequest request) throws IOException {
    return ResponseEntity.ok(daemonSetsMetricsService.getDaemonSetReplicaSummary(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDaemonSetNames()));

    }

    @GetMapping("/uniqueList")
    public ResponseEntity<ServiceResponse> getUniqueDaemonSets(
            @RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) throws IOException {
        return ResponseEntity.ok(daemonSetsMetricsService.getUniqueDaemonSetNames(hostName, st, et));
    }

    @Data
    public static class DaemonSetsMetricsRequest {
        private String hostName;
        private String st;
        private String et;
        private List<String> namespaces;
        private List<String> daemonSetNames;
    }

}

