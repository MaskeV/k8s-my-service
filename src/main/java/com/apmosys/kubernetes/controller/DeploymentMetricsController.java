package com.apmosys.kubernetes.controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import com.apmosys.kubernetes.service.DeploymentMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;



import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/deployment")
@RequiredArgsConstructor
public class DeploymentMetricsController {

    private final DeploymentMetricsService deploymentsMetricsService;

    @PostMapping("/replicasDesired")
    public ResponseEntity<ServiceResponse> getDeploymentDesiredReplicas(@RequestBody DeploymentsMetricsRequest request) throws IOException {
       return ResponseEntity.ok(deploymentsMetricsService.getDeploymentDesiredReplicas(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDeploymentNames()));
    }

    @PostMapping("/replicasAvailable")
    public ResponseEntity<ServiceResponse> getDeploymentAvailableReplicas(@RequestBody DeploymentsMetricsRequest request) throws IOException {
       return ResponseEntity.ok(deploymentsMetricsService.getDeploymentAvailableReplicas(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDeploymentNames()));
    }

    @PostMapping("/replicasUnavailable")
    public ResponseEntity<ServiceResponse> getDeploymentUnavailableReplicas(@RequestBody DeploymentsMetricsRequest request) throws IOException {
          return ResponseEntity.ok(deploymentsMetricsService.getDeploymentUnavailableReplicas(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDeploymentNames()));
    }

    @PostMapping("/replicasUpdated")
    public ResponseEntity<ServiceResponse> getDeploymentUpdatedReplicas(@RequestBody DeploymentsMetricsRequest request) throws IOException {
        return  ResponseEntity.ok(deploymentsMetricsService.getDeploymentUpdatedReplicas(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDeploymentNames()));
    }

    @PostMapping("/replicasSummary")
    public ResponseEntity<ServiceResponse> getDeploymentReplicaSummary(@RequestBody DeploymentsMetricsRequest request) throws IOException {
    return ResponseEntity.ok(deploymentsMetricsService.getDeploymentReplicaSummary(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getDeploymentNames()));
    }

    @GetMapping("/uniqueList")
    public ResponseEntity<ServiceResponse> getUniqueDeploymentNames(
            @RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) throws IOException {
      return ResponseEntity.ok(deploymentsMetricsService.getUniqueDeploymentNames(hostName, st, et));

    }

    @Data
    public static class DeploymentsMetricsRequest {
        private String hostName;
        private String st;
        private String et;
        private List<String> namespaces;
        private List<String> deploymentNames;
    }

}
