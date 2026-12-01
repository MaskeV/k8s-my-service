package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ServiceMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.apache.coyote.Response;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.util.List;
import java.util.Map;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/service")
@RequiredArgsConstructor
public class ServiceMetricsController {

    private final ServiceMetricsService serviceMetricsService;

    @PostMapping("/servicesMetaData")
    public ResponseEntity<ServiceResponse> getKubernetesServices(@RequestBody ServiceMetricsRequest request) throws IOException {
        return ResponseEntity.ok(serviceMetricsService.getServiceMetadata(request.getHostName(),request.getSt(),request.getEt(),request.getNamespaces(),request.getServices()));
    }

    @PostMapping("/uniqueList")
    public ResponseEntity<ServiceResponse> getUniqueServices(@RequestBody ServiceMetricsRequest request) throws IOException {
        return ResponseEntity.ok(serviceMetricsService.getUniqueServiceNames(request.getHostName(),request.getSt(),request.getEt(),request.getNamespaces()));
    }

    @Data
    public static class ServiceMetricsRequest {
        private String hostName;
        private String st;
        private String et;
        private List<String> namespaces;
        private List<String> services;
    }

}
