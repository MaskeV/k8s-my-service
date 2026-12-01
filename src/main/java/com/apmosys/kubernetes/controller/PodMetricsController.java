package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.PodMetricsService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.List;
import java.util.Map;

@RestController
@RequiredArgsConstructor
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/pod-metrics")
public class PodMetricsController {


    private final PodMetricsService podMetricsService;

    @GetMapping("/unique")
    public ResponseEntity<ServiceResponse> getUniquePods(@RequestParam("hostName") String hostName, @RequestParam("st") String startTimeStr, @RequestParam("et") String endTimeStr) throws IOException {
           return ResponseEntity.ok(podMetricsService.getUniquePods(hostName, startTimeStr, endTimeStr));
    }

    @PostMapping("/status")
    public ResponseEntity<ServiceResponse> getPodStatusMetricsGet(@RequestBody PodMetricsRequest request) throws IOException {
            return ResponseEntity.ok( podMetricsService.getPodStatus(request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(), request.getPodNames()));
    }


    @PostMapping("/cpu")
    public ResponseEntity<ServiceResponse> getPodCpuMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodCpuUsage(
                    request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }

    @PostMapping("/memory")
    public ResponseEntity<ServiceResponse> getPodMemoryMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodMemoryUsage(
                request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }

    @PostMapping("/cpu-limit")
    public ResponseEntity<ServiceResponse> getPodCpuLimitMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodCpuLimitUsage(
                request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }


    @PostMapping("/memory-limit")
    public ResponseEntity<ServiceResponse> getPodMemoryLimitMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodMemoryLimitUsage(
                request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }

    @PostMapping("/network-tx")
    public ResponseEntity<ServiceResponse> getPodNetworkTxMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodNetworkTxBytes(
                request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }
    @PostMapping("/network-rx")
    public ResponseEntity<ServiceResponse> getPodNetworkRxMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodNetworkRxBytes(
                request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }

    @PostMapping("/memory-working-set-limit")
    public ResponseEntity<ServiceResponse> getPodMemoryWorkingSetLimitMetrics(@RequestBody PodMetricsRequest request) throws IOException {
        return ResponseEntity.ok(podMetricsService.getPodWorkingSetMemoryLimitUsage(
                request.getHostName(), request.getSt(), request.getEt(), request.getResolution(), request.getNamespaces(), request.getPodNames()));
    }



    @Data
    public static class PodMetricsRequest {
        private String hostName;
        private String st;
        private String et;
        private String resolution;
        private List<String> namespaces;
        private List<String> podNames;
    }





}
