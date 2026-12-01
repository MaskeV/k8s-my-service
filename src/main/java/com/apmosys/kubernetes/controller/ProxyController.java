package com.apmosys.kubernetes.controller;

import com.apmosys.kubernetes.service.ProxyService;
import com.apmosys.kubernetes.util.ServiceResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;


import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/proxy")
@RequiredArgsConstructor
public class ProxyController {

    private final ProxyService proxyService;

    @GetMapping("/network-latency")
    public ResponseEntity<ServiceResponse> getNetworkProgrammingLatency(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
            return ResponseEntity.ok(proxyService.getNetworkProgrammingLatency(hostName, startTimeStr, endTimeStr));

    }

    @GetMapping("/sync-rules-latency")
    public ResponseEntity<ServiceResponse> getSyncProxyRulesLatency(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
            return ResponseEntity.ok(proxyService.getSyncProxyRulesLatency(hostName, startTimeStr, endTimeStr));
    }

    @GetMapping("/cpu-usage")
    public ResponseEntity<ServiceResponse> getProxyCpuUsage(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        return ResponseEntity.ok(proxyService.getProxyCpuUsage(hostName, startTimeStr, endTimeStr));
    }

    @GetMapping("/avg-resident-memory")
    public ResponseEntity<ServiceResponse> getProxyMemoryUsage(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        return  ResponseEntity.ok(proxyService.getProxyMemoryUsage(hostName, startTimeStr, endTimeStr));

    }

    @GetMapping("/request-latency")
    public ResponseEntity<ServiceResponse> getProxyRequestLatency(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
            return ResponseEntity.ok(proxyService.getProxyRequestLatency(hostName, startTimeStr, endTimeStr));

    }

    @GetMapping("/process-metrics")
    public ResponseEntity<ServiceResponse> getProxyProcessMetrics(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
            return ResponseEntity.ok(proxyService.getProxyProcessMetrics(hostName, startTimeStr, endTimeStr));
    }

    @GetMapping("/requests-rate")
    public ResponseEntity<ServiceResponse> getRequestsCounterRate(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
        return ResponseEntity.ok(proxyService.getRequestsCounterRate(hostName, startTimeStr, endTimeStr));
    }

    @GetMapping("/client-error-rate")
    public ResponseEntity<ServiceResponse> getClientErrorResponsesRate(
            @RequestParam(name = "hostName") String hostName,
            @RequestParam(name = "st") String startTimeStr,
            @RequestParam(name = "et") String endTimeStr) {
            return ResponseEntity.ok(proxyService.getClientErrorResponsesRate(hostName, startTimeStr, endTimeStr));
    }
}