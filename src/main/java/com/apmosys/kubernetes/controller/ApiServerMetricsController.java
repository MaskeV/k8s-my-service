package com.apmosys.kubernetes.controller;


import java.io.IOException;

import com.apmosys.kubernetes.service.ApiServerMetricsService;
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
@RequestMapping("/api/k8s/apiserver")
@RequiredArgsConstructor
public class ApiServerMetricsController {

    private final ApiServerMetricsService apiServerMetricsService;

    public final String timezone = "Asia/Kolkata";

    @GetMapping("/request-rate")
    public ResponseEntity<ServiceResponse> getApiServerRequestRate(@RequestParam(value = "hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et, @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(apiServerMetricsService.getApiServerRequestRate(hostName, st, et, resolution));
    }

    @GetMapping("/watch-events-size")
    public ResponseEntity<ServiceResponse> getWatchEventsSize(@RequestParam(value = "hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et, @RequestParam(required = false) String resolution) throws IOException {
        return ResponseEntity.ok(apiServerMetricsService.getApiServerWatchEventSizes(hostName, st, et, resolution));
    }

    @GetMapping("/rawApiServerMetrics")
    public ResponseEntity<ServiceResponse> getRawApiServerMetrics(@RequestParam String hostName, @RequestParam String st, @RequestParam String et) throws IOException {
        return ResponseEntity.ok(apiServerMetricsService.getApiServerMetricsRaw(st, et, hostName));
    }

    @GetMapping("/etcd-object-count")
    public ResponseEntity<ServiceResponse> getEtcdObjectCount(@RequestParam String hostName,@RequestParam String st, @RequestParam String et) throws IOException {
        return  ResponseEntity.ok(apiServerMetricsService.getApiServerEtcdObjectCount(st, et, hostName));
    }

}

