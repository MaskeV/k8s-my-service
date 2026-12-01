package com.apmosys.kubernetes.controller;

import java.io.IOException;
import java.util.List;

import com.apmosys.kubernetes.service.PVPVCMetricService;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.Data;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;


import lombok.RequiredArgsConstructor;

@RestController
@CrossOrigin("*")
@RequestMapping("/api/k8s/pvpvc")
@RequiredArgsConstructor
public class PVPVCMetricsController {

    private final PVPVCMetricService pvpvcMetricsService;

    @PostMapping("/volumesInformation")
    public ResponseEntity<ServiceResponse> getPersistentVolumeSummary(@RequestBody PVPVCMetricsRequest request) throws IOException {
        return ResponseEntity.ok(pvpvcMetricsService.getPersistentVolumeSummary(
                request.getHostName(), request.getSt(), request.getEt(), request.getPersistentVolumeNames(),
                request.getPersistentVolumeClaimNames()));
    }

    @PostMapping("/volumesClaimsInformation")
    public ResponseEntity<ServiceResponse> getPersistentVolumeClaimSummary(@RequestBody PVPVCMetricsRequest request) throws IOException {
        return ResponseEntity.ok(pvpvcMetricsService.getPersistentVolumeClaimSummary(
                request.getHostName(), request.getSt(), request.getEt(), request.getPersistentVolumeClaimNames(),
                request.getPersistentVolumeNames()));

    }

    @Data
    public static class PVPVCMetricsRequest {
        private String hostName;
        private String st;
        private String et;
        private List<String> persistentVolumeNames;
        private List<String> persistentVolumeClaimNames;
    }

}