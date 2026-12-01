package com.apmosys.kubernetes.controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import com.apmosys.kubernetes.service.VolumeService;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
@CrossOrigin(origins = "*")
@RequestMapping("/api/k8s/volumes")
@RequiredArgsConstructor
public class VolumeController {

    private final VolumeService volumeService;
    private Logger logger = LoggerFactory.getLogger(VolumeController.class);

    @PostMapping("/usage")
    public ResponseEntity<ServiceResponse> getVolumeUsagePerPod(@RequestBody VolumeMetricsRequest request) throws IOException {
            return ResponseEntity.ok( volumeService.getVolumeUsagePerPod(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(),
                    request.getPodNames(), request.getVolumeNames()));
    }

    @PostMapping("/file-inodes")
    public ResponseEntity<ServiceResponse> getVolumeInodesMetrics(@RequestBody VolumeMetricsRequest request) throws IOException {
            return ResponseEntity.ok(volumeService.getVolumeInodesMetrics(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(),
                    request.getPodNames(), request.getVolumeNames()));

    }

    @PostMapping("/fs-info")
    public ResponseEntity<ServiceResponse> getVolumeFsInfo(@RequestBody VolumeMetricsRequest request) throws IOException {
            return ResponseEntity.ok(volumeService.getVolumeFsInfo(
                    request.getHostName(), request.getSt(), request.getEt(), request.getNamespaces(),
                    request.getPodNames(), request.getVolumeNames()));
    }

    @GetMapping("/unique")
    public ResponseEntity<ServiceResponse> getUniqueVolumes(
            @RequestParam("hostName") String hostName, @RequestParam("st") String st, @RequestParam("et") String et) throws IOException {
            return ResponseEntity.ok(volumeService.getUniqueVolumes(hostName, st, et));
    }

    @lombok.Data
    public static class VolumeMetricsRequest {
        private String hostName;
        private String st;
        private String et;
        private List<String> namespaces;
        private List<String> podNames;
        private List<String> volumeNames;
    }

}

