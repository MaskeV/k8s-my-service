package com.apmosys.kubernetes.controller;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import com.apmosys.kubernetes.service.LogService;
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
@RequestMapping("/api/k8s/logs")
@RequiredArgsConstructor
public class LogController {

    private final LogService logService;

    @GetMapping("/over-time")
    public ResponseEntity<ServiceResponse> getLogsOverTime(@RequestParam(value = "st") String st, @RequestParam(value = "et") String et) throws IOException {
       return ResponseEntity.ok(logService.getLogsOverTime(st, et));
    }

    @GetMapping("/list")
    public ResponseEntity<ServiceResponse> getLogs(
            @RequestParam(value = "hostName") String hostName,
            @RequestParam(value = "st") String st,
            @RequestParam(value = "et") String et,
            @RequestParam(value = "size", defaultValue = "50") int size,
            @RequestParam(value = "page", defaultValue = "1") int page,
            @RequestParam Map<String, String> searchParams) {

      return ResponseEntity.ok(logService.getLogsByPage(hostName, st, et, page, size, searchParams));

    }
    @GetMapping("/levels-over-time")
    public ResponseEntity<ServiceResponse> getLogsByLevelOverTime(
            @RequestParam(value = "hostName") String hostName,
            @RequestParam(value = "st") String st,
            @RequestParam(value = "et") String et) {

      return ResponseEntity.ok(logService.getLogsByLevelOverTime(hostName, st, et));
    }
}
