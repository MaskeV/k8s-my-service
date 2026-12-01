package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ProxyService {

    private final ElasticsearchClient client;

    public static final String timezone = "Asia/Kolkata";

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public ServiceResponse serviceResponse(Object data){
        ServiceResponse serviceResponse = new ServiceResponse();
        serviceResponse.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        serviceResponse.setServiceResponse(data);
        return serviceResponse;
    }
    public ServiceResponse getNetworkProgrammingLatency(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getClientErrorResponsesRate(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getSyncProxyRulesLatency(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getProxyCpuUsage(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getProxyMemoryUsage(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getProxyRequestLatency(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getProxyProcessMetrics(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }

    public ServiceResponse getRequestsCounterRate(String hostName, String startTimeStr, String endTimeStr) {
        return null;
    }


}
