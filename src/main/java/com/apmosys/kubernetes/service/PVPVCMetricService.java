package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.StringTermsBucket;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.apmosys.kubernetes.util.EsQueryService.*;
import static com.apmosys.kubernetes.util.EsQueryService.timerangeFilter;

@Service
@RequiredArgsConstructor
public class PVPVCMetricService {

    private static final double GIB = 1024d * 1024d * 1024d;

    private final ElasticsearchClient client;

    public static final String timezone = "Asia/Kolkata";

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public ServiceResponse serviceResponse(Object data) {
        ServiceResponse serviceResponse = new ServiceResponse();
        serviceResponse.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        serviceResponse.setServiceResponse(data);
        return serviceResponse;
    }

    public static Query pvolumeQuery(String hostName, Instant start, Instant end, String dataset, List<String> persistentvolumes, List<String> persistentvolumeclaims){

        Query persistentvolumeFilter = termsFilter("kubernetes.persistentvolume.name", persistentvolumes);
        Query persistentvolumeclaimFilter = termsFilter("kubernetes.persistentvolumeclaim.name",persistentvolumeclaims);

        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(persistentvolumeFilter!=null){
                        b.filter(persistentvolumeFilter);
                    }
                    if(persistentvolumeclaimFilter!=null){
                        b.filter(persistentvolumeclaimFilter);
                    }
                    return b;
                }));
    }

    public ServiceResponse getPersistentVolumeSummary(String hostName, String st, String et, List<String> persistentVolumeNames, List<String> persistentVolumeClaimNames) throws IOException {
        return serviceResponse(fetchPersistentVolumeSummary(hostName,st,et,persistentVolumeNames,persistentVolumeClaimNames));
    }

    public ServiceResponse getPersistentVolumeClaimSummary(String hostName, String st, String et, List<String> persistentVolumeClaimNames, List<String> persistentVolumeNames) throws IOException {
        return serviceResponse(fetchPersistentVolumeClaimSummary(hostName,st,et,persistentVolumeNames,persistentVolumeClaimNames));
    }

    private Map<String, Map<String,Object>> fetchPersistentVolumeSummary(String hostName, String st, String et, List<String> persistentVolumeNames, List<String> persistentVolumeClaimNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("phase",topMetric("kubernetes.persistentvolume.phase"));
        metrics.put("capacity_bytes",topMetric("kubernetes.persistentvolume.capacity.bytes"));
        metrics.put("storage_class",topMetric("kubernetes.persistentvolume.storage_class"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(pvolumeQuery(hostName,start,end,
                        "kubernetes.state_persistentvolume",persistentVolumeNames,persistentVolumeClaimNames))
                .aggregations("persistentvolume",termsByKey("kubernetes.persistentvolume.name",10000,metrics))
        );
        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return parsePersistentVolumeSummary(searchResponse);
    }

    private Map<String, Map<String,Object>> parsePersistentVolumeSummary(SearchResponse<Void> searchResponse){
        Map<String, Map<String,Object>> res = new HashMap<>();
        StringTermsAggregate aggregate = searchResponse.aggregations().get("persistentvolume").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("phase",extractMetric(bucket,"phase"));
            data.put("capacity_bytes",extractMetric(bucket,"capacity_bytes"));
            data.put("storage_class",extractMetric(bucket,"storage_class"));


            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String,Object>> fetchPersistentVolumeClaimSummary(String hostName, String st, String et, List<String> persistentVolumeNames, List<String> persistentVolumeClaimNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("phase",topMetric("kubernetes.persistentvolumeclaim.phase"));
        metrics.put("request_storage_bytes",topMetric("kubernetes.persistentvolumeclaim.request_storage.bytes"));
        metrics.put("storage_class",topMetric("kubernetes.persistentvolumeclaim.storage_class"));
        metrics.put("access_mode",topMetric("kubernetes.persistentvolumeclaim.access_mode"));
        metrics.put("volume_name",topMetric("kubernetes.persistentvolumeclaim.volume_name"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(pvolumeQuery(hostName,start,end,
                        "kubernetes.state_persistentvolumeclaim",persistentVolumeNames,persistentVolumeClaimNames))
                .aggregations("persistentvolumeclaim",termsByKey("kubernetes.persistentvolumeclaim.name",10000,metrics))
        );
        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return parsePersistentVolumeClaimSummary(searchResponse);
    }

    private Map<String, Map<String,Object>> parsePersistentVolumeClaimSummary(SearchResponse<Void> searchResponse){
        Map<String, Map<String,Object>> res = new HashMap<>();
        StringTermsAggregate aggregate = searchResponse.aggregations().get("persistentvolumeclaim").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("phase",extractMetric(bucket,"phase"));
            data.put("request_storage_bytes",extractMetric(bucket,"request_storage_bytes"));
            data.put("storage_class",extractMetric(bucket,"storage_class"));
            data.put("access_mode",extractMetric(bucket,"access_mode"));
            data.put("volume_name",extractMetric(bucket,"volume_name"));


            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }
}
