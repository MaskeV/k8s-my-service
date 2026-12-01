package com.apmosys.kubernetes.service;


import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.aggregations.*;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.elasticsearch.search.aggregations.Aggregations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.apmosys.kubernetes.util.EsQueryService.*;

@Service
@RequiredArgsConstructor
public class ServiceMetricsService {

    private static final Logger log = LoggerFactory.getLogger(PodMetricsService.class);

    private final ElasticsearchClient client;

    public static final String timezone = "Asia/Kolkata";

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public static Query serviceQuery(String hostName, Instant start, Instant end, String dataset, List<String> namespaces, List<String> services){
        Query namespaceFilter = termsFilter( "kubernetes.namespace",namespaces);
        Query serviceFilter = termsFilter("kubernetes.service.name", services);
        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(namespaceFilter!=null){
                        b.filter(namespaceFilter);
                    }
                    if(serviceFilter!=null){
                        b.filter(serviceFilter);
                    }
                    return b;
                }));
    }

    public ServiceResponse serviceResponse(Object data){
        ServiceResponse serviceResponse = new ServiceResponse();
        serviceResponse.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        serviceResponse.setServiceResponse(data);
        return serviceResponse;
    }

    public ServiceResponse getServiceMetadata(String hostName, String st, String et, List<String> namespaces, List<String> services) throws IOException {
        return serviceResponse(fetchServiceMetadata(hostName, st, et, namespaces, services));
    }

    private Map<String, Map<String,Object>> fetchServiceMetadata(String hostName, String st, String et, List<String> namespaces, List<String> services) throws IOException {
       Instant start = CommonUtils.parseInstant(st);
       Instant end = CommonUtils.parseInstant(et);
       Duration duration = Duration.between(start,end);
       String interval = CommonUtils.getInterval(duration);

       Map<String, Aggregation> metrics = new HashMap<>();
       metrics.put("namespace", topMetric("kubernetes.namespace"));
       metrics.put("type", topMetric("kubernetes.service.type"));
       metrics.put("cluster_ip", topMetric("kubernetes.service.cluster_ip"));
       metrics.put("created_at", topMetric("kubernetes.service.created"));
       metrics.put("ingress_ip", topMetric("kubernetes.service.ingress_ip"));



        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .query(serviceQuery(hostName,start,end,"kubernetes.state_service",namespaces,services))
                .aggregations("services", terms("kubernetes.service.name",10000,metrics)));
        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);
       return parseServiceMetadata(searchResponse);
    }

    private Map<String, Map<String,Object>> parseServiceMetadata(SearchResponse<Void> searchResponse){

        Map<String, Map<String,Object>> result = new HashMap<>();

         StringTermsAggregate aggregate = searchResponse.aggregations().get("services").sterms();
         for(StringTermsBucket bucket: aggregate.buckets().array()){
             Map<String,Object> data = new HashMap<>();
             data.put("namespace",extractMetric(bucket,"namespace"));
             data.put("service_type",extractMetric(bucket,"type"));
             data.put("cluster_ip",extractMetric(bucket,"cluster_ip"));
             data.put("ingress_ip",extractMetric(bucket,"ingress_ip"));
             data.put("created_at",extractMetric(bucket,"created_at"));
             
             result.put(bucket.key().stringValue(),data);
         }

        return result;
    }

    public ServiceResponse getUniqueServiceNames(String hostName, String st, String et, List<String> namespaces) throws IOException {
        return serviceResponse(fetchUniqueServiceNames(hostName, st, et, namespaces));
    }

    private  List<Map<String,Object>> fetchUniqueServiceNames(String hostName, String st, String et, List<String> namespaces) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .query(serviceQuery(hostName,start,end,"kubernetes.state_service",namespaces,null))
                .aggregations("service", a -> a.terms(t -> t.field("kubernetes.service.name").size(10000))));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);
        return parseUniqueServiceNames(searchResponse);
    }

    private  List<Map<String,Object>> parseUniqueServiceNames(SearchResponse<Void> searchResponse){
        List<Map<String,Object>> result = new ArrayList<>();
        StringTermsAggregate aggregate = searchResponse.aggregations().get("service").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("key",bucket.key().stringValue());
            data.put("doc_count",bucket.docCount());

            result.add(data);
        }
        return result;
    }

    private Object extractMetric(StringTermsBucket bucket, String aggName) {
        FilterAggregate filterAgg = bucket.aggregations().get(aggName).filter();
        TopMetricsAggregate topMetrics = filterAgg.aggregations().get("metric").topMetrics();
        if (topMetrics.top().isEmpty()) {
            return null;
        }
        FieldValue value = topMetrics.top().get(0).metrics().values().iterator().next();
        if (value.isString()) {
            return value.stringValue();
        }
        if (value.isBoolean()) {
            return value.booleanValue();
        }
        if (value.isLong()) {
            return value.longValue();
        }
        if (value.isDouble()) {
            return value.doubleValue();
        }
        return null;
    }



}
