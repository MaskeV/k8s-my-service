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
public class DeploymentMetricsService {

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public static final String timezone = "Asia/Kolkata";

    public static Query deploymentQuery(String hostName, Instant start, Instant end, String dataset, List<String> namespaces, List<String> deployments){
        Query namespaceFilter = termsFilter( "kubernetes.namespace",namespaces);
        Query deploymentFilter = termsFilter("kubernetes.deployment.name", deployments);
        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(namespaceFilter!=null){
                        b.filter(namespaceFilter);
                    }
                    if(deploymentFilter!=null){
                        b.filter(deploymentFilter);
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



    public ServiceResponse getDeploymentDesiredReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        return serviceResponse(fetchDeploymentDesiredReplicas(hostName,st,et,namespaces,deploymentNames));
    }

    public ServiceResponse getDeploymentAvailableReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        return serviceResponse(fetchDeploymentAvailableReplicas(hostName, st,et,namespaces,deploymentNames));
    }

    public ServiceResponse getDeploymentUnavailableReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        return serviceResponse(fetchDeploymentUnavailableReplicas(hostName,st,et,namespaces,deploymentNames));
    }

    public ServiceResponse getDeploymentUpdatedReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        return serviceResponse(fetchDeploymentUpdatedReplicas(hostName,st,et,namespaces,deploymentNames));
    }

    public ServiceResponse getDeploymentReplicaSummary(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        return serviceResponse(fetchDeploymentSummary(hostName,st,et,namespaces,deploymentNames));
    }

    public ServiceResponse getUniqueDeploymentNames(String hostName, String st, String et) throws IOException {
        return serviceResponse(fetchUniqueDeploymentNames(hostName, st, et));
    }

    private Map<String, Map<String, Object>> fetchDeploymentDesiredReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("desired_replicas",topMetric("kubernetes.deployment.replicas.desired"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_deployment",
                        namespaces,deploymentNames))
                .aggregations("deployment",termsByKey("kubernetes.deployment.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseDeploymentDesiredReplicas(searchResponse);
    }

    private Map<String, Map<String, Object>> parseDeploymentDesiredReplicas( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("deployment").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("desired_replicas",extractMetric(bucket, "desired_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String, Object>> fetchDeploymentAvailableReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("available_replicas",topMetric("kubernetes.deployment.replicas.available"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_deployment",
                        namespaces,deploymentNames))
                .aggregations("deployment",termsByKey("kubernetes.deployment.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseDeploymentAvailableReplicas(searchResponse);
    }

    private Map<String, Map<String, Object>> parseDeploymentAvailableReplicas( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("deployment").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("available_replicas",extractMetric(bucket, "available_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String, Object>> fetchDeploymentUnavailableReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);


        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("unavailable_replicas",topMetric("kubernetes.deployment.replicas.unavailable"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_deployment",
                        namespaces,deploymentNames))
                .aggregations("deployment",termsByKey("kubernetes.deployment.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseDeploymentUnavailableReplicas(searchResponse);
    }

    private Map<String, Map<String, Object>> parseDeploymentUnavailableReplicas( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("deployment").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("unavailable_replicas",extractMetric(bucket, "unavailable_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String, Object>> fetchDeploymentUpdatedReplicas(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);


        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("updated_replicas",topMetric("kubernetes.deployment.replicas.updated"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_deployment",
                        namespaces,deploymentNames))
                .aggregations("deployment",termsByKey("kubernetes.deployment.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseDeploymentUpdatedReplicas(searchResponse);
    }

    private Map<String, Map<String, Object>> parseDeploymentUpdatedReplicas( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("deployment").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("updated_replicas",extractMetric(bucket, "updated_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }


    private Map<String, Map<String, Object>> fetchDeploymentSummary(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);


        Map<String, Aggregation> metrics = new HashMap<>();

        metrics.put("updated_replicas",topMetric("kubernetes.deployment.replicas.updated"));
        metrics.put("available_replicas",topMetric("kubernetes.deployment.replicas.available"));
        metrics.put("unavailable_replicas",topMetric("kubernetes.deployment.replicas.unavailable"));
        metrics.put("desired_replicas",topMetric("kubernetes.deployment.replicas.desired"));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_deployment",
                        namespaces,deploymentNames))
                .aggregations("deployment",termsByKey("kubernetes.deployment.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseDeploymentSummary(searchResponse);
    }

    private Map<String, Map<String, Object>> parseDeploymentSummary( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("deployment").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("updated_replicas",extractMetric(bucket, "updated_replicas"));
            data.put("available_replicas",extractMetric(bucket, "available_replicas"));
            data.put("unavailable_replicas",extractMetric(bucket, "unavailable_replicas"));
            data.put("desired_replicas",extractMetric(bucket, "desired_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    public List<Map<String,Object>> fetchUniqueDeploymentNames(String hostName, String st, String et) throws IOException {

        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Aggregation> metrics = new HashMap<>();

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_deployment",null,null))
                .aggregations("deployment",a -> a.terms(t -> t.field("kubernetes.deployment.name").size(10000))));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseUniqueDeploymentNames(searchResponse);

    }

    private List<Map<String, Object>> parseUniqueDeploymentNames( SearchResponse<Void> searchResponse){
        List<Map<String, Object>> res = new ArrayList<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("deployment").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("key",bucket.key().stringValue());
            data.put("doc_count",bucket.docCount());
            res.add(data);
        }
        return res;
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
