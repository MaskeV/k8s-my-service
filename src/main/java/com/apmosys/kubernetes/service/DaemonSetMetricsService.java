package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.apmosys.kubernetes.service.DeploymentMetricsService.deploymentQuery;
import static com.apmosys.kubernetes.util.EsQueryService.*;

@Service
@RequiredArgsConstructor
public class DaemonSetMetricsService {

    private final ElasticsearchClient client;

    @Value("${elasticsearch.metricsindex}")
    private String index;

    public static final String timezone = "Asia/Kolkata";

    public static Query daemonsetQuery(String hostName, Instant start, Instant end, String dataset, List<String> namespaces, List<String> daemonsets){
        Query namespaceFilter = termsFilter( "kubernetes.namespace",namespaces);
        Query daemonsetFilter = termsFilter("kubernetes.daemonset.name", daemonsets);
        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(namespaceFilter!=null){
                        b.filter(namespaceFilter);
                    }
                    if(daemonsetFilter!=null){
                        b.filter(daemonsetFilter);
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

    public ServiceResponse getKubernetesDaemonSetDesired(String hostName, String st, String et, List<String> namespaces, List<String> daemonSetNames) throws IOException {
        return serviceResponse(fetchKubernetesDaemonSetDesired(hostName,st,et,namespaces,daemonSetNames));
    }

    public ServiceResponse getKubernetesDaemonSetsAvailable(String hostName, String st, String et, List<String> namespaces, List<String> daemonSetNames) throws IOException {
        return serviceResponse(fetchKubernetesDaemonSetAvailable(hostName,st,et,namespaces,daemonSetNames));
    }

    public ServiceResponse getKubernetesDaemonSetsUnavailable(String hostName, String st, String et, List<String> namespaces, List<String> daemonSetNames) throws IOException {
        return serviceResponse(fetchKubernetesDaemonSetunavailable(hostName,st,et,namespaces,daemonSetNames));
    }

    public ServiceResponse getKubernetesDaemonSetsReady(String hostName, String st, String et, List<String> namespaces, List<String> daemonSetNames) throws IOException {
        return serviceResponse(fetchKubernetesDaemonSetReady(hostName,st,et,namespaces,daemonSetNames));
    }

    public ServiceResponse getDaemonSetReplicaSummary(String hostName, String st, String et, List<String> namespaces, List<String> daemonSetNames) throws IOException {
        return serviceResponse(fetchDaemonsetSummary(hostName,st,et,namespaces,daemonSetNames));
    }

    public ServiceResponse getUniqueDaemonSetNames(String hostName, String st, String et) throws IOException {
        return serviceResponse(fetchUniqueDaemonsetNames(hostName,st,et));
    }

    private Map<String, Map<String, Object>> fetchKubernetesDaemonSetAvailable(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("available_replicas",topMetric("kubernetes.daemonset.replicas.available"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(daemonsetQuery(hostName,start,end,"kubernetes.state_daemonset",
                        namespaces,deploymentNames))
                .aggregations("daemonset",termsByKey("kubernetes.daemonset.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseKubernetesDaemonSetAvailable(searchResponse);
    }

    private Map<String, Map<String, Object>> parseKubernetesDaemonSetAvailable( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("daemonset").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("available_replicas",extractMetric(bucket, "available_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String, Object>> fetchKubernetesDaemonSetunavailable(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("unavailable_replicas",topMetric("kubernetes.daemonset.replicas.unavailable"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(daemonsetQuery(hostName,start,end,"kubernetes.state_daemonset",
                        namespaces,deploymentNames))
                .aggregations("daemonset",termsByKey("kubernetes.daemonset.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseKubernetesDaemonSetunavailable(searchResponse);
    }

    private Map<String, Map<String, Object>> parseKubernetesDaemonSetunavailable( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("daemonset").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("unavailable_replicas",extractMetric(bucket, "unavailable_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String, Object>> fetchKubernetesDaemonSetDesired(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("desired_replicas",topMetric("kubernetes.daemonset.replicas.desired"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(daemonsetQuery(hostName,start,end,"kubernetes.state_daemonset",
                        namespaces,deploymentNames))
                .aggregations("daemonset",termsByKey("kubernetes.daemonset.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseKubernetesDaemonSetDesired(searchResponse);
    }

    private Map<String, Map<String, Object>> parseKubernetesDaemonSetDesired( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("daemonset").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("desired_replicas",extractMetric(bucket, "desired_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    private Map<String, Map<String, Object>> fetchKubernetesDaemonSetReady(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("ready_replicas",topMetric("kubernetes.daemonset.replicas.ready"));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(daemonsetQuery(hostName,start,end,"kubernetes.state_daemonset",
                        namespaces,deploymentNames))
                .aggregations("daemonset",termsByKey("kubernetes.daemonset.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseKubernetesDaemonSetReady(searchResponse);
    }

    private Map<String, Map<String, Object>> parseKubernetesDaemonSetReady( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("daemonset").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("ready_replicas",extractMetric(bucket, "ready_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }


    private Map<String, Map<String, Object>> fetchDaemonsetSummary(String hostName, String st, String et, List<String> namespaces, List<String> deploymentNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);


        Map<String, Aggregation> metrics = new HashMap<>();

        metrics.put("ready_replicas",topMetric("kubernetes.daemonset.replicas.ready"));
        metrics.put("available_replicas",topMetric("kubernetes.daemonset.replicas.available"));
        metrics.put("unavailable_replicas",topMetric("kubernetes.daemonset.replicas.unavailable"));
        metrics.put("desired_replicas",topMetric("kubernetes.daemonset.replicas.desired"));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_daemonset",
                        namespaces,deploymentNames))
                .aggregations("daemonset",termsByKey("kubernetes.daemonset.name",10000,metrics)));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseDaemonsetSummary(searchResponse);
    }

    private Map<String, Map<String, Object>> parseDaemonsetSummary( SearchResponse<Void> searchResponse){
        Map<String, Map<String, Object>> res = new HashMap<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("daemonset").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("ready_replicas",extractMetric(bucket, "ready_replicas"));
            data.put("available_replicas",extractMetric(bucket, "available_replicas"));
            data.put("unavailable_replicas",extractMetric(bucket, "unavailable_replicas"));
            data.put("desired_replicas",extractMetric(bucket, "desired_replicas"));
            res.put(bucket.key().stringValue(),data);
        }
        return res;
    }

    public List<Map<String,Object>> fetchUniqueDaemonsetNames(String hostName, String st, String et) throws IOException {

        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(deploymentQuery(hostName,start,end,"kubernetes.state_daemonset",null,null))
                .aggregations("daemonset",a -> a.terms(t -> t.field("kubernetes.daemonset.name").size(10000))));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseUniqueDeploymentNames(searchResponse);

    }

    private List<Map<String, Object>> parseUniqueDeploymentNames( SearchResponse<Void> searchResponse){
        List<Map<String, Object>> res = new ArrayList<>();

        StringTermsAggregate aggregate = searchResponse.aggregations().get("daemonset").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("key",bucket.key().stringValue());
            data.put("doc_count",bucket.docCount());
            res.add(data);
        }
        return res;
    }



}
