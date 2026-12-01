package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.aggregations.*;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.json.JsonData;
import co.elastic.clients.util.NamedValue;
import com.apmosys.kubernetes.util.CommonUtils;
import com.apmosys.kubernetes.util.ResolutionInfo;
import com.apmosys.kubernetes.util.ServiceResponse;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.apmosys.kubernetes.util.EsQueryService.*;


@Service
@RequiredArgsConstructor
public class PodMetricsService {

    private static final Logger log = LoggerFactory.getLogger(PodMetricsService.class);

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

    private void applyHostFilter(co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder b, String hostName) {
        b.filter(f -> f.bool(hb -> hb
                .should(s1 -> s1.term(t -> t.field("host.hostname.keyword").value(hostName)))
                .should(s2 -> s2.term(t -> t.field("host.hostname").value(hostName)))
                .should(s3 -> s3.term(t -> t.field("host.name.keyword").value(hostName)))
                .should(s4 -> s4.term(t -> t.field("host.name").value(hostName)))
                .should(s5 -> s5.matchPhrase(mp -> mp.field("host.hostname").query(hostName)))
                .should(s6 -> s6.matchPhrase(mp -> mp.field("host.name").query(hostName)))
                .minimumShouldMatch("1")));
    }

    private void applyNamespaceFilter(co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder b, List<String> namespaces) {
        if (namespaces != null && !namespaces.isEmpty()) {
            b.filter(f -> f.bool(nb -> {
                for (String name:namespaces) {
                    if (name != null && !name.isBlank()) {
                   nb.should(s1 -> s1.matchPhrase(mp -> mp.field("kubernetes.namespace").query(name)));
                               nb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.namespace.keyword").query(name)));
                               nb.should(s3 -> s3.term(t -> t.field("kubernetes.namespace.keyword").value(name)));
                                nb.should(s4 -> s4.term(t -> t.field("kubernetes.namespace").value(name)));
                    }
                }
                    nb.minimumShouldMatch("1");
                return nb;
            }));
        }
    }

    private void applyPodNamesFilter(co.elastic.clients.elasticsearch._types.query_dsl.BoolQuery.Builder b, List<String> podNames) {
        if (podNames != null && !podNames.isEmpty()) {
            b.filter(f -> f.bool(sb -> {
                for (String name : podNames) {
                    if (name != null && !name.isBlank()) {
                        sb.should(s1 -> s1.matchPhrase(mp -> mp.field("kubernetes.pod.name").query(name)));
                        sb.should(s2 -> s2.matchPhrase(mp -> mp.field("kubernetes.pod.name.keyword").query(name)));
                        sb.should(s3 -> s3.term(t -> t.field("kubernetes.pod.name.keyword").value(name)));
                    }
                }
                sb.minimumShouldMatch("1");
                return sb;
            }));
        }
    }

    public ServiceResponse getUniquePods(String hostName, String st, String et) throws IOException {
        return serviceResponse(fetchUniquePods(hostName, st,et)) ;
    }

    public ServiceResponse getPodStatus(String hostName, String st, String et, List<String> namespaces, List<String> pods) throws IOException {
        return serviceResponse(fetchPodstatus(hostName, st,et,namespaces,pods)) ;
    }

    public ServiceResponse getPodCpuUsage(String hostName, String st, String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {
        return serviceResponse(getPodMetrics(hostName, st, et, resolution, "kubernetes.pod.cpu.usage.node.pct", "cpu_usage",namespaces,podNames));
    }

    public ServiceResponse getPodMemoryUsage(String hostName, String st, String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {
        return serviceResponse(getPodMetrics(hostName,st,et,resolution,"kubernetes.pod.memory.usage.node.pct", "memory_usage",namespaces,podNames));
    }

    public ServiceResponse getPodCpuLimitUsage(String hostName, String st,
                                               String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {
        return serviceResponse(getPodMetrics(hostName, st, et,  resolution, "kubernetes.pod.cpu.usage.limit.pct",
                "cpu_limit_usage", namespaces, podNames));
    }

    public ServiceResponse getPodMemoryLimitUsage(String hostName, String st,
                                                                         String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {
        return serviceResponse(getPodMetrics(hostName, st, et, resolution, "kubernetes.pod.memory.usage.limit.pct",
                "memory_limit_usage", namespaces, podNames));
    }

    public ServiceResponse getPodWorkingSetMemoryLimitUsage(String hostName, String st,
                                                                                   String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {
        return serviceResponse(getPodMetrics(hostName, st, et, resolution, "kubernetes.pod.memory.working_set.limit.pct",
                "memory_working_set_limit_usage", namespaces, podNames));
    }

    public ServiceResponse getPodNetworkTxBytes(String hostName, String st,
                                                                       String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {

        return serviceResponse(getPodNetworkMetrics(hostName, st, et, resolution, "kubernetes.pod.network.tx.bytes",
                "network_tx_bytes",namespaces, podNames));
    }

    public ServiceResponse getPodNetworkRxBytes(String hostName, String st,
                                                                       String et, String resolution, List<String> namespaces, List<String> podNames) throws IOException {
        return serviceResponse(getPodNetworkMetrics(hostName, st, et,  resolution, "kubernetes.pod.network.rx.bytes",
                "network_rx_bytes", namespaces, podNames));
    }



    private Map<String, List<Map<String, Object>>> getPodMetrics(String hostName, String startTimeStr,
                                                                 String endTimeStr, String resolution, String metricField, String responseKey, List<String> namespaces,
                                                                 List<String> podNames) throws IOException {

        Instant start = CommonUtils.parseInstant(startTimeStr);
        Instant end = CommonUtils.parseInstant(endTimeStr);
        Duration duration = Duration.between(start, end);
        ResolutionInfo resolutionInfo = CommonUtils.getInterval(duration,resolution);
        String interval = resolutionInfo.getFixedInterval();
        Map<String, List<Map<String, Object>>> result = executePodMetrics(hostName, start, end, interval,
                metricField, responseKey, namespaces, podNames, "kubernetes.pod.name.keyword");
        if (result != null && !result.isEmpty()) {
            return result;
        }
        return executePodMetrics(hostName, start, end, interval, metricField, responseKey, namespaces,
                podNames, "kubernetes.pod.name");
    }

    private Map<String, List<Map<String, Object>>> executePodMetrics(String hostName, Instant start, Instant end,
                                                                     String interval, String metricField, String responseKey, List<String> namespaces,
                                                                     List<String> podNames, String podField) throws IOException {

            SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {
                        applyHostFilter(b, hostName);
                        b.filter(f -> f.bool(db -> db
                                .should(s1 -> s1.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.pod")))
                                .should(s2 -> s2.term(t -> t.field("data_stream.dataset").value("kubernetes.pod")))
                                .should(s3 -> s3.exists(e -> e.field(metricField)))
                                .minimumShouldMatch("1")));
                        b.filter(f -> f.range(r -> r.field("@timestamp").gte(JsonData.of(start.toString())).lte(JsonData.of(end.toString()))
                                .format("strict_date_optional_time")));
                        applyNamespaceFilter(b, namespaces);
                        applyPodNamesFilter(b, podNames);
                        return b;
                    })).aggregations("0", a -> a.dateHistogram(dh -> dh.field("@timestamp")
                            .fixedInterval(t -> t.time(interval)).timeZone(CommonUtils.TIME_ZONE).minDocCount(0)
                    ).aggregations("1",
                            sub -> sub
                                    .terms(t -> t.field(podField).size(10000)
                                            .order(NamedValue.of("2-bucket>2-metric", SortOrder.Desc)))
                                    .aggregations("2-bucket",
                                            sub2 -> sub2.filter(f -> f.exists(e -> e.field(metricField))).aggregations(
                                                    "2-metric", sub3 -> sub3.avg(avg -> avg.field(metricField)))))),
                    Void.class);

            return processResponse(response, start, end, interval, responseKey);

    }


    private Map<String, List<Map<String, Object>>> processResponse(SearchResponse<Void> response, Instant start,
                                                                   Instant end, String interval, String responseKey) {
        Map<String, List<Map<String, Object>>> rawDataByPod = new HashMap<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
            return rawDataByPod;
        }

        DateHistogramAggregate dateHistogram = response.aggregations().get("0").dateHistogram();

        List<DateHistogramBucket> timeBuckets = dateHistogram.buckets().array();
        for (DateHistogramBucket timeBucket : timeBuckets) {

            long epochMillis = timeBucket.key();
            String timeBucketKey = CommonUtils.dateTimeFormatter
                    .format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
            timeBucketKey = CommonUtils.formatTime(timeBucketKey, interval);

            if (!timeBucket.aggregations().containsKey("1")) {
                continue;
            }
            StringTermsAggregate podTerms = timeBucket.aggregations().get("1").sterms();

            for (StringTermsBucket podBucket : podTerms.buckets().array()) {
                String podName = podBucket.key().stringValue();

                double value = 0.0;
                if (podBucket.aggregations().containsKey("2-bucket")) {
                    FilterAggregate filterAgg = podBucket.aggregations().get("2-bucket").filter();
                    if (filterAgg.aggregations().containsKey("2-metric") && filterAgg.aggregations().get("2-metric").isAvg()
                            && filterAgg.aggregations().get("2-metric").avg() != null) {
                        AvgAggregate avgAgg = filterAgg.aggregations().get("2-metric").avg();
                        value = avgAgg.value();
                    }
                }

                if (Double.isInfinite(value) || Double.isNaN(value)) {
                    value = 0.0;
                } else {
                    value = BigDecimal.valueOf(value).setScale(3, RoundingMode.HALF_UP).doubleValue();
                }

                Map<String, Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put(responseKey, round2(value * 100));

                rawDataByPod.computeIfAbsent(podName, k -> new ArrayList<>()).add(dataPoint);
            }
        }

        return rawDataByPod;
    }


    private Map<String, List<Map<String, Object>>> getPodNetworkMetrics(String hostName, String startTime,
                                                                        String endTime, String resolution, String metricField, String responseKey, List<String> namespaces, List<String> podNames)
            throws IOException {

        Instant start = CommonUtils.parseInstant(startTime);
        Instant end = CommonUtils.parseInstant(endTime);
        Duration duration = Duration.between(start, end);
        ResolutionInfo resolutionInfo  = CommonUtils.getInterval(duration, resolution);
        String interval = resolutionInfo.getFixedInterval();

        Map<String, List<Map<String, Object>>> result = executePodNetworkMetrics(hostName, start, end, interval,
                metricField, responseKey, namespaces, podNames, "kubernetes.pod.name.keyword");
        if (result != null && !result.isEmpty()) {
            return result;
        }
        return executePodNetworkMetrics(hostName, start, end, interval, metricField, responseKey, namespaces,
                podNames, "kubernetes.pod.name");
    }

    private Map<String, List<Map<String, Object>>> executePodNetworkMetrics(String hostName, Instant start, Instant end,
                                                                            String intervalString, String metricField, String responseKey, List<String> namespaces, List<String> podNames,
                                                                            String podField) {

        try {
            SearchResponse<Void> response = client.search(s -> s.index(index).size(0).query(q -> q.bool(b -> {
                        applyHostFilter(b, hostName);
                        b.filter(f -> f.bool(db -> db
                                .should(s1 -> s1.matchPhrase(m -> m.field("data_stream.dataset").query("kubernetes.pod")))
                                .should(s2 -> s2.matchPhrase(m -> m.field("event.dataset").query("kubernetes.pod")))
                                .should(s3 -> s3.term(t -> t.field("data_stream.dataset").value("kubernetes.pod")))
                                .should(s4 -> s4.term(t -> t.field("event.dataset").value("kubernetes.pod")))
                                .should(s5 -> s5.exists(e -> e.field(metricField)))
                                .minimumShouldMatch("1")));
                        applyNamespaceFilter(b, namespaces);
                        applyPodNamesFilter(b, podNames);
                        b.filter(f -> f.range(r -> r.field("@timestamp").gte(JsonData.of(start.toString())).lte(JsonData.of(end.toString()))
                                .format("strict_date_optional_time")));
                        return b;
                    })).aggregations("0", a -> a.dateHistogram(dh -> dh.field("@timestamp")
                                    .fixedInterval(t -> t.time(intervalString)).timeZone(CommonUtils.TIME_ZONE)
                                    .extendedBounds(eb -> eb.min(FieldDateMath.of(fdm -> fdm.value((double) start.toEpochMilli())))
                                            .max(FieldDateMath.of(fdm -> fdm.value((double) end.toEpochMilli())))))
                            .aggregations("1",
                                    sub -> sub
                                            .terms(t -> t.field(podField).size(10000)
                                                    .order(NamedValue.of("_key", SortOrder.Asc)))
                                            .aggregations("2-bucket",
                                                    sub2 -> sub2
                                                            .filter(f -> f.exists(e -> e.field(metricField)))
                                                            .aggregations("2-metric",
                                                                    sub3 -> sub3.topMetrics(tm -> tm
                                                                            .metrics(m -> m.field(metricField)).size(1)
                                                                            .sort(sort -> sort.field(f -> f.field("@timestamp")
                                                                                    .order(SortOrder.Desc)))))))),
                    Void.class);

            return processNetworkResponse(response, start, end, intervalString, metricField, responseKey);

        } catch (Exception e) {
            log.warn("Error fetching pod network metrics for field {} with podField {}: {}", metricField, podField, e.getMessage());
            return new HashMap<>();
        }
    }

    private Map<String, List<Map<String, Object>>> processNetworkResponse(SearchResponse<Void> response, Instant start,
                                                                          Instant end, String interval, String metricField, String responseKey) {
        Map<String, List<Map<String, Object>>> rawDataByPod = new HashMap<>();

        if (response == null || response.aggregations() == null || !response.aggregations().containsKey("0")) {
            return rawDataByPod;
        }

        DateHistogramAggregate dateHistogram = response.aggregations().get("0").dateHistogram();

        List<DateHistogramBucket> timeBuckets = dateHistogram.buckets().array();

        for (DateHistogramBucket timeBucket : timeBuckets) {

            long epochMillis = timeBucket.key();
            String timeBucketKey = CommonUtils.dateTimeFormatter
                    .format(ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
            timeBucketKey = CommonUtils.formatTime(timeBucketKey, interval);

            if (!timeBucket.aggregations().containsKey("1")) {
                continue;
            }
            StringTermsAggregate podTerms = timeBucket.aggregations().get("1").sterms();

            for (StringTermsBucket podBucket : podTerms.buckets().array()) {
                String podName = podBucket.key().stringValue();
                double value = 0.0;

                if (podBucket.aggregations().containsKey("2-bucket")) {
                    FilterAggregate filterAgg = podBucket.aggregations().get("2-bucket").filter();
                    if (filterAgg.aggregations().containsKey("2-metric")) {
                        TopMetricsAggregate topMetrics = filterAgg.aggregations().get("2-metric").topMetrics();
                        if (!topMetrics.top().isEmpty()) {
                            TopMetrics topMetricItem = topMetrics.top().get(0);
                            if (!topMetricItem.metrics().isEmpty()) {
                                FieldValue fieldValue = topMetricItem.metrics().containsKey(metricField)
                                        ? topMetricItem.metrics().get(metricField)
                                        : topMetricItem.metrics().values().iterator().next();
                                if (fieldValue != null) {
                                    if (fieldValue.isDouble()) {
                                        value = fieldValue.doubleValue();
                                    } else if (fieldValue.isLong()) {
                                        value = (double) fieldValue.longValue();
                                    }
                                }
                            }
                        }
                    }
                }

                if (Double.isInfinite(value) || Double.isNaN(value)) {
                    value = 0.0;
                } else {
                    value = BigDecimal.valueOf(value).setScale(3, RoundingMode.HALF_UP).doubleValue();
                }

                Map<String, Object> dataPoint = new HashMap<>();
                dataPoint.put("time_bucket", timeBucketKey);
                dataPoint.put(responseKey, value);

                rawDataByPod.computeIfAbsent(podName, k -> new ArrayList<>()).add(dataPoint);
            }
        }

        return rawDataByPod;
    }




    private List<Map<String, Object>> fetchUniquePods(String hostName, String st, String et) throws IOException {

        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start, end);
        String interval = CommonUtils.getInterval(duration);



        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .size(0)
                .query(nodeQuery(hostName, start,end,"kubernetes.pod"))
                        .aggregations("unique_pod", a -> a
                                .terms(t -> t.field("kubernetes.pod.name").size(10000))));


        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return parseUniquePods(searchResponse);
    }

    private List<Map<String, Object>> parseUniquePods(SearchResponse<Void> searchResponse){
        List<Map<String, Object>> result = new ArrayList<>();
        StringTermsAggregate stringTermsAggregate = searchResponse.aggregations().get("unique_pod").sterms();
        for(StringTermsBucket bucket: stringTermsAggregate.buckets().array()){
            Map<String, Object> podsMap = new HashMap<>();
            podsMap.put("key", bucket.key().stringValue());
            podsMap.put("doc_count", bucket.docCount());
            result.add(podsMap);
        }
        return result;
    }

    private List<Map<String,Object>> fetchPodstatus(String hostName, String st, String et,List<String> namespace, List<String> pods) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        String interval = CommonUtils.getInterval(duration);

        Map<String, Aggregation> metrics = new HashMap<>();
        metrics.put("phase", topMetric("kubernetes.pod.status.phase"));
        metrics.put("ready", topMetric("kubernetes.pod.status.ready"));
        metrics.put("scheduled", topMetric("kubernetes.pod.status.scheduled"));


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .query(podQuery(hostName,start,end,"kubernetes.state_pod", namespace, pods))
                .aggregations("0", termsByKey("kubernetes.pod.name",10000,metrics)));
        SearchResponse <Void> searchResponse = client.search(searchRequest,Void.class);

        return parsePodStatus(searchResponse);
    }


    private List<Map<String, Object>> parsePodStatus(SearchResponse<Void> searchResponse){
        List<Map<String, Object>> result = new ArrayList<>();
        StringTermsAggregate stringTermsAggregate = searchResponse.aggregations().get("0").sterms();
        for(StringTermsBucket bucket: stringTermsAggregate.buckets().array()){
            Map<String, Object> node = new HashMap<>();
            node.put("pod_name", bucket.key().stringValue());
            node.put("phase",extractMetric(bucket,"phase"));
            node.put("ready",extractMetric(bucket,"ready"));
            node.put("scheduled",extractMetric(bucket,"scheduled"));

            result.add(node);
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


    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }



}
