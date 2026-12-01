package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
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
public class VolumeService {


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

    public static Query volumeQuery(String hostName, Instant start, Instant end, String dataset, List<String> namespaces, List<String> pods,List<String> volumes){

        Query namespaceFilter = termsFilter( "kubernetes.namespace",namespaces);
        Query podsFilter = termsFilter("kubernetes.pod.name", pods);
        Query volumeFilter = termsFilter("kubernetes.volume",volumes);

        return Query.of(
                q->q.bool(b-> {
                    b.filter(hostFilter(hostName))
                            .filter(datasetFilter(dataset))
                            .filter(timerangeFilter(start, end));
                    if(namespaceFilter!=null){
                        b.filter(namespaceFilter);
                    }
                    if(podsFilter!=null){
                        b.filter(podsFilter);
                    }
                    if(volumeFilter!=null){
                        b.filter(volumeFilter);
                    }
                    return b;
                }));
    }

    public ServiceResponse getVolumeUsagePerPod(String hostName, String st, String et, List<String> namespaces, List<String> podNames, List<String> volumeNames) throws IOException {
        return serviceResponse(fetchVolumeUsagePerPod(hostName,st,et,namespaces,podNames,volumeNames));
    }


    public ServiceResponse getVolumeInodesMetrics(String hostName, String st, String et, List<String> namespaces, List<String> podNames, List<String> volumeNames) throws IOException {
        return serviceResponse(fetchVolumeInodesMetrics(hostName,st,et,namespaces,podNames,volumeNames));
    }

    public ServiceResponse getUniqueVolumes(String hostName, String st, String et) throws IOException {
        return serviceResponse(fetchUniqueVolumeNames(hostName,st,et));
    }

    public ServiceResponse getVolumeFsInfo(String hostName, String st, String et, List<String> namespaces, List<String> podNames, List<String> volumeNames) throws IOException {
        return serviceResponse(fetchVolumeFsInfo(hostName,st,et,namespaces,podNames,volumeNames));
    }

    private List<Map<String,Object>> fetchVolumeInodesMetrics(String hostName, String st, String et, List<String> namespaces, List<String> podNames, List<String> volumeNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Aggregation> volumeMetrics = new HashMap<>();
        volumeMetrics.put("inodes_count", topMetric("kubernetes.volume.fs.inodes.count"));
        volumeMetrics.put("inodes_used", topMetric("kubernetes.volume.fs.inodes.used"));
        volumeMetrics.put("inodes_free", topMetric("kubernetes.volume.fs.inodes.free"));


        Map<String, Aggregation> podSubAggs = new HashMap<>();
        podSubAggs.put("volume", terms("kubernetes.volume.name", 1000, volumeMetrics));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(volumeQuery(hostName,start,end,"kubernetes.volume",namespaces,podNames,volumeNames))
                .aggregations("pod",terms("kubernetes.pod.name",10000,podSubAggs))
        );

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseVolumeInodesMetrics(searchResponse);
    }

    private List<Map<String,Object>> parseVolumeInodesMetrics(SearchResponse<Void> searchResponse){
        List<Map<String,Object>> res = new ArrayList<>();

      StringTermsAggregate termsAggregation = searchResponse.aggregations().get("pod").sterms();

      for(StringTermsBucket bucket:termsAggregation.buckets().array()){
          StringTermsAggregate volumeAggregate = bucket.aggregations().get("volume").sterms();

          for(StringTermsBucket volumeBucket: volumeAggregate.buckets().array()){
              Map<String,Object> data = new HashMap<>();
              data.put("volume_name",bucket.key().stringValue());
              data.put("inodes_count",extractMetric(volumeBucket,"inodes_count"));
              data.put("inodes_used",extractMetric(volumeBucket,"inodes_used"));
              data.put("inodes_free",extractMetric(volumeBucket,"inodes_free"));
              res.add(data);
          }
      }

        return res;
    }

    private List<Map<String,Object>> fetchVolumeUsagePerPod(String hostName, String st, String et, List<String> namespaces, List<String> podNames, List<String> volumeNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Aggregation> volumeMetrics = new HashMap<>();
        volumeMetrics.put("volume_size", topMetric("kubernetes.volume.fs.capacity.bytes"));
        volumeMetrics.put("used_bytes", topMetric("kubernetes.volume.fs.used.bytes"));
        volumeMetrics.put("volume_used_pct", topMetric("kubernetes.volume.fs.used.pct"));


        Map<String, Aggregation> podSubAggs = new HashMap<>();
        podSubAggs.put("volume", terms("kubernetes.volume.name", 1000, volumeMetrics));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(volumeQuery(hostName,start,end,"kubernetes.volume",namespaces,podNames,volumeNames))
                .aggregations("pod",terms("kubernetes.pod.name",10000,podSubAggs))
        );

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseVolumeUsagePerPod(searchResponse);
    }

    private List<Map<String,Object>> parseVolumeUsagePerPod(SearchResponse<Void> searchResponse){
        List<Map<String,Object>> res = new ArrayList<>();

        StringTermsAggregate termsAggregation = searchResponse.aggregations().get("pod").sterms();

        for(StringTermsBucket bucket:termsAggregation.buckets().array()){
            StringTermsAggregate volumeAggregate = bucket.aggregations().get("volume").sterms();

            for(StringTermsBucket volumeBucket: volumeAggregate.buckets().array()){
                Map<String,Object> data = new HashMap<>();
                data.put("volume_name",bucket.key().stringValue());
                data.put("volume_size",extractMetric(volumeBucket,"volume_size"));
                data.put("used_bytes",extractMetric(volumeBucket,"used_bytes"));
                data.put("volume_used_pct",extractMetric(volumeBucket,"volume_used_pct"));
                data.put("pod_name",bucket.key().stringValue());
                res.add(data);
            }
        }

        return res;
    }

    private List<Map<String,Object>> fetchVolumeFsInfo(String hostName, String st, String et, List<String> namespaces, List<String> podNames, List<String> volumeNames) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);

        Map<String, Aggregation> volumeMetrics = new HashMap<>();
        volumeMetrics.put("fs_capacity_bytes", topMetric("kubernetes.volume.fs.capacity.bytes"));
        volumeMetrics.put("fs_used_bytes", topMetric("kubernetes.volume.fs.used.bytes"));
        volumeMetrics.put("fs_available_bytes", topMetric("kubernetes.volume.fs.available.bytes"));
        volumeMetrics.put("fs_usage_pct", topMetric("kubernetes.volume.fs.used.pct"));


        Map<String, Aggregation> podSubAggs = new HashMap<>();
        podSubAggs.put("volume", terms("kubernetes.volume.name", 1000, volumeMetrics));

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).size(0)
                .query(volumeQuery(hostName,start,end,"kubernetes.volume",namespaces,podNames,volumeNames))
                .aggregations("pod",terms("kubernetes.pod.name",10000,podSubAggs))
        );

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);

        return parseVolumeFsInfo(searchResponse);
    }

    private List<Map<String,Object>> parseVolumeFsInfo(SearchResponse<Void> searchResponse){
        List<Map<String,Object>> res = new ArrayList<>();

        StringTermsAggregate termsAggregation = searchResponse.aggregations().get("pod").sterms();

        for(StringTermsBucket bucket:termsAggregation.buckets().array()){
            StringTermsAggregate volumeAggregate = bucket.aggregations().get("volume").sterms();

            for(StringTermsBucket volumeBucket: volumeAggregate.buckets().array()){
                Map<String,Object> data = new HashMap<>();
                data.put("volume_name",bucket.key().stringValue());
                data.put("fs_capacity_bytes",extractMetric(volumeBucket,"fs_capacity_bytes"));
                data.put("fs_used_bytes",extractMetric(volumeBucket,"fs_used_bytes"));
                data.put("fs_usage_pct",extractMetric(volumeBucket,"fs_usage_pct"));
                data.put("fs_available_bytes",extractMetric(volumeBucket,"fs_available_bytes"));
                res.add(data);
            }
        }

        return res;
    }

    private  List<Map<String,Object>> fetchUniqueVolumeNames(String hostName, String st, String et) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);


        SearchRequest searchRequest = SearchRequest.of(s->s.index(index)
                .query(nodeQuery(hostName,start,end,"kubernetes.volume"))
                .aggregations("volume", a -> a.terms(t -> t.field("kubernetes.volume.name").size(10000))));

        SearchResponse<Void> searchResponse = client.search(searchRequest, Void.class);
        return parseUniqueVolumeNames(searchResponse);
    }

    private  List<Map<String,Object>> parseUniqueVolumeNames(SearchResponse<Void> searchResponse){
        List<Map<String,Object>> result = new ArrayList<>();
        StringTermsAggregate aggregate = searchResponse.aggregations().get("volume").sterms();
        for(StringTermsBucket bucket:aggregate.buckets().array()){
            Map<String,Object> data = new HashMap<>();
            data.put("key",bucket.key().stringValue());
            data.put("doc_count",bucket.docCount());

            result.add(data);
        }
        return result;
    }
}
