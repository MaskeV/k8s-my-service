package com.apmosys.kubernetes.service;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.aggregations.Aggregation;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramAggregate;
import co.elastic.clients.elasticsearch._types.aggregations.DateHistogramBucket;
import co.elastic.clients.elasticsearch._types.aggregations.FieldDateMath;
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
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.apmosys.kubernetes.util.EsQueryService.*;

@Service
@RequiredArgsConstructor
public class LogService {

    private final ElasticsearchClient client;

    public static final String timezone = "Asia/Kolkata";

    @Value("${elasticsearch.logindex}")
    private String index;

    public ServiceResponse serviceResponse(Object data){
        ServiceResponse serviceResponse = new ServiceResponse();
        serviceResponse.setServiceStatus(ServiceResponse.STATUS_SUCCESS);
        serviceResponse.setServiceResponse(data);
        return serviceResponse;
    }

    public ServiceResponse getLogsOverTime(String st, String et) throws IOException {
        return serviceResponse(fetchLogsOverTime(st,et));
    }

    public ServiceResponse getLogsByLevelOverTime(String hostName, String st, String et) {
        return null;
    }

    public ServiceResponse getLogsByPage(String hostName, String st, String et, int page, int size, Map<String, String> searchParams) {
        return null;
    }

    private List<Map<String,Object>> fetchLogsOverTime(String st, String et) throws IOException {
        Instant start = CommonUtils.parseInstant(st);
        Instant end = CommonUtils.parseInstant(et);
        Duration duration = Duration.between(start,end);
        String interval = CommonUtils.getInterval(duration);

        SearchRequest searchRequest = SearchRequest.of(s->s.index(index).query(q->q.bool(
                b->b.filter(timerangeFilter(start,end))))
                .aggregations("logs_over_time",dateHistrogramAgg(interval,start,end)));

        SearchResponse<Void> searchResponse = client.search(searchRequest,Void.class);

        return parseLogsOverTime(searchResponse);


    }

    private List<Map<String,Object>> parseLogsOverTime(SearchResponse<Void> searchResponse){
        List<Map<String,Object>> res = new ArrayList<>();
        DateHistogramAggregate aggregation = searchResponse.aggregations().get("logs_over_time").dateHistogram();
        for(DateHistogramBucket bucket:aggregation.buckets().array()){
            long epochMillis = bucket.key();
            String timeBucketKey = CommonUtils.dateTimeFormatter.format(
                    ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.of(CommonUtils.TIME_ZONE)));
            Map<String, Object> metrics = new HashMap<>();
            metrics.put("time_bucket",timeBucketKey);
            metrics.put("doc_count", bucket.docCount());
            res.add(metrics);

        }
        return  res;
    }

    private Aggregation dateHistrogramAgg(String interval, Instant start, Instant end){
        return Aggregation.of(a-> a.dateHistogram(dh->dh.field("@timestamp")
                .fixedInterval(fi->fi.time(interval))
                .timeZone(CommonUtils.TIME_ZONE)
                .extendedBounds(eb->eb.min(FieldDateMath.of(f->f.expr(start.toString())))
                        .max(FieldDateMath.of(f->f.expr(end.toString())))))
        );
    }




}
