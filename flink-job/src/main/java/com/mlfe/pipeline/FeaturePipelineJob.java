package com.mlfe.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mlfe.pipeline.model.ContentMeta;
import com.mlfe.pipeline.model.EnrichedEvent;
import com.mlfe.pipeline.model.FeatureMessage;
import com.mlfe.pipeline.model.MetricMessage;
import com.mlfe.pipeline.model.UserEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema.KafkaSinkContext;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.util.OutputTag;

import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Real-time feature pipeline: event-time + {@link WatermarkStrategy#forBoundedOutOfOrderness(Duration)}
 * with exactly 30 seconds bounded lateness; tumbling and sliding windows; broadcast stream-table join.
 */
public class FeaturePipelineJob {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /** Bounded out-of-orderness — contract: exactly 30 seconds */
    private static final Duration OUT_OF_ORDERNESS = Duration.ofSeconds(30);

    private static final OutputTag<EnrichedEvent> LATE_USER =
            new OutputTag<>("late-user") {};
    private static final OutputTag<EnrichedEvent> LATE_CONTENT =
            new OutputTag<>("late-content") {};
    private static final OutputTag<EnrichedEvent> LATE_AFFINITY =
            new OutputTag<>("late-affinity") {};

    public static void main(String[] args) throws Exception {
        final String bootstrap =
                envOr("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        final String userTopic = envOr("TOPIC_USER_EVENTS", "user-events");
        final String metaTopic = envOr("TOPIC_CONTENT_METADATA", "content-metadata");
        final String featureTopic = envOr("TOPIC_FEATURE_STORE", "feature-store");
        final String metricsTopic = envOr("TOPIC_PIPELINE_METRICS", "pipeline-metrics");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60_000L);
        env.setParallelism(2);

        WatermarkStrategy<UserEvent> userWm =
                WatermarkStrategy.<UserEvent>forBoundedOutOfOrderness(OUT_OF_ORDERNESS)
                        .withTimestampAssigner(
                                (event, ts) -> event.getEventTimeMillis());

        KafkaSource<UserEvent> userSource =
                KafkaSource.<UserEvent>builder()
                        .setBootstrapServers(bootstrap)
                        .setTopics(userTopic)
                        .setGroupId("flink-feature-engineering-users")
                        .setDeserializer(userEventDeserializer())
                        .setStartingOffsets(org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.earliest())
                        .build();

        DataStream<UserEvent> users =
                env.fromSource(userSource, userWm, "user-events-kafka-source");

        KafkaSource<String> metaSource =
                KafkaSource.<String>builder()
                        .setBootstrapServers(bootstrap)
                        .setTopics(metaTopic)
                        .setGroupId("flink-feature-engineering-meta")
                        .setValueOnlyDeserializer(new SimpleStringSchema())
                        .setStartingOffsets(org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.earliest())
                        .build();

        DataStream<String> metaStrings =
                env.fromSource(metaSource, WatermarkStrategy.noWatermarks(), "content-metadata-kafka-source");

        DataStream<ContentMeta> metaRecords =
                metaStrings.flatMap(
                        (String json, org.apache.flink.util.Collector<ContentMeta> out) -> {
                            try {
                                ContentMeta m = OBJECT_MAPPER.readValue(json, ContentMeta.class);
                                if (m.getContentId() != null) {
                                    out.collect(m);
                                }
                            } catch (Exception ignored) {
                                // skip malformed bootstrap messages
                            }
                        },
                        TypeInformation.of(ContentMeta.class));

        MapStateDescriptor<String, ContentMeta> metaStateDesc =
                new MapStateDescriptor<>(
                        "content-metadata-bc",
                        BasicTypeInfo.STRING_TYPE_INFO,
                        TypeInformation.of(ContentMeta.class));

        BroadcastStream<ContentMeta> broadcastMeta = metaRecords.broadcast(metaStateDesc);

        SingleOutputStreamOperator<EnrichedEvent> enriched =
                users.connect(broadcastMeta)
                        .process(new ContentJoinFn(metaStateDesc))
                        .name("stream-table-join-content-metadata");

        SingleOutputStreamOperator<FeatureMessage> userFeatures =
                enriched.keyBy(EnrichedEvent::getUserId)
                        .window(TumblingEventTimeWindows.of(Time.hours(1)))
                        .sideOutputLateData(LATE_USER)
                        .aggregate(new UserSessionAgg(), new UserFeatureEmitter())
                        .name("user-hourly-features");

        SingleOutputStreamOperator<FeatureMessage> contentFeatures =
                enriched.keyBy(EnrichedEvent::getContentId)
                        .window(SlidingEventTimeWindows.of(Time.minutes(15), Time.minutes(5)))
                        .sideOutputLateData(LATE_CONTENT)
                        .aggregate(new ContentEngagementAgg(), new ContentFeatureEmitter())
                        .name("content-sliding-features");

        DataStream<EnrichedEvent> categorized =
                enriched.filter(
                        e ->
                                e.getCategory() != null
                                        && !e.getCategory().isEmpty());

        SingleOutputStreamOperator<FeatureMessage> affinityFeatures =
                categorized.keyBy(e -> e.getUserId() + "|" + e.getCategory())
                        .window(TumblingEventTimeWindows.of(Time.hours(1)))
                        .sideOutputLateData(LATE_AFFINITY)
                        .aggregate(new CountAgg(), new AffinityFeatureEmitter())
                        .name("category-affinity-hourly");

        DataStream<Long> lateMarks =
                userFeatures.getSideOutput(LATE_USER).map(e -> 1L)
                        .union(contentFeatures.getSideOutput(LATE_CONTENT).map(e -> 1L))
                        .union(affinityFeatures.getSideOutput(LATE_AFFINITY).map(e -> 1L));

        DataStream<MetricMessage> lateMetrics =
                lateMarks.windowAll(TumblingProcessingTimeWindows.of(Time.seconds(5)))
                        .reduce((a, b) -> a + b)
                        .map(
                                sum ->
                                        new MetricMessage(
                                                "late_events_dropped",
                                                sum,
                                                DateTimeFormatter.ISO_INSTANT.format(Instant.now())));

        userFeatures
                .union(contentFeatures)
                .union(affinityFeatures)
                .sinkTo(
                        KafkaSink.<FeatureMessage>builder()
                                .setBootstrapServers(bootstrap)
                                .setRecordSerializer(new JsonFeatureSerializer(featureTopic))
                                .build())
                .name("feature-store-sink");

        lateMetrics
                .sinkTo(
                        KafkaSink.<MetricMessage>builder()
                                .setBootstrapServers(bootstrap)
                                .setRecordSerializer(new JsonMetricSerializer(metricsTopic))
                                .build())
                .name("pipeline-metrics-sink");

        env.execute("FeatureEngineeringJob");
    }

    private static String envOr(String key, String def) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? def : v.trim();
    }

    private static KafkaRecordDeserializationSchema<UserEvent> userEventDeserializer() {
        return KafkaRecordDeserializationSchema.valueOnly(
                new DeserializationSchema<UserEvent>() {
                    @Override
                    public UserEvent deserialize(byte[] message) throws IOException {
                        return OBJECT_MAPPER.readValue(message, UserEvent.class);
                    }

                    @Override
                    public boolean isEndOfStream(UserEvent nextElement) {
                        return false;
                    }

                    @Override
                    public TypeInformation<UserEvent> getProducedType() {
                        return TypeInformation.of(UserEvent.class);
                    }
                });
    }

    private static final class ContentJoinFn
            extends BroadcastProcessFunction<UserEvent, ContentMeta, EnrichedEvent> implements Serializable {

        private final MapStateDescriptor<String, ContentMeta> descriptor;

        ContentJoinFn(MapStateDescriptor<String, ContentMeta> descriptor) {
            this.descriptor = descriptor;
        }

        @Override
        public void processElement(
                UserEvent value,
                ReadOnlyContext ctx,
                Collector<EnrichedEvent> out) throws Exception {
            ContentMeta meta = ctx.getBroadcastState(descriptor).get(value.getContentId());
            String category = meta == null ? null : meta.getCategory();
            out.collect(
                    new EnrichedEvent(
                            value.getUserId(),
                            value.getContentId(),
                            value.getEventType(),
                            value.getDwellTimeMs(),
                            value.getEventTimeMillis(),
                            category));
        }

        @Override
        public void processBroadcastElement(
                ContentMeta value, Context ctx, Collector<EnrichedEvent> out) throws Exception {
            ctx.getBroadcastState(descriptor).put(value.getContentId(), value);
        }
    }

    private static final class UserAcc implements Serializable {
        long clicks;
        long total;
        long dwellSum;
    }

    private static final class UserSessionAgg
            implements AggregateFunction<EnrichedEvent, UserAcc, UserAcc>, Serializable {

        @Override
        public UserAcc createAccumulator() {
            return new UserAcc();
        }

        @Override
        public UserAcc add(EnrichedEvent e, UserAcc acc) {
            acc.total += 1;
            if ("click".equalsIgnoreCase(e.getEventType())) {
                acc.clicks += 1;
            }
            acc.dwellSum += e.getDwellTimeMs();
            return acc;
        }

        @Override
        public UserAcc getResult(UserAcc acc) {
            return acc;
        }

        @Override
        public UserAcc merge(UserAcc a, UserAcc b) {
            a.clicks += b.clicks;
            a.total += b.total;
            a.dwellSum += b.dwellSum;
            return a;
        }
    }

    private static final class UserFeatureEmitter
            extends ProcessWindowFunction<UserAcc, FeatureMessage, String, TimeWindow>
            implements Serializable {

        @Override
        public void process(
                String userId,
                Context ctx,
                Iterable<UserAcc> sums,
                Collector<FeatureMessage> out) {
            UserAcc acc = sums.iterator().next();
            double clickRate = acc.total == 0 ? 0.0 : (double) acc.clicks / acc.total;
            double avgDwell =
                    acc.total == 0 ? 0.0 : (double) acc.dwellSum / acc.total;
            String computed =
                    Instant.ofEpochMilli(ctx.window().getEnd())
                            .atOffset(ZoneOffset.UTC)
                            .format(DateTimeFormatter.ISO_INSTANT);
            out.collect(new FeatureMessage(userId, "click_rate", clickRate, computed));
            out.collect(new FeatureMessage(userId, "avg_dwell_time", avgDwell, computed));
        }
    }

    private static final class ContentAcc implements Serializable {
        long views;
        long interactions;
    }

    private static final class ContentEngagementAgg
            implements AggregateFunction<EnrichedEvent, ContentAcc, ContentAcc>, Serializable {

        @Override
        public ContentAcc createAccumulator() {
            return new ContentAcc();
        }

        @Override
        public ContentAcc add(EnrichedEvent e, ContentAcc acc) {
            String t = e.getEventType();
            if (t == null) {
                return acc;
            }
            if ("view".equalsIgnoreCase(t)) {
                acc.views += 1;
            }
            if ("like".equalsIgnoreCase(t) || "share".equalsIgnoreCase(t)) {
                acc.interactions += 1;
            }
            return acc;
        }

        @Override
        public ContentAcc getResult(ContentAcc acc) {
            return acc;
        }

        @Override
        public ContentAcc merge(ContentAcc a, ContentAcc b) {
            a.views += b.views;
            a.interactions += b.interactions;
            return a;
        }
    }

    private static final class ContentFeatureEmitter
            extends ProcessWindowFunction<ContentAcc, FeatureMessage, String, TimeWindow>
            implements Serializable {

        @Override
        public void process(
                String contentId,
                Context ctx,
                Iterable<ContentAcc> sums,
                Collector<FeatureMessage> out) {
            ContentAcc acc = sums.iterator().next();
            double rate =
                    acc.views == 0 ? 0.0 : (double) acc.interactions / acc.views;
            String computed =
                    Instant.ofEpochMilli(ctx.window().getEnd())
                            .atOffset(ZoneOffset.UTC)
                            .format(DateTimeFormatter.ISO_INSTANT);
            out.collect(
                    new FeatureMessage(contentId, "engagement_rate", rate, computed));
        }
    }

    private static final class CountAgg
            implements AggregateFunction<EnrichedEvent, Long, Long>, Serializable {

        @Override
        public Long createAccumulator() {
            return 0L;
        }

        @Override
        public Long add(EnrichedEvent value, Long acc) {
            return acc + 1;
        }

        @Override
        public Long getResult(Long acc) {
            return acc;
        }

        @Override
        public Long merge(Long a, Long b) {
            return a + b;
        }
    }

    private static final class AffinityFeatureEmitter
            extends ProcessWindowFunction<Long, FeatureMessage, String, TimeWindow>
            implements Serializable {

        @Override
        public void process(
                String userCategoryKey,
                Context ctx,
                Iterable<Long> counts,
                Collector<FeatureMessage> out)
                throws Exception {
            int sep = userCategoryKey.indexOf('|');
            String userId =
                    sep > 0 ? userCategoryKey.substring(0, sep) : userCategoryKey;
            String category =
                    sep > 0 && sep + 1 < userCategoryKey.length()
                            ? userCategoryKey.substring(sep + 1)
                            : "";
            long c = counts.iterator().next();
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("category", category);
            payload.put("events", c);
            String computed =
                    Instant.ofEpochMilli(ctx.window().getEnd())
                            .atOffset(ZoneOffset.UTC)
                            .format(DateTimeFormatter.ISO_INSTANT);
            String json = OBJECT_MAPPER.writeValueAsString(payload);
            out.collect(
                    new FeatureMessage(
                            Objects.requireNonNull(userId),
                            "category_affinity_score",
                            json,
                            computed));
        }
    }

    private static final class JsonFeatureSerializer
            implements KafkaRecordSerializationSchema<FeatureMessage>, Serializable {

        private final String topic;

        JsonFeatureSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(
                FeatureMessage element, KafkaSinkContext context, Long timestamp) {
            try {
                byte[] key = element.featureStoreKey().getBytes(StandardCharsets.UTF_8);
                Map<String, Object> map = new LinkedHashMap<>();
                map.put("entity_id", element.getEntityId());
                map.put("feature_name", element.getFeatureName());
                map.put("feature_value", element.getFeatureValue());
                map.put("computed_at", element.getComputedAt());
                byte[] val = OBJECT_MAPPER.writeValueAsBytes(map);
                return new ProducerRecord<>(topic, null, timestamp, key, val);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    private static final class JsonMetricSerializer
            implements KafkaRecordSerializationSchema<MetricMessage>, Serializable {

        private final String topic;

        JsonMetricSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(
                MetricMessage element, KafkaSinkContext context, Long timestamp) {
            try {
                Map<String, Object> map = new LinkedHashMap<>();
                map.put("metric", element.getMetric());
                map.put("value", element.getValue());
                map.put("observed_at", element.getObservedAt());
                byte[] val = OBJECT_MAPPER.writeValueAsBytes(map);
                long ts =
                        timestamp != null
                                ? timestamp
                                : System.currentTimeMillis();
                return new ProducerRecord<>(topic, null, ts, null, val);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }
}
