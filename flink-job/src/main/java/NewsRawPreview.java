import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Set;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.metrics.Counter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectReader;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

// Flink 清洗作业。读取 Kafka 的新闻和行为，将合规新闻、首次出现的行为和异常分别写回 Kafka。
// 阅读时可以先看 main 中的处理流程，再看 ParseJson 和 DeduplicateEvents 的具体规则。
public class NewsRawPreview {
    // 侧输出是主数据流旁边的分支。这里用标签取出待去重的行为和异常，主流保留新闻。
    private static final OutputTag<RoutedMessage> EVENTS =
            new OutputTag<RoutedMessage>("events") {};
    private static final OutputTag<RoutedMessage> ERRORS =
            new OutputTag<RoutedMessage>("errors") {};
    private static final ObjectMapper MAPPER = new ObjectMapper();
    // 每条 Kafka 消息只允许一个 JSON 值，后面再拼一段 JSON 也会按解析失败处理。
    private static final ObjectReader JSON = MAPPER
            .reader()
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);


    // 映射键与 crawler/tencent_news.py 的 CHANNELS 一一对应，顺序也保持一致。
    // 要闻和热问是综合栏目，归入 other。
    private static final Map<String, String> NEWS_CATEGORIES = Map.ofEntries(
            Map.entry("要闻", "other"),
            Map.entry("科技", "technology"),
            Map.entry("财经", "finance"),
            Map.entry("AI", "technology"),
            Map.entry("热问", "other"),
            Map.entry("教育", "education"),
            Map.entry("国际", "world"),
            Map.entry("军事", "military"),
            Map.entry("娱乐", "entertainment"),
            Map.entry("电视剧", "entertainment"),
            Map.entry("体育", "sports"),
            Map.entry("NBA", "sports"),
            Map.entry("汽车", "automotive"),
            Map.entry("房产", "real_estate"),
            Map.entry("科学", "technology"));

    // 清洗单条新闻快照。保留原频道，生成标准板块，并校验点赞、收藏和转发的累计值。
    private static ObjectNode cleanNews(JsonNode input) {
        String newsId = requireText(input, "news_id");
        String title = requireText(input, "title");
        String rawCategory = requireText(input, "category");

        ObjectNode result = input.deepCopy();
        result.put("news_id", newsId);
        result.put("title", title);
        result.put("raw_category", rawCategory);
        // 预设范围外的历史输入保留 raw_category，统一归入 other。
        result.put("category", NEWS_CATEGORIES.getOrDefault(rawCategory, "other"));

        // 页面明确显示的 0 有实际含义。缺失计数保留为 null，非整数或负数进入异常流。
        for (String field : new String[]{"like_count", "favorite_count", "share_count"}) {
            JsonNode count = input.get(field);
            if (count == null || count.isNull()) {
                result.putNull(field);
            } else if (!count.isIntegralNumber() || count.bigIntegerValue().signum() < 0) {
                throw new IllegalArgumentException("INVALID_COUNT " + field);
            }
        }

        return result;
    }

    // 检查必填文本，去掉首尾空白。校验失败时带上错误码和字段名，交给上层统一分流。
    private static String requireText(JsonNode input, String field) {
        JsonNode value = input.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("INVALID_FIELD " + field);
        }
        return value.textValue().strip();
    }

    private static final Set<String> EVENT_TYPES =
        Set.of("like", "favorite", "share", "click");

    // 校验 v1 消息的外层格式，确认消息类型符合来源主题，再取出业务数据 payload。
    private static ObjectNode requireEnvelope(JsonNode input, String expectedType) {
        JsonNode version = input.path("schema_version");
        if (!version.isIntegralNumber()
                || !version.canConvertToInt()
                || version.intValue() != 1) {
            throw new IllegalArgumentException("UNSUPPORTED_VERSION");
        }
        if (!expectedType.equals(input.path("message_type").asText())) {
            throw new IllegalArgumentException("MESSAGE_TYPE_MISMATCH");
        }

        JsonNode payload = input.path("payload");
        if (!payload.isObject()) {
            throw new IllegalArgumentException("INVALID_PAYLOAD");
        }
        return (ObjectNode) payload;
    }

    // 统一带时区的时间。例如北京时间 10:30 和 UTC 02:30 表示同一时刻，标准化后的值相同。
    private static String utcTime(JsonNode node, String field, String errorCode) {
        try {
            return OffsetDateTime.parse(requireText(node, field)).toInstant().toString();
        } catch (DateTimeParseException | IllegalArgumentException ex) {
            throw new IllegalArgumentException(errorCode);
        }
    }

    // 校验模拟行为的 ID、类型和来源。event_time 是行为发生时间，ingested_at 是投递时间。
    private static ObjectNode cleanEvent(JsonNode input) {
        ObjectNode payload = requireEnvelope(input, "event").deepCopy();

        payload.put("event_id", requireText(payload, "event_id"));
        payload.put("news_id", requireText(payload, "news_id"));
        if (!EVENT_TYPES.contains(payload.path("event_type").asText())) {
            throw new IllegalArgumentException("INVALID_EVENT_TYPE");
        }
        if (!"synthetic".equals(payload.path("data_origin").asText())) {
            throw new IllegalArgumentException("INVALID_DATA_ORIGIN");
        }
        payload.put("event_time", utcTime(payload, "event_time", "INVALID_EVENT_TIME"));

        ObjectNode result = input.deepCopy();
        result.put("ingested_at", utcTime(input, "ingested_at", "INVALID_INGESTED_AT"));
        result.set("payload", payload);
        return result;
    }

    // 兼容历史扁平新闻和 v1 新闻，统一生成 v1 输出，便于下游按同一种结构读取。
    private static ObjectNode newsMessage(JsonNode input) {
        boolean versioned = input.has("schema_version") || input.has("message_type")
                || input.has("payload") || input.has("ingested_at");
        ObjectNode payload = cleanNews(versioned ? requireEnvelope(input, "news") : input);
        String ingestedAt = versioned
                ? utcTime(input, "ingested_at", "INVALID_INGESTED_AT")
                : null;
        if (!versioned) {
            // 旧消息没记录的采集时间和来源留空，用 legacy_format 标记。
            payload.put("legacy_format", true);
            payload.putNull("data_origin");
            payload.putNull("observed_at");
            payload.putNull("source_url");
        } else {
            if (payload.hasNonNull("observed_at")) {
                payload.put("observed_at", utcTime(payload, "observed_at", "INVALID_OBSERVED_AT"));
            }
            if (payload.hasNonNull("data_origin")
                    && !Set.of("public_snapshot", "synthetic").contains(payload.path("data_origin").asText())) {
                throw new IllegalArgumentException("INVALID_DATA_ORIGIN");
            }
        }
        ObjectNode envelope = versioned ? input.deepCopy() : MAPPER.createObjectNode();
        envelope.put("schema_version", 1);
        envelope.put("message_type", "news");
        envelope.put("ingested_at", ingestedAt);
        envelope.set("payload", payload);
        return envelope;
    }

    // 将解析、校验和去重冲突转换成统一的异常消息。用主题、分区、偏移量定位 Kafka 原记录。
    private static RoutedMessage errorMessage(RawRecord raw, String reason) {
        String processedAt = Instant.now().toString();
        String originalKey = raw.key == null ? null : new String(raw.key, StandardCharsets.UTF_8);
        ObjectNode envelope = MAPPER.createObjectNode();
        envelope.put("schema_version", 1);
        envelope.put("message_type", "error");
        envelope.put("ingested_at", processedAt);
        ObjectNode payload = envelope.putObject("payload");
        payload.put("source_topic", raw.topic);
        payload.put("source_partition", raw.partition);
        payload.put("source_offset", raw.offset);
        payload.put("original_key", originalKey);
        int separator = reason.indexOf(' ');
        payload.put("error_code", separator < 0 ? reason : reason.substring(0, separator));
        if (separator >= 0) {
            payload.put("error_detail", reason.substring(separator + 1));
        }
        payload.put("processed_at", processedAt);
        payload.put("raw_message", redactedMessage(raw.value));
        return new RoutedMessage(raw, originalKey, envelope);
    }

    // 只保留协议字段的类型。自由文本、字段值和未知字段名都可能含敏感信息。
    private static String redactedMessage(byte[] value) {
        if (value == null || value.length == 0) {
            return null;
        }
        try {
            JsonNode parsed = JSON.readTree(value);
            ObjectNode summary = MAPPER.createObjectNode();
            redactFields(parsed, summary, "schema_version", "message_type", "ingested_at", "payload",
                    "news_id", "title", "category", "like_count", "favorite_count", "share_count");
            if (parsed != null && parsed.path("payload").isObject()) {
                redactFields(parsed.path("payload"), summary.putObject("payload"), "event_id", "news_id",
                        "event_type", "event_time", "data_origin", "title", "category", "observed_at",
                        "source_url", "like_count", "favorite_count", "share_count");
            }
            return summary.toString();
        } catch (IOException ignored) {
            return "[invalid JSON redacted]";
        }
    }

    private static void redactFields(JsonNode input, ObjectNode output, String... fields) {
        if (input == null) {
            return;
        }
        for (String field : fields) {
            if (input.has(field)) {
                output.put(field, input.get(field).getNodeType().name());
            }
        }
    }

    // 为指定输出主题创建写入器。key 和 JSON 都以 UTF-8 编码，故障恢复时允许重复投递。
    private static KafkaSink<RoutedMessage> kafkaSink(String broker, String topic) {
        return KafkaSink.<RoutedMessage>builder()
                .setBootstrapServers(broker)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer((message, context, timestamp) -> {
                    byte[] key = message.key == null
                            ? null : message.key.getBytes(StandardCharsets.UTF_8);
                    byte[] value = message.json.getBytes(StandardCharsets.UTF_8);
                    return new ProducerRecord<byte[], byte[]>(topic, key, value);
                })
                .build();
    }

    public static void main(String[] args) throws Exception {
        // 测试时可用主题后缀隔离输入、输出和消费组。省略后缀时使用默认业务主题。
        var parameters = org.apache.flink.api.java.utils.ParameterTool.fromArgs(args);
        String suffix = parameters.get("topic-suffix", "");
        String broker = parameters.get("kafka", "kafka:29092");
        String newsTopic = "news_raw" + suffix;
        String behaviorTopic = "behavior_raw" + suffix;
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        // 每 30 秒保存一次 Kafka 读取位置和去重状态。取消作业后保留外部检查点，供后续恢复。
        env.enableCheckpointing(30_000);
        env.getCheckpointConfig().setCheckpointStorage("file:///opt/flink/checkpoints");
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
        org.apache.flink.configuration.ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        // 同一个 Kafka Source 订阅新闻与行为。首次从最早可用位置读取，从检查点恢复时沿用保存的位置。
        KafkaSource<RawRecord> source = KafkaSource.<RawRecord>builder()
                .setBootstrapServers(broker)
                .setTopics(newsTopic, behaviorTopic)
                .setGroupId("flink-clean-v1" + suffix)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new RawRecordDeserializer())
                .build();

        // 解析算子把合法新闻留在主流，合法行为和异常放入各自的侧输出。
        SingleOutputStreamOperator<RoutedMessage> validNews = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Read raw Kafka topics")
                .uid("raw-kafka-source")
                .process(new ParseJson(behaviorTopic))
                .name("Parse raw JSON");

        // 按 event_id 分组，让相同 ID 查询同一份去重状态。稳定的算子 UID 让 Flink 恢复时能找到这份状态。
        SingleOutputStreamOperator<RoutedMessage> uniqueEvents = validNews
                .getSideOutput(EVENTS)
                .keyBy(message -> message.eventId)
                .process(new DeduplicateEvents())
                .uid("deduplicate-events-v1");
        validNews.sinkTo(kafkaSink(broker, "news_clean" + suffix)).uid("news-clean-sink");
        uniqueEvents.sinkTo(kafkaSink(broker, "behavior_clean" + suffix)).uid("behavior-clean-sink");

        // 解析阶段的坏消息和去重阶段的 ID 冲突合并后写入 news_error。
        var errors = validNews.getSideOutput(ERRORS)
                .union(uniqueEvents.getSideOutput(ERRORS));
        errors.sinkTo(kafkaSink(broker, "news_error" + suffix)).uid("news-error-sink");
        env.execute("News Kafka cleaning" + suffix);
    }

    // 刚从 Kafka 读到的数据。保留原始字节、key 和来源位置，方便后续解析与排查。
    public static class RawRecord {
        public String topic;
        public int partition;
        public long offset;
        public byte[] key;
        public byte[] value;

        public RawRecord() {}
    }

    // 只把 Kafka 记录转成 RawRecord。JSON 解析交给 ParseJson，单条坏消息可以在那里单独处理。
    private static class RawRecordDeserializer
            implements KafkaRecordDeserializationSchema<RawRecord> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> input, Collector<RawRecord> out) {
            RawRecord record = new RawRecord();
            record.topic = input.topic();
            record.partition = input.partition();
            record.offset = input.offset();
            record.key = input.key();
            record.value = input.value();
            out.collect(record);
        }

        @Override
        public TypeInformation<RawRecord> getProducedType() {
            return TypeInformation.of(RawRecord.class);
        }
    }

    // 流转中的消息包含输出 key、清洗后的 JSON 和 Kafka 来源。仅行为消息需要填写去重字段。
    public static class RoutedMessage {
        public RawRecord raw;
        public String key;
        public String json;
        public String eventId;
        public String eventContent;

        public RoutedMessage() {}

        public RoutedMessage(RawRecord raw, String key, ObjectNode envelope) {
            this.raw = raw;
            this.key = key;
            json = envelope.toString();
        }

        public static RoutedMessage event(RawRecord raw, ObjectNode event) {
            JsonNode payload = event.path("payload");
            RoutedMessage message = new RoutedMessage(raw, payload.path("news_id").asText(), event);
            message.eventId = payload.path("event_id").asText();
            // 同一事件重投时 ingested_at 可能变化，比较内容只使用新闻 ID、行为类型、发生时间和数据来源。
            message.eventContent = event.arrayNode()
                    .add(message.key)
                    .add(payload.path("event_type").asText())
                    .add(payload.path("event_time").asText())
                    .add(payload.path("data_origin").asText())
                    .toString();
            return message;
        }
    }

    // 每个 event_id 有一份独立的 ValueState，用来记住第一次接收时的业务内容。
    private static class DeduplicateEvents
            extends KeyedProcessFunction<String, RoutedMessage, RoutedMessage> {
        private transient ValueState<String> seen;
        private transient Counter duplicateEvents;

        @Override
        public void open(Configuration parameters) throws Exception {
            // 重复次数是运行指标。检查点保存的是 seen 去重状态，恢复后的新作业会重新计数。
            duplicateEvents = getRuntimeContext().getMetricGroup().counter("duplicate_events");
            ValueStateDescriptor<String> descriptor =
                    new ValueStateDescriptor<>("seen-event-content", String.class);
            // 状态从写入时起保留七天。读取或遇到重复事件时，过期时间不会延长。
            descriptor.enableTimeToLive(
                    StateTtlConfig.newBuilder(Duration.ofDays(7))
                            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                            .build());
            seen = getRuntimeContext().getState(descriptor);
        }

        @Override
        public void processElement(RoutedMessage message, Context context,
                                   Collector<RoutedMessage> out) throws Exception {
            // 首次出现就保存并放行。内容相同只计数，内容冲突则输出异常并保留第一次的内容。
            String previous = seen.value();
            if (previous == null) {
                seen.update(message.eventContent);
                out.collect(message);
            } else if (previous.equals(message.eventContent)) {
                duplicateEvents.inc();
            } else {
                context.output(ERRORS, errorMessage(message.raw,
                        "EVENT_ID_CONFLICT"));
            }
        }
    }

    // 逐条检查消息，按来源主题选择校验规则，并决定走主流还是侧输出。
    private static class ParseJson extends ProcessFunction<RawRecord, RoutedMessage> {
        private final String behaviorTopic;

        ParseJson(String behaviorTopic) {
            this.behaviorTopic = behaviorTopic;
        }

        @Override
        public void processElement(RawRecord record, Context context, Collector<RoutedMessage> out) {
            if (record.value == null || record.value.length == 0) {
                context.output(ERRORS, errorMessage(record, "EMPTY_VALUE"));
                return;
            }

            try {
                JsonNode json = JSON.readTree(record.value);
                if (json == null || !json.isObject()) {
                    context.output(ERRORS, errorMessage(record, "EXPECTED_JSON_OBJECT"));
                    return;
                }

                if (behaviorTopic.equals(record.topic)) {
                    context.output(EVENTS, RoutedMessage.event(record, cleanEvent(json)));
                    return;
                }

                ObjectNode news = newsMessage(json);
                out.collect(new RoutedMessage(record, news.path("payload").path("news_id").asText(), news));
            // 解析错误和字段校验错误都转为异常记录，后续消息继续处理。
            } catch (IOException invalidJson) {
                context.output(ERRORS, errorMessage(record, "INVALID_JSON"));
            } catch (IllegalArgumentException invalidMessage) {
                context.output(ERRORS, errorMessage(record, invalidMessage.getMessage()));
            }
        }
    }
}
