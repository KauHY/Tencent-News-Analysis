import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectReader;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class NewsRawPreview {
    private static final OutputTag<String> BAD_JSON = new OutputTag<String>("bad-json") {};
    private static final ObjectReader JSON = new ObjectMapper()
            .reader()
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(30_000);
        env.getCheckpointConfig().setCheckpointStorage("file:///opt/flink/checkpoints");

        KafkaSource<RawRecord> source = KafkaSource.<RawRecord>builder()
                .setBootstrapServers("kafka:29092")
                .setTopics("news_raw", "behavior_raw")
                .setGroupId("flink-clean-v1")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new RawRecordDeserializer())
                .build();

        SingleOutputStreamOperator<String> valid = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Read raw Kafka topics")
                .uid("raw-kafka-source")
                .process(new ParseJson())
                .name("Parse raw JSON");

        valid.print("raw");
        valid.getSideOutput(BAD_JSON).printToErr("bad-json");
        env.execute("News raw preview");
    }

    public static class RawRecord {
        public String topic;
        public int partition;
        public long offset;
        public byte[] key;
        public byte[] value;

        public RawRecord() {}
    }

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

    private static class ParseJson extends ProcessFunction<RawRecord, String> {
        @Override
        public void processElement(RawRecord record, Context context, Collector<String> out) {
            String location = record.topic + "[" + record.partition + "] offset=" + record.offset;
            if (record.value == null || record.value.length == 0) {
                context.output(BAD_JSON, location + " EMPTY_VALUE");
                return;
            }

            try {
                JsonNode json = JSON.readTree(record.value);
                if (json == null || !json.isObject()) {
                    context.output(BAD_JSON, location + " EXPECTED_JSON_OBJECT");
                    return;
                }

                String key = record.key == null
                        ? null
                        : new String(record.key, StandardCharsets.UTF_8);
                out.collect(location + " key=" + key + " value=" + json);
            } catch (IOException invalidJson) {
                context.output(BAD_JSON, location + " INVALID_JSON");
            }
        }
    }
}