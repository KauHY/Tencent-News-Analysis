
import json

from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "news_clean",
    bootstrap_servers=["127.0.0.1:9092"],
    group_id="local-test-consumer",
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    )
)

print("正在监听清洗后的新闻数据...")

try:
    for message in consumer:
        print("Partition:", message.partition)
        print("Offset:", message.offset)
        print("Data:", message.value)

finally:
    consumer.close()
