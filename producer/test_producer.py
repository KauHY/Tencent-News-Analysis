
import json
import uuid

from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["127.0.0.1:9092"],
    value_serializer=lambda value: json.dumps(
        value,
        ensure_ascii=False
    ).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8"),
    acks="all"
)

news = {
    "news_id": str(uuid.uuid4()),
    "title": "  Python发送的测试新闻  ",
    "category": "sports"
}

try:
    future = producer.send(
        topic="news_raw",
        key=news["news_id"],
        value=news
    )

    metadata = future.get(timeout=10)

    print("消息发送成功")
    print("Topic:", metadata.topic)
    print("Partition:", metadata.partition)
    print("Offset:", metadata.offset)

finally:
    producer.close()
