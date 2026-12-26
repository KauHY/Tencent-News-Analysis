"""按新闻、行为的顺序，将 UTF-8 JSONL 逐行回放到 Kafka。"""

import argparse
import json
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError


def replay(producer, path, message_type, topic):
    sent = 0
    with path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
                if not isinstance(record, dict):
                    raise ValueError("消息必须为 JSON 对象")
                if message_type == "news" and "schema_version" not in record:
                    payload = record
                else:
                    if record.get("message_type") != message_type:
                        raise ValueError(f"message_type 必须为 {message_type}")
                    payload = record["payload"]
                news_id = payload["news_id"]
                if not isinstance(news_id, str) or not news_id.strip():
                    raise ValueError("news_id 必须是非空字符串")
                record_id = news_id
                if message_type == "event":
                    record_id = payload["event_id"]
                    if not isinstance(record_id, str) or not record_id.strip():
                        raise ValueError("event_id 必须是非空字符串")
                    if payload.get("event_type") not in ("like", "favorite", "share", "click"):
                        raise ValueError("event_type 必须为 like、favorite、share 或 click")

                metadata = producer.send(topic, key=news_id.strip().encode("utf-8"),
                                         value=line.strip().encode("utf-8")).get(timeout=15)
            except (ValueError, KeyError, TypeError, KafkaError) as exc:
                raise ValueError(f"{path} 第 {line_number} 行失败，本文件已确认 {sent} 条：{exc}") from exc

            sent += 1
            print(f"已写入 {metadata.topic}[{metadata.partition}] offset={metadata.offset} "
                  f"{message_type}_id={record_id}")
    return sent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", nargs="?", type=Path, help="行为 JSONL")
    parser.add_argument("--news", type=Path, help="先发送新闻 JSONL")
    parser.add_argument("--topic-suffix", default="", help="独立回放主题后缀，例如 .demo")
    parser.add_argument("--kafka", default="127.0.0.1:9092", help="Kafka broker 地址")
    args = parser.parse_args()
    if args.news is None and args.events is None:
        parser.error("至少提供一个新闻或行为文件")

    sent = 0
    try:
        producer = KafkaProducer(bootstrap_servers=args.kafka, acks="all", retries=3,
                                 max_block_ms=10000, request_timeout_ms=10000)
        try:
            if args.news is not None:
                sent += replay(producer, args.news, "news", "news_raw" + args.topic_suffix)
            if args.events is not None:
                sent += replay(producer, args.events, "event", "behavior_raw" + args.topic_suffix)
        finally:
            producer.close(timeout=5)
    except (OSError, ValueError, KafkaError) as exc:
        print(f"发送失败，先前文件合计已确认 {sent} 条：{exc}")
        return 1

    print(f"发送完成，Kafka 已确认 {sent} 条")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
