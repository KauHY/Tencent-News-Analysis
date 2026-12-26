import argparse
import json
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError


def main():
    parser = argparse.ArgumentParser(description="将行为 JSONL 逐行发送到 Kafka")
    parser.add_argument("file", type=Path, help="events.jsonl 文件路径")
    parser.add_argument("--kafka", default="127.0.0.1:9092", help="Kafka broker 地址")
    args = parser.parse_args()

    sent = 0
    try:
        with args.file.open(encoding="utf-8") as source:
            producer = KafkaProducer(
                bootstrap_servers=args.kafka,
                acks="all",
                retries=3,
                max_block_ms=10000,
            )
            try:
                for line_number, line in enumerate(source, start=1):
                    if not line.strip():
                        continue

                    try:
                        record = json.loads(line)
                        if not isinstance(record, dict) or record.get("message_type") != "event":
                            raise ValueError("message_type 必须为 event")

                        payload = record["payload"]
                        news_id = payload["news_id"]
                        event_id = payload["event_id"]
                        if not isinstance(news_id, str) or not news_id.strip():
                            raise ValueError("payload.news_id 必须是非空字符串")
                        if not isinstance(event_id, str) or not event_id.strip():
                            raise ValueError("payload.event_id 必须是非空字符串")
                        if payload.get("event_type") not in ("like", "favorite", "share", "click"):
                            raise ValueError("payload.event_type 必须为 like、favorite、share 或 click")

                        metadata = producer.send(
                            "behavior_raw",
                            key=news_id.encode("utf-8"),
                            value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
                        ).get(timeout=15)
                    except (ValueError, KeyError, TypeError, KafkaError) as exc:
                        print(f"{args.file} 第 {line_number} 行失败，已确认 {sent} 条：{exc}")
                        return 1

                    sent += 1
                    print(
                        f"已写入 {metadata.topic}[{metadata.partition}] "
                        f"offset={metadata.offset} event_id={event_id}"
                    )
            finally:
                producer.close(timeout=5)
    except (OSError, KafkaError) as exc:
        print(f"无法读取文件或连接 Kafka：{exc}")
        return 1

    print(f"发送完成，Kafka 已确认 {sent} 条")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
