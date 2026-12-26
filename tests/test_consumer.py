"""按分区和偏移量查看三类 Flink 输出。"""

import argparse
import json

from kafka import KafkaConsumer


TOPICS = ("news_clean", "behavior_clean", "news_error")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topics", nargs="*", help="要查看的输出主题，默认全部")
    parser.add_argument("--topic-suffix", default="", help="独立主题后缀")
    parser.add_argument("--kafka", default="127.0.0.1:9092")
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--timeout-ms", type=int, default=-1)
    args = parser.parse_args()
    topics = args.topics or TOPICS
    if any(topic not in TOPICS for topic in topics):
        parser.error("输出主题为 news_clean、behavior_clean 或 news_error")
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("--max-messages 必须大于 0")

    consumer = KafkaConsumer(
        *(topic + args.topic_suffix for topic in topics),
        bootstrap_servers=args.kafka,
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=args.timeout_ms,
    )
    try:
        for index, message in enumerate(consumer, 1):
            value = json.loads(message.value)
            key = message.key.decode("utf-8", errors="replace") if message.key is not None else None
            print(f"{message.topic}[{message.partition}] offset={message.offset} key={key!r} "
                  f"{json.dumps(value, ensure_ascii=False)}")
            if index == args.max_messages:
                break
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
