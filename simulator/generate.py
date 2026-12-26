"""用固定种子和 UTC 时间基准生成可重复回放的新闻、行为样本。"""

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


START = datetime(2026, 12, 5, 2, 30, tzinfo=timezone.utc)
SEED = 42
EVENT_TYPES = ("like", "favorite", "share", "click")


def utc(value):
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def envelope(message_type, payload, ingested_at=START):
    return {"schema_version": 1, "message_type": message_type,
            "ingested_at": utc(ingested_at), "payload": payload}


def synthetic_news(prefix):
    return envelope("news", {
        "news_id": f"{prefix}-news-001", "title": "  模拟新闻样本  ", "category": "AI",
        "like_count": 0, "favorite_count": None, "share_count": 3,
        "data_origin": "synthetic", "observed_at": utc(START), "source_url": None,
    })


def generate_events(prefix, news_ids, count, seed=SEED):
    rng = random.Random(seed)
    for index in range(count):
        moment = START + timedelta(seconds=rng.randrange(3600))
        yield envelope("event", {
            "event_id": f"{prefix}-evt-{index + 1:03d}",
            "news_id": rng.choice(news_ids),
            "event_type": rng.choice(EVENT_TYPES),
            "event_time": utc(moment),
            "data_origin": "synthetic",
        }, moment + timedelta(seconds=1))


def write_jsonl(path, records):
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for record in records:
            print(json.dumps(record, ensure_ascii=False), file=output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="新建样本目录")
    parser.add_argument("--prefix", default="week2-demo")
    parser.add_argument("--news", type=Path, help="引用已有的新闻 JSONL")
    parser.add_argument("--count", type=int, default=9)
    parser.add_argument("--seed", type=int, default=SEED)
    args = parser.parse_args()
    if args.count < 1 or not args.prefix.strip():
        parser.error("事件数须大于零且批次前缀不能为空")

    try:
        if args.news is None:
            news = [synthetic_news(args.prefix)]
        else:
            with args.news.open(encoding="utf-8") as source:
                news = [json.loads(line) for line in source if line.strip()]
        news_ids = list(dict.fromkeys(row.get("payload", row)["news_id"] for row in news))
        if not news_ids or any(not isinstance(item, str) or not item.strip() for item in news_ids):
            raise ValueError("新闻样本必须包含有效的 news_id")
        args.output.mkdir(parents=True)
        write_jsonl(args.output / "news.jsonl", news)
        write_jsonl(args.output / "events.jsonl",
                    generate_events(args.prefix, news_ids, args.count, args.seed))
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        parser.exit(1, f"生成样本失败：{exc}\n")


if __name__ == "__main__":
    main()
