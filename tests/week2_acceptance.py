"""在独立 Kafka 主题上验收第二周，并保存偏移量与恢复证据。"""

import argparse
import json
import sys
import time
from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import requests
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from producer.send import replay
from simulator.generate import generate_events, synthetic_news, write_jsonl


INPUTS = ("news_raw", "behavior_raw")
OUTPUTS = ("news_clean", "behavior_clean", "news_error")


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def wait_for(description, probe, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(1)
    raise TimeoutError(f"等待超时：{description}")


class Acceptance:
    def __init__(self, args):
        self.args = args
        self.batch = "w2-" + uuid4().hex[:10]
        self.suffix = "." + self.batch
        self.job = None
        self.jar = None
        self.producer = None
        self.consumer = None
        self.session = requests.Session()
        self.evidence = {"batch": self.batch, "status": "running"}

    def api(self, method, path, **kwargs):
        response = self.session.request(method, self.args.flink.rstrip("/") + path,
                                        timeout=20, **kwargs)
        if not response.ok:
            raise RuntimeError(f"Flink {method} {path}: {response.status_code} {response.text}")
        return response.json() if response.content else None

    def get(self, path):
        return self.api("GET", "/jobs/" + self.job + path)

    def offsets(self):
        return self.consumer.end_offsets(self.partitions, timeout_ms=10000)

    def offset_evidence(self, offsets):
        return {f"{tp.topic}:{tp.partition}": value for tp, value in offsets.items()}

    def start(self, checkpoint=None):
        body = {"entryClass": "NewsRawPreview", "programArgsList":
                ["--topic-suffix", self.suffix, "--kafka", self.args.flink_kafka]}
        if checkpoint:
            body["savepointPath"] = checkpoint
        self.job = self.api("POST", f"/jars/{self.jar}/run", json=body)["jobid"]
        print(f"Flink 作业 {self.job}", flush=True)

        def running():
            state = self.get("")["state"]
            check(state not in {"FAILED", "CANCELED", "FINISHED"}, f"作业状态异常：{state}")
            return state == "RUNNING"

        wait_for("Flink 作业 RUNNING", running)

    def stop(self):
        self.api("PATCH", f"/jobs/{self.job}?mode=cancel")
        wait_for("测试作业取消", lambda: self.get("")["state"] == "CANCELED")
        self.job = None

    def duplicate_count(self):
        for vertex in self.get("")["vertices"]:
            path = f"/vertices/{vertex['id']}/subtasks/0/metrics"
            metrics = [item["id"] for item in self.get(path)
                       if item["id"].endswith(".duplicate_events")]
            if metrics:
                values = self.get(path + "?get=" + metrics[0])
                if values:
                    return int(values[0]["value"])
        return None

    def send(self, topic, key, value):
        if isinstance(value, dict):
            value = json.dumps(value, ensure_ascii=False).encode("utf-8")
        meta = self.producer.send(topic + self.suffix, key=key.encode("utf-8"),
                                  value=value).get(timeout=15)
        return meta.topic, meta.partition, meta.offset, key

    def output(self, label, before, counts):
        def ready():
            after = self.offsets()
            actual = tuple(sum(after[tp] - before[tp] for tp in self.partitions
                               if tp.topic == topic + self.suffix) for topic in OUTPUTS)
            check(all(a <= e for a, e in zip(actual, counts)),
                  f"{label} 输出超出预期（新闻、行为、异常）：{actual}，预期 {counts}")
            return after if actual == counts else None

        after = wait_for(label + "输出到账", ready)
        pending = {tp for tp in before if before[tp] < after[tp]}
        self.consumer.assign(list(pending))
        self.consumer.resume(*pending)
        for tp in pending:
            self.consumer.seek(tp, before[tp])
        records = {topic: [] for topic in OUTPUTS}
        deadline = time.monotonic() + 20
        while pending:
            check(time.monotonic() < deadline, f"{label} 回读超时：{pending}")
            for tp, rows in self.consumer.poll(timeout_ms=1000).items():
                for row in rows:
                    if row.offset < after[tp]:
                        records[tp.topic.removesuffix(self.suffix)].append({
                            "partition": row.partition, "offset": row.offset,
                            "key": row.key.decode() if row.key is not None else None,
                            "value": json.loads(row.value),
                        })
                if rows[-1].offset >= after[tp] - 1:
                    pending.discard(tp)
                    self.consumer.pause(tp)
        check(self.offsets() == after, f"{label} 回读期间出现额外输出")
        self.evidence[label] = {
            "counts": dict(zip(OUTPUTS, counts)),
            "before": self.offset_evidence(before), "after": self.offset_evidence(after),
            "records": records,
        }
        print(f"{label} 输出 {counts}", flush=True)
        return records

    def verify_events(self, rows, expected):
        by_id = {event["payload"]["event_id"]: event for event in expected}
        ids = Counter(row["value"]["payload"]["event_id"] for row in rows)
        check(ids == Counter(by_id.keys()), "有效事件 ID 存在遗漏或重复")
        for row in rows:
            payload = row["value"]["payload"]
            check(row["key"] == payload["news_id"], "行为 Kafka key 错误")
            actual = deepcopy(row["value"])
            expected = deepcopy(by_id[payload["event_id"]])
            for received, original, field in (
                    (actual, expected, "ingested_at"),
                    (actual["payload"], expected["payload"], "event_time")):
                text = received.pop(field)
                check(text.endswith("Z") and datetime.fromisoformat(text)
                      == datetime.fromisoformat(original.pop(field)), f"{field} UTC 时间错误")
            check(actual == expected, "行为清洗值与预期不同")

    def verify_errors(self, rows, expected):
        actual = {}
        for row in rows:
            error = row["value"]["payload"]
            location = (error["source_topic"], error["source_partition"],
                        error["source_offset"], error["original_key"])
            actual[location] = error["error_code"], error.get("error_detail")
            check(error["original_key"] == row["key"], "异常丢失原始 Kafka key")
            check(error["raw_message"] and "private-marker" not in error["raw_message"],
                  "异常原文未按预期脱敏")
        check(actual == expected, f"错误码或来源偏移量不一致：{actual}")

    def run(self):
        overview = self.api("GET", "/overview")
        self.evidence["cluster"] = {k: overview[k] for k in
                                    ("flink-version", "taskmanagers", "slots-total", "slots-available")}
        admin = KafkaAdminClient(bootstrap_servers=self.args.kafka)
        try:
            names = [name + self.suffix for name in INPUTS + OUTPUTS]
            admin.create_topics([NewTopic(name, 3, 1) for name in names])
            self.evidence["base_topics"] = admin.describe_topics(list(INPUTS + OUTPUTS))
            test_topics = admin.describe_topics(names)
            self.evidence["test_topics"] = test_topics
            for topic in self.evidence["base_topics"] + test_topics:
                name = topic.get("name", topic.get("topic"))
                check(topic["error_code"] == 0 and len(topic["partitions"]) > 0,
                      f"主题不可用：{name}")
                check(all(p.get("leader_id", p.get("leader", -1)) >= 0 for p in topic["partitions"]),
                      f"主题分区没有 Leader：{name}")
        finally:
            admin.close()

        self.consumer = KafkaConsumer(bootstrap_servers=self.args.kafka, group_id=None,
                                      enable_auto_commit=False)
        self.partitions = [TopicPartition(name + self.suffix, partition)
                           for name in OUTPUTS for partition in range(3)]
        self.producer = KafkaProducer(bootstrap_servers=self.args.kafka, acks="all", retries=3,
                                      max_block_ms=10000, request_timeout_ms=10000)
        with self.args.jar.open("rb") as jar:
            result = self.api("POST", "/jars/upload",
                              files={"jarfile": (self.args.jar.name, jar, "application/java-archive")})
        self.jar = result["filename"].rsplit("/", 1)[-1]
        self.start()
        self.evidence["initial_job"] = self.job

        news = synthetic_news(self.batch)
        news_id = news["payload"]["news_id"]
        event_file = self.args.report.with_suffix(".events.jsonl")
        news_file = self.args.report.with_suffix(".news.jsonl")
        smoke_events = list(generate_events(self.batch + "-smoke", [news_id], 9))
        write_jsonl(news_file, [news])
        write_jsonl(event_file, smoke_events)
        before = self.offsets()
        sent = replay(self.producer, news_file, "news", "news_raw" + self.suffix)
        sent += replay(self.producer, event_file, "event", "behavior_raw" + self.suffix)
        check(sent == 10, "首轮应回放 10 条")
        raw_partitions = [TopicPartition("news_raw" + self.suffix, index) for index in range(3)]
        raw_offsets = self.consumer.end_offsets(raw_partitions, timeout_ms=10000)
        written = [tp for tp, offset in raw_offsets.items() if offset == 1]
        check(len(written) == 1 and sum(raw_offsets.values()) == 1, "原始新闻偏移量不符")
        raw_partition = written[0]
        self.consumer.assign([raw_partition])
        self.consumer.seek(raw_partition, 0)
        raw_rows = wait_for("按偏移量回读源新闻",
                            lambda: self.consumer.poll(timeout_ms=1000).get(raw_partition))
        raw = raw_rows[0]
        check(raw.key.decode() == news_id and json.loads(raw.value) == news, "源新闻回读不一致")
        self.evidence["raw_news_readback"] = {
            "topic": raw.topic, "partition": raw.partition, "offset": raw.offset,
            "key": raw.key.decode(), "value": json.loads(raw.value),
        }
        result = self.output("smoke", before, (1, 9, 0))
        clean = result["news_clean"][0]
        payload = clean["value"]["payload"]
        check(clean["key"] == news_id and payload["category"] == "technology"
              and payload["raw_category"] == "AI" and payload["title"] == "模拟新闻样本"
              and payload["like_count"] == 0 and payload["favorite_count"] is None
              and payload["data_origin"] == "synthetic", "版本化新闻清洗错误")
        self.verify_events(result["behavior_clean"], smoke_events)

        before = self.offsets()
        legacy = self.batch + "-legacy"
        self.send("news_raw", legacy, {"news_id": legacy, "title": " 新闻 ", "category": "房产"})
        self.send("news_raw", news_id, {"news_id": news_id, "title": " 快照 ", "category": "NBA",
                                        "like_count": 4, "favorite_count": 0, "share_count": None})
        self.send("news_raw", news_id, news)
        expected_errors = {}
        sample = list(generate_events(self.batch, [news_id], 101))
        for index, (code, detail) in enumerate([
                ("INVALID_JSON", None), ("UNSUPPORTED_VERSION", None), ("INVALID_FIELD", "event_id"),
                ("INVALID_EVENT_TYPE", None), ("INVALID_EVENT_TIME", None)]):
            value = deepcopy(sample[0])
            value["payload"]["private-marker"] = "private-marker"
            if index == 0:
                value = b'{"private-marker":'
            elif index == 1:
                value["schema_version"] = 99
            elif index == 2:
                del value["payload"]["event_id"]
            elif index == 3:
                value["payload"]["event_type"] = "invalid"
            else:
                value["payload"]["event_time"] = "2026-12-05T02:31:00"
            expected_errors[self.send("behavior_raw", news_id, value)] = code, detail
        sample[1]["payload"]["event_time"] = sample[0]["payload"]["event_time"]
        for event in sample[:100]:
            self.send("behavior_raw", news_id, event)
        self.replay_duplicates(news_id, sample)
        wait_for("重复计数达到 10", lambda: self.duplicate_count() == 10)
        self.evidence["initial_duplicate_count"] = self.duplicate_count()

        result = self.output("batch_115", before, (3, 100, 5))
        self.verify_events(result["behavior_clean"], sample[:100])
        self.verify_errors(result["news_error"], expected_errors)
        cleaned_news = {row["value"]["payload"]["category"]: row["value"] for row in result["news_clean"]}
        old = cleaned_news["real_estate"]
        check(old["ingested_at"] is None and old["payload"]["legacy_format"]
              and old["payload"]["data_origin"] is None and old["payload"]["observed_at"] is None
              and all(old["payload"][field] is None for field in
                      ("like_count", "favorite_count", "share_count")), "旧新闻缺失值处理错误")
        check(cleaned_news["sports"]["payload"]["like_count"] == 4, "旧快照累计量未保留")

        timestamp = int(time.time() * 1000)

        def completed():
            checkpoint = self.get("/checkpoints")["latest"]["completed"]
            if checkpoint and checkpoint["trigger_timestamp"] >= timestamp:
                return checkpoint
            return None

        checkpoint = wait_for("处理完毕后的 checkpoint", completed)
        self.evidence["checkpoint"] = checkpoint
        self.stop()
        self.start(checkpoint["external_path"])
        self.evidence["restored_job"] = self.job
        restored = self.get("/checkpoints")["latest"]["restored"]
        check(restored and restored["external_path"] == checkpoint["external_path"],
              f"恢复路径不匹配：{restored}")
        self.evidence["restored"] = restored

        before = self.offsets()
        self.replay_duplicates(news_id, sample)
        wait_for("恢复后重复计数达到 10", lambda: self.duplicate_count() == 10)
        self.evidence["restored_duplicate_count"] = self.duplicate_count()
        self.output("restored_duplicates", before, (0, 0, 0))

        conflict = deepcopy(sample[0])
        payload = conflict["payload"]
        payload["event_type"] = "click" if payload["event_type"] != "click" else "share"
        location = self.send("behavior_raw", news_id, conflict)
        self.send("behavior_raw", news_id, sample[-1])
        result = self.output("conflict_and_new", before, (0, 1, 1))
        self.verify_events(result["behavior_clean"], sample[-1:])
        self.verify_errors(result["news_error"], {location: ("EVENT_ID_CONFLICT", None)})

        before = self.offsets()
        bad_count = deepcopy(news)
        bad_count["payload"]["share_count"] = -1
        bad_origin = deepcopy(sample[-1])
        bad_origin["payload"]["data_origin"] = "public_snapshot"
        bad_ingest = deepcopy(sample[-1])
        bad_ingest["ingested_at"] = "2026-12-05"
        invalid = {
            self.send("news_raw", news_id, sample[-1]): ("MESSAGE_TYPE_MISMATCH", None),
            self.send("news_raw", news_id, bad_count): ("INVALID_COUNT", "share_count"),
            self.send("behavior_raw", news_id, bad_origin): ("INVALID_DATA_ORIGIN", None),
            self.send("behavior_raw", news_id, bad_ingest): ("INVALID_INGESTED_AT", None),
        }
        result = self.output("validation_edges", before, (0, 0, 4))
        self.verify_errors(result["news_error"], invalid)

    def replay_duplicates(self, news_id, sample):
        for index, event in enumerate(sample[:10]):
            duplicate = deepcopy(event)
            duplicate["ingested_at"] = "2026-12-06T02:30:00Z"
            # 相同事件时刻用非 UTC 偏移表达，清洗后仍应判重。
            if index == 0:
                clock = datetime.fromisoformat(duplicate["payload"]["event_time"])
                duplicate["payload"]["event_time"] = clock.astimezone(
                    timezone(timedelta(hours=8))).isoformat(timespec="milliseconds")
            self.send("behavior_raw", news_id, duplicate)

    def close(self):
        if self.job:
            self.stop()
        if self.jar:
            self.api("DELETE", f"/jars/{self.jar}")
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.close(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument("--kafka", default="127.0.0.1:9092")
    parser.add_argument("--flink", default="http://127.0.0.1:8081")
    parser.add_argument("--flink-kafka", default="kafka:29092")
    args = parser.parse_args()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    acceptance = Acceptance(args)
    try:
        acceptance.run()
        acceptance.evidence["status"] = "passed"
    except Exception as exc:
        acceptance.evidence.update(status="failed", error=str(exc))
        raise
    finally:
        args.report.write_text(json.dumps(acceptance.evidence, indent=2, ensure_ascii=False) + "\n",
                               encoding="utf-8")
        acceptance.close()
    print(f"验收通过，记录已保存至 {args.report}")


if __name__ == "__main__":
    main()
