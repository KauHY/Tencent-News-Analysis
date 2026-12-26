"""从腾讯网指定频道采集一轮新闻。运行 python crawler/tencent_news.py --help。"""

import argparse
import json
import logging
import re
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from urllib.parse import urljoin, urlsplit
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup
from kafka import KafkaProducer
from kafka.errors import KafkaError


NEWS = "https://news.qq.com"
# 腾讯网截图中的频道名称及其新闻入口
CHANNELS = {
    "要闻": "/",
    "科技": "/ch/tech/",
    "财经": "/ch/finance/",
    "AI": "/ch/fx",
    "热问": "/ch/qa",
    "教育": "/ch/edu/",
    "国际": "/ch/world/",
    "军事": "/ch/milite/",
    "娱乐": "/ch/ent/",
    "电视剧": "https://v.qq.com/channel/tv/?ptag=qqnews",
    "体育": "/ch/sports/",
    "NBA": "/ch/nba/",
    "汽车": "/ch/auto/",
    "房产": "/ch/house/",
    "科学": "/ch/kepu/",
}
QA_FEED = ("https://i.news.qq.com/web_feed/getHotQaChannelRankList"
           "?rank_id=thing_hot_rank_qa_channel_realtime&page=0&size=15&id_hash=")
ARTICLE = re.compile(r"https://news\.qq\.com/rain/a/([A-Za-z0-9]+)/*")
AGENT = "TencentNewsTeachingCrawler"


class PublicPages:
    def __init__(self, session):
        self.session = session
        session.headers["User-Agent"] = AGENT + "/1.0"
        self.rules = {}
        self.blocked_hosts = set()
        self.next_request = 0

    def request(self, url, delay=1):
        time.sleep(max(0, self.next_request - time.monotonic()))
        self.next_request = time.monotonic() + max(1, delay)
        return self.session.get(url, timeout=(5, 15), allow_redirects=False)

    def get(self, url):
        host = urlsplit(url).netloc
        if host in self.blocked_hosts:
            raise ValueError(f"{host} 已限制访问，本轮停止请求该站")
        if host not in self.rules:
            policy = self.request(f"https://{host}/robots.txt")
            parser = RobotFileParser()
            if policy.status_code in (404, 410):
                parser.allow_all = True
            elif policy.status_code == 200:
                parser.parse(policy.text.splitlines())
            else:
                raise ValueError(f"{host} robots.txt 返回 {policy.status_code}")
            self.rules[host] = parser
        parser = self.rules[host]
        if not parser.can_fetch(AGENT, url):
            raise ValueError(f"robots.txt 限制访问 {urlsplit(url).path}")
        response = self.request(url, parser.crawl_delay(AGENT) or 1)
        if response.status_code in (403, 429):
            self.blocked_hosts.add(host)
        if response.status_code != 200:
            raise ValueError(f"HTTP {response.status_code} {url}")
        return response


def structured_data(page):
    for tag in page.select('script[type="application/ld+json"]'):
        try:
            obj = json.loads(tag.get_text())
        except ValueError:
            continue
        if isinstance(obj, dict):
            yield obj


def channel_ids(client, name):
    url = urljoin(NEWS, CHANNELS[name])
    page = BeautifulSoup(client.get(url).content, "html.parser")
    links = []
    for obj in structured_data(page):
        if obj.get("@type") == "CollectionPage" and obj.get("name") == f"腾讯网-{name}":
            links.extend(row.get("url") for row in obj["mainEntity"]["itemListElement"])
    if not links and name in ("热问", "电视剧"):
        links.extend(a["href"] for a in page.select("main a[href], #app a[href]"))
    ids = []
    for link in links:
        match = ARTICLE.fullmatch(urljoin(url, (link or "").split("?")[0]))
        if match:
            ids.append(match[1])
    if not ids and name == "热问":
        feed = client.get(QA_FEED).json()
        for group in feed["data"]["article_info"]["articles"]:
            ids.extend(item["id"] for item in group.get("sub_item", [])
                       if re.fullmatch(r"[A-Za-z0-9]+", item.get("id", "")))
    return list(dict.fromkeys(ids))


def public_count(*values):
    """返回首个公开的非负整数，缺失时保留空值。"""
    for value in values:
        if type(value) is int and value >= 0:
            return value
        if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
            return int(value)
    return None


def article_record(client, news_id, primary):
    url = f"{NEWS}/rain/a/{news_id}"
    page = BeautifulSoup(client.get(url).content, "html.parser")
    data = {}
    for tag in page.select("script"):
        script = (tag.string or "").lstrip()
        prefix = re.match(r"window\.DATA\s*=\s*", script)
        if prefix:
            data = json.JSONDecoder().raw_decode(script[prefix.end():])[0]
            break
    if news_id not in (data.get("article_id"), data.get("cmsId")) or not data.get("title"):
        raise ValueError("缺少匹配的文章标识或标题")
    schema = next(structured_data(page), {})
    if schema.get("@type") == "CollectionPage" or schema.get("mainEntity", {}).get("@type") == "ItemList":
        raise ValueError("专题索引页")
    # interationCount 是腾讯详情页使用的字段拼写。
    counts = data.get("interationCount")
    if not isinstance(counts, dict):
        counts = {}
    return {
        "news_id": news_id,
        "title": data["title"],
        "category": primary,
        "like_count": public_count(counts.get("like")),
        "favorite_count": public_count(counts.get("collect")),
        "share_count": public_count(counts.get("share")),
        "source_url": url,
        "observed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "data_origin": "public_snapshot",
    }


def crawl(client, channels, limit, emit):
    membership = {}
    failed = False
    for name in channels:
        try:
            ids = channel_ids(client, name)
            if not ids:
                raise ValueError("入口未列出可采集的新闻")
            for news_id in ids:
                membership.setdefault(news_id, []).append(name)
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            logging.warning("%s：%s", name, exc)
            failed = True
    totals = dict.fromkeys(channels, 0)
    for news_id, names in membership.items():
        pending = [name for name in names if totals[name] < limit]
        if not pending:
            continue
        try:
            primary = next((name for name in pending if name in ("AI", "NBA", "电视剧")), pending[0])
            record = article_record(client, news_id, primary)
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            logging.warning("%s：%s", news_id, exc)
            continue
        emit(record)
        for name in names:
            totals[name] += 1
    logging.info("各入口命中篇数（含跨频道文章） %s", totals)
    return 1 if failed or not all(totals.values()) else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--channels", nargs="+", choices=CHANNELS, default=list(CHANNELS))
    parser.add_argument("--limit", type=int, default=10, help="每个频道的目标篇数，默认 10")
    parser.add_argument("--output", help="额外将 Kafka 已确认的新闻追加到 UTF-8 JSONL 文件")
    parser.add_argument("--kafka", metavar="BROKER", default="127.0.0.1:9092",
                        help="news_raw 所在的 Kafka 地址，默认 %(default)s")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit 必须大于零")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    with ExitStack() as stack:
        client = PublicPages(stack.enter_context(requests.Session()))
        producer = KafkaProducer(bootstrap_servers=args.kafka, acks="all", retries=3,
                                 max_block_ms=15000, request_timeout_ms=10000)
        stack.callback(producer.close)
        stream = stack.enter_context(open(args.output, "a", encoding="utf-8")) if args.output else None

        def emit(record):
            message = {
                "schema_version": 1,
                "message_type": "news",
                "ingested_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                "payload": record,
            }
            line = json.dumps(message, ensure_ascii=False)
            metadata = producer.send("news_raw", key=record["news_id"].encode(),
                                     value=line.encode("utf-8")).get(timeout=15)
            logging.info("已写入 %s[%d] offset=%d news_id=%s", metadata.topic,
                         metadata.partition, metadata.offset, record["news_id"])
            if stream is not None:
                print(line, file=stream, flush=True)

        return crawl(client, list(dict.fromkeys(args.channels)), args.limit, emit)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KafkaError as exc:
        logging.error("Kafka 投递失败，请检查 broker 及 news_raw 主题：%s", exc)
        raise SystemExit(2)
