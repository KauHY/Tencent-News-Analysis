# 腾讯新闻互动分析

本项目采集腾讯网新闻的标题、所属板块和公开互动计数，供后续分析板块热度与新闻传播效果。当前可运行的链路是 **腾讯网 → Python 爬虫 → Kafka `news_raw`**。正文和摘要均不入队。

## 快速开始

以下命令在项目根目录的 Windows PowerShell 中执行。使用 Python 3.11 和已启动的 Docker Desktop。采集新闻只需启动 Kafka。

### 1. 准备环境

首次使用时创建虚拟环境；已有 `.venv` 时可跳过第一行。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

首次复制模板后，打开 `.env`，确认数据库名和用户名，将 `MYSQL_PASSWORD` 与 `MYSQL_ROOT_PASSWORD` 的占位符替换为不同的本地密码。Compose 加载配置时会校验这些变量，即使只启动 Kafka 也需要填写。

### 2. 启动 Kafka 并创建新闻主题

项目关闭了 Kafka 自动建主题功能。以下建主题命令可重复执行。

```powershell
docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic news_raw --partitions 3 --replication-factor 1
```

宿主机上的爬虫连接 `127.0.0.1:9092`，Compose 网络中的客户端连接 `kafka:29092`。如果刚启动时建主题提示连接失败，等 broker 就绪后重试第二条命令。

### 3. 采集一条新闻并回读

```powershell
.\.venv\Scripts\python.exe crawler/tencent_news.py --channels AI --limit 1
```

Kafka 确认接收后，爬虫会打印分区、偏移量和新闻 ID。按日志给出的分区和偏移量回读，可以定位刚写入的消息。例如，日志为 `news_raw[2] offset=0` 时，执行：

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic news_raw --partition 2 --offset 0 --max-messages 1
```

## 采集范围与参数

支持 15 个板块：要闻、科技、财经、AI、热问、教育、国际、军事、娱乐、电视剧、体育、NBA、汽车、房产、科学。`category` 保存频道原名。单轮采集按新闻 ID 去重，同一篇新闻出现在多个频道时只发送一次，并保留一个所属板块。

| 爬虫参数 | 行为 |
| --- | --- |
| 无参数 | 采集全部指定板块，每个板块默认目标为 10 篇 |
| `--channels 财经 科技 NBA --limit 3` | 仅采集列出的板块，每个板块目标为 3 篇 |
| `--kafka 127.0.0.1:9092` | 指定 Kafka broker |
| `--output news.jsonl` | 额外将 Kafka 已确认的消息追加到 UTF-8 JSONL 文件 |

爬虫检查站点的 `robots.txt` 并限制请求频率。2026 年 12 月 12 日抽查时，热问榜接口受访问规则限制，电视剧入口仅展示剧集，其余 13 个板块取得了新闻。有频道未取得新闻时，脚本记录原因并继续处理其他频道。此时退出码为 `1`，此前已获 Kafka 确认的消息仍可读取。

## 消息格式

`news_raw` 以 `news_id` 为消息键，消息值为 UTF-8 JSON。以下是一条从 Kafka 回读的消息：

```json
{
  "news_id": "20261212A09F2H00",
  "title": "GPT-6.3 Astra首批实测强到“眩晕瘫坐”，奥特曼高呼：我们碾压了",
  "category": "AI",
  "comment_count": null,
  "like_count": 2,
  "favorite_count": 0,
  "share_count": 6
}
```

四项计数依次表示采集时公开的评论、点赞、收藏和转发累计量。`null` 表示未取得该计数，`0` 表示页面明确给出了零值。重复运行可能再次采到同一新闻，分析时应避免把不同轮次的累计数直接相加。

## Flink 与 MySQL

项目通过 Compose 提供 Flink 1.20.3 和 MySQL 8.4.13，用于后续清洗和入库。需要这些服务时，在项目根目录执行：

```powershell
docker compose build jobmanager
docker compose up -d
docker compose ps
```

启动后可在[本地 Flink 控制台](http://127.0.0.1:8081)查看作业。规划中的清洗作业从 `news_raw` 读取新闻并写入 `news_clean`。Compose 启动服务后仍需另行提交作业。此前试验用的 Flink SQL 只处理 ID、标题和英文分类；适配当前消息时，需要保留中文频道名，并在输入表、输出表和写入语句中纳入四项可空计数。MySQL 入库和基于 DB-GPT 的业务问数仍待接入。

## 仓库入口

| 文件 | 用途 |
| --- | --- |
| [新闻爬虫](crawler/tencent_news.py) | 频道配置、页面解析、单轮去重和 Kafka 投递 |
| [Compose 配置](compose.yaml) | Kafka、Flink 和 MySQL 的网络、端口及持久卷 |
| [测试生产者](producer/test_producer.py) | 向 `news_raw` 发送三字段测试消息 |
| [测试消费者](tests/test_consumer.py) | 监听 `news_clean`，用于检查清洗作业输出 |
| [业务需求](docs/requirements.md) | 指标定义、分析场景与数据建模规划 |
| [环境与系统架构](docs/第一周环境与系统架构.md) | 第一周的组件部署、验收记录和链路设计 |
