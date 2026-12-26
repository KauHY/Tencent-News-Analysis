# 腾讯新闻互动分析

本项目采集腾讯网新闻的标题、所属板块和公开互动计数，供后续分析板块热度与新闻传播效果。正文和摘要均不入队。新闻采集及模拟行为回放分别写入 Kafka 的 `news_raw` 和 `behavior_raw`，Flink 消费两类原始消息，将清洗后的新闻、去重后的行为与异常分别写回 Kafka。

## 当前进度

| 环节 | 当前状态 |
| --- | --- |
| Kafka 3.9.1 | 已核对 `news_raw`、`behavior_raw`、`news_clean`、`behavior_clean`、`news_error` 五个业务主题 |
| 新闻与行为样本 | 爬虫能采集并留存新闻 JSONL，`simulator/generate.py` 生成可重复的新闻和行为样本，`producer/send.py` 按顺序回放。两类数据通过 `news_id` 关联 |
| Flink 1.20.3 | 按爬虫预设频道归类新闻，按事件 ID 去重，输出可定位的异常，每 30 秒保存消费位置和去重状态 |
| MySQL 与 DB-GPT | MySQL 8.4.13 已通过健康检查，业务库已有演示视图。正式清洗入库、指标聚合和业务问数待接入 |

第二周的链路设计、每日任务和验收口径见[第二周 Kafka 消息链路与 Flink 实时处理](docs/第二周Kafka消息链路与Flink实时处理.md)。

## 快速开始

以下命令在项目根目录的 Windows **CMD** 中执行。使用 Python 3.11 和已启动的 Docker Desktop。采集新闻和回放行为只需启动 Kafka。

### 1. 准备环境

首次使用时创建虚拟环境；已有 `.venv` 时可跳过第一行。

```cmd
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if not exist .env copy .env.example .env
```

首次复制模板后，打开 `.env`，确认数据库名和用户名，将 `MYSQL_PASSWORD` 与 `MYSQL_ROOT_PASSWORD` 的占位符替换为不同的本地密码。Compose 加载配置时会校验这些变量，即使只启动 Kafka 也需要填写。

### 2. 启动 Kafka 并准备主题

项目关闭了 Kafka 自动建主题功能。以下建主题命令可重复执行。

```cmd
docker compose up -d kafka
for %T in (news_raw behavior_raw news_clean behavior_clean news_error) do docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic %T --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

宿主机上的爬虫连接 `127.0.0.1:9092`，Compose 网络中的客户端连接 `kafka:29092`。如果刚启动时建主题提示连接失败，等 broker 就绪后重试第二条命令。

### 3. 采集、保存并回读一条新闻

```cmd
mkdir data\sample\demo-01
.\.venv\Scripts\python.exe crawler\tencent_news.py --channels AI --limit 1 --output data\sample\demo-01\news.jsonl
```

Kafka 确认接收后，爬虫会打印分区、偏移量和新闻 ID。示例使用分区 `2`、偏移量 `0`，执行前按实际日志替换这两个数字。重跑采集时更换样本目录，以免追加进同一个文件。

```cmd
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic news_raw --partition 2 --offset 0 --max-messages 1 --timeout-ms 10000
```

### 4. 生成并回放模拟行为

从已采集且已投递的新闻中选取 `news_id`，生成固定种子和时间范围的 9 条行为。重复发送同一个 JSONL 会复用事件 ID 和时间。

```cmd
.\.venv\Scripts\python.exe simulator/generate.py data/sample/demo-01-events --news data/sample/demo-01/news.jsonl --prefix demo-01
.\.venv\Scripts\python.exe producer\send.py data\sample\demo-01-events\events.jsonl
```

`simulator/sample/` 包含一条合成新闻和九条模拟行为，可一起回放。全量回放用 `--news` 加行为文件，独立主题可加 `--topic-suffix`，并向 Flink 作业传递同一后缀。下文的自动验收会创建独立主题并完成这个流程。

## 采集范围与参数

爬虫支持的 15 个频道以 [`CHANNELS` 配置](crawler/tencent_news.py) 为准，`--channels` 使用表中的原始频道名。单轮采集按新闻 ID 去重，同一篇新闻出现在多个频道时只发送一次，并保留一个所属频道。

| 爬虫参数 | 行为 |
| --- | --- |
| 无参数 | 采集全部指定板块，每个板块默认目标为 10 篇 |
| `--channels 财经 科技 NBA --limit 3` | 仅采集列出的板块，每个板块目标为 3 篇 |
| `--kafka 127.0.0.1:9092` | 指定 Kafka broker |
| `--output news.jsonl` | 额外将 Kafka 已确认的消息追加到 UTF-8 JSONL 文件 |

爬虫检查站点的 `robots.txt` 并限制请求频率。2026 年 12 月 12 日抽查时，热问榜接口受访问规则限制，电视剧入口仅展示剧集，其余 13 个板块取得了新闻。有频道未取得新闻时，脚本记录原因并继续处理其他频道。此时退出码为 `1`，此前已获 Kafka 确认的消息仍可读取。

### 频道归类

爬虫写入 `news_raw` 时，`payload.category` 存放原始频道名。Flink 写入 `news_clean` 时，将原始频道保存在 `payload.raw_category`，并将标准板块写入 `payload.category`。归类规则的输入与爬虫预设频道一一对应。

| 原始频道 | 标准板块 |
| --- | --- |
| 要闻、热问 | `other` |
| 科技、AI、科学 | `technology` |
| 财经 | `finance` |
| 教育 | `education` |
| 国际 | `world` |
| 军事 | `military` |
| 娱乐、电视剧 | `entertainment` |
| 体育、NBA | `sports` |
| 汽车 | `automotive` |
| 房产 | `real_estate` |

预设之外的非空频道值也会保存在 `raw_category`，标准板块统一归入 `other`。例如，测试生产者直接发送 `sports` 时，清洗结果为 `raw_category: "sports"`、`category: "other"`。要测试体育分类，原始频道可填 `体育` 或 `NBA`。缺失或空白频道会进入 `news_error`。

## 消息格式

Kafka 消息值为 UTF-8 JSON，新闻和行为用 `news_id` 做 key。v1 外层由 `schema_version`、`message_type`、`ingested_at` 和 `payload` 组成。

- [新闻 Schema](schemas/news.schema.json)包含原始频道、采集时间、来源 URL 和三项公开累计计数。页面明确显示零时写 `0`，缺失时写 `null`。历史扁平记录转为 v1，带有 `legacy_format: true`，未知时间和来源留空。
- [行为 Schema](schemas/event.schema.json)包含 `event_id`、`event_time` 和行为类型，以 `synthetic` 标注模拟来源。
- [异常 Schema](schemas/error.schema.json)包含错误码、处理时间、原 Kafka key、主题、分区和偏移量，以及脱敏后的字段类型摘要。

公开新闻的计数按采集时刻保存为快照。按日统计使用行为的 `event_time`，点赞、收藏、转发计入综合互动量，点击单列。

## 运行 Flink 清洗作业

### 1. 启动集群并检查 checkpoint 卷

首次启动 Flink 或更换连接器时构建镜像。作业容器内使用 Java 11，项目的 Maven 编译目标也为 Java 11。Kafka 连接器已随项目镜像装载。

```cmd
docker compose build jobmanager
docker compose up -d kafka jobmanager taskmanager
docker compose ps
curl.exe http://127.0.0.1:8081/overview
```

作业每 30 秒尝试一次 checkpoint，路径为 `file:///opt/flink/checkpoints`。该目录在 JobManager 和 TaskManager 中挂载同一个卷。如果提交报 `Failed to create directory for shared state`，检查卷根目录的属主与运行账号。当前镜像的 `flink` 用户为 `9999:9999`。若目录归 root 所有且 `flink` 无写权限，执行以下命令，两条权限检查都应输出 `writable`。

```cmd
docker compose exec -T --user root jobmanager chown 9999:9999 /opt/flink/checkpoints
docker compose exec -T --user flink jobmanager sh -c "test -w /opt/flink/checkpoints && echo writable"
docker compose exec -T --user flink taskmanager sh -c "test -w /opt/flink/checkpoints && echo writable"
```

### 2. 打包并提交

在已配置 JDK 和 Maven 的 CMD 中执行。若 `mvn` 未加入 PATH，可使用 IntelliJ 自带的 Maven，并在当前终端将 `JAVA_HOME` 指向本机 JDK。

```cmd
mvn -f flink-job\pom.xml package
docker compose exec -T jobmanager /opt/flink/bin/flink list -r
```

重新部署时，若列表里已有默认主题上的 `News raw preview` 或 `News Kafka cleaning`，先在 [Flink 控制台](http://127.0.0.1:8081/)安排停止旧作业，避免同一消费组同时运行多份。打包成功后复制并提交新版 JAR。

```cmd
docker compose cp flink-job/target/news-raw-preview-0.1.0.jar jobmanager:/tmp/news-raw-preview.jar
docker compose exec -T jobmanager /opt/flink/bin/flink run -d -c NewsRawPreview /tmp/news-raw-preview.jar
.\.venv\Scripts\python.exe tests/test_consumer.py --max-messages 10 --timeout-ms 10000
```

### 3. 验收

在 Flink 控制台确认作业为 `RUNNING`，在 **Checkpoints** 页查看成功的检查点及路径。调试消费者支持三类输出，也可以传单个主题名进行查看。

下列命令需要一个空闲 TaskManager slot。它会创建带随机后缀的五个主题，依次验证 10 条首轮回放、115 条行为、检查点恢复及冲突处理。JSON 保存偏移量、消息样例、ID、错误码和检查点证据。

```cmd
.\.venv\Scripts\python.exe -X utf8 tests/week2_acceptance.py flink-job/target/news-raw-preview-0.1.0.jar data/sample/week2-acceptance/result.json
```

## 仓库入口

| 文件 | 用途 |
| --- | --- |
| [新闻爬虫](crawler/tencent_news.py) | 频道配置、页面解析、单轮去重和 Kafka 投递 |
| [Compose 配置](compose.yaml) | Kafka、Flink 和 MySQL 的网络、端口及持久卷 |
| [测试生产者](producer/test_producer.py) | 向 `news_raw` 发送三字段测试消息 |
| [样本生成](simulator/generate.py) | 从固定种子或已有新闻生成可重放的事件 |
| [JSONL 回放](producer/send.py) | 先发新闻，再发行为，打印 Kafka 确认位置 |
| [Flink 清洗作业](flink-job/src/main/java/NewsRawPreview.java) | 双路消费、校验、去重、异常分流和状态恢复 |
| [测试消费者](tests/test_consumer.py) | 回读新闻、行为与异常输出 |
| [端到端验收](tests/week2_acceptance.py) | 用隔离主题校验输出、ID、偏移量和状态恢复 |
| [业务需求](docs/requirements.md) | 指标定义、分析场景与数据建模规划 |
| [环境与系统架构](docs/第一周环境与系统架构.md) | 第一周的组件部署、验收记录和链路设计 |

