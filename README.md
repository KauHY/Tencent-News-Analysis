# 腾讯新闻互动分析

本项目采集腾讯网新闻的标题、所属板块和公开互动计数，供后续分析板块热度与新闻传播效果。正文和摘要均不入队。当前进度为**第二周 Day 3**。新闻采集及模拟行为回放分别写入 Kafka 的 `news_raw` 和 `behavior_raw`，Flink 能消费两类原始消息、记录解析结果并生成 checkpoint。

## 当前进度

| 环节 | 当前状态 |
| --- | --- |
| Kafka 3.9.1 | 已核对 `news_raw`、`behavior_raw`、`news_clean`、`behavior_clean`、`news_error` 五个业务主题 |
| 新闻与行为样本 | 爬虫能采集并留存新闻 JSONL，`producer/send.py` 能回放行为 JSONL。现有 Day 2 样本的新闻和行为通过同一个 `news_id` 关联 |
| Flink 1.20.3 | `News raw preview` 已运行，日志中已观察到两个 raw 主题的正常消息和可定位的坏 JSON。启用 30 秒 checkpoint 后已成功完成检查点 |
| MySQL 与 DB-GPT | MySQL 8.4.13 已通过健康检查，业务库已有演示视图。正式清洗入库、指标聚合和业务问数待接入 |

完整字段校验、标准化、状态去重、clean/error 主题写回和 checkpoint 恢复重放是后续验收项。当前 Flink 预览把正常结果和坏消息侧输出写入 TaskManager 日志。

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

### 4. 回放一条模拟行为

参考[行为消息示例](schemas/event.example.json)，将完整 JSON 压成一行保存为 UTF-8 的 `data\sample\demo-01\events.jsonl`。让 `payload.news_id` 与上一步采集的新闻一致，设置本批次的 `event_id` 和时间，保留 `data_origin: "synthetic"`。

```cmd
.\.venv\Scripts\python.exe producer\send.py data\sample\demo-01\events.jsonl
```

发送脚本以 `payload.news_id` 为 Kafka key，确认后打印 `event_id`、分区和偏移量。将上一步回读命令的主题换成 `behavior_raw`，按此次日志替换分区与偏移量，核对回读的 `event_id`。重放同一事件时复用原 ID 和 `event_time`。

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

消息协议 v1 使用 `schema_version`、`message_type`、`ingested_at` 和 `payload` 四个外层字段。行为回放使用这个结构，现有爬虫新闻仍是上面的扁平 JSON。三类规则分别见[新闻 Schema](schemas/news.schema.json)、[行为 Schema](schemas/event.schema.json)和[异常 Schema](schemas/error.schema.json)。当前预览作业只检查消息能否解析为 JSON 对象。

## 运行 Flink 预览作业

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

重新部署时，若列表里已有 `News raw preview`，先在 [Flink 控制台](http://127.0.0.1:8081/)取消旧预览作业，避免同一消费组同时运行多份。打包成功后复制并提交新版 JAR。

```cmd
docker compose cp flink-job/target/news-raw-preview-0.1.0.jar jobmanager:/tmp/news-raw-preview.jar
docker compose exec -T jobmanager /opt/flink/bin/flink run -d -c NewsRawPreview /tmp/news-raw-preview.jar
docker compose logs --tail=100 taskmanager
```

### 3. 验收

- 控制台上使用提交返回的新 Job ID 确认作业为 `RUNNING`。
- TaskManager 的 `raw` 日志可看到新闻或行为的原主题、分区、偏移量和 key。坏消息会输出 `bad-json` 及原始位置，后续正常消息仍可消费。
- 在作业的 **Checkpoints** 页面确认至少一条 `Completed`，记录检查点 ID 和路径。恢复和重复事件的验证安排在第二周 Day 5。

## 仓库入口

| 文件 | 用途 |
| --- | --- |
| [新闻爬虫](crawler/tencent_news.py) | 频道配置、页面解析、单轮去重和 Kafka 投递 |
| [Compose 配置](compose.yaml) | Kafka、Flink 和 MySQL 的网络、端口及持久卷 |
| [测试生产者](producer/test_producer.py) | 向 `news_raw` 发送三字段测试消息 |
| [行为回放](producer/send.py) | 读取行为 JSONL 并写入 `behavior_raw` |
| [Flink 预览作业](flink-job/src/main/java/NewsRawPreview.java) | 消费两条 raw 主题、识别坏 JSON、保存 checkpoint |
| [测试消费者](tests/test_consumer.py) | 监听 `news_clean`，用于检查清洗作业输出 |
| [业务需求](docs/requirements.md) | 指标定义、分析场景与数据建模规划 |
| [环境与系统架构](docs/第一周环境与系统架构.md) | 第一周的组件部署、验收记录和链路设计 |

