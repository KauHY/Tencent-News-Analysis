# 腾讯新闻智能数据分析 Agent：四周实操手册

> 依据《项目任务.xlsx》任务清单编制。原表四周安排不变；以下每日拆解、技术选型、数据结构、示例代码与验收阈值为建议实施方案，不代表腾讯内部真实架构或已验证的运行结果。

## 1. 项目最终要做成什么

用户输入“最近七天哪个新闻板块互动量最高？”，系统识别时间、板块、指标，生成只读 SQL，查询 MySQL，返回数据表、图表和有证据的业务结论。上游数据通过采集、Kafka、Flink 清洗后持续入库。项目是公开新闻数据与模拟互动数据驱动的教学原型，不宣称获得腾讯内部用户行为数据。

### 1.1 总体架构

```mermaid
flowchart LR
 A[公开新闻采集] --> P[Python Producer]
 B[模拟行为生成器] --> P
 P --> K[Kafka raw topic]
 K --> F[Flink 清洗与去重]
 F --> C[Kafka clean topic]
 F --> E[Kafka error topic]
 C --> W[Python Consumer / JDBC Sink]
 W --> D[(MySQL)]
 D --> G[DB-GPT / Text2SQL]
 U[自然语言问题] --> G
 G --> V[SQL 安全校验与只读查询]
 V --> D
 D --> R[图表与分析报告]
```

Kafka 是消息缓冲层，不是分析数据库；Flink 是流处理引擎，不是爬虫；MySQL 保存可查询的数据；DB-GPT 负责智能问数，不承担采集和 ETL。建议先让各组件单独工作再串联。原任务提到 MCP、知识库和 API，但未将其列为四周必须交付项，建议在核心功能稳定后扩展。

### 1.2 技术选型与目录

建议 Python 3.11、Docker Compose、Kafka（KRaft 模式）、Flink（Java DataStream 或 PyFlink 二选一）、MySQL 8、DB-GPT、pytest、Git。Flink 与 Kafka connector 必须按官方兼容矩阵锁定版本；DB-GPT 按所选 release 的部署要求独立配置 Python/模型环境，避免强行共用虚拟环境。本文不指定未经验证的版本组合。

```text
news-agent/
  README.md
  .env.example
  .gitignore
  compose.yaml
  crawler/          # 采集、解析、分类
  simulator/        # 可复现的模拟互动
  producer/         # Kafka 生产者
  flink-job/        # 清洗、去重、分流
  consumer/         # MySQL 入库
  schemas/          # JSON Schema
  sql/              # DDL、统计 SQL、质量检查
  agent/            # DB-GPT 配置、提示词、SQL 防护
  tests/            # 单元、集成、问数评测
  data/sample/      # 可公开的小样本
  docs/             # 架构、字典、运行说明、周报
```

## 2. 四周进度总览

| 周次 | 核心问题 | 必须交付 | 验收关卡 |
|---|---|---|---|
| 1 | 数据从哪里来、如何定义 | 需求、架构、采集器、模拟器、DDL、环境 | 样本可重复产生，字段明确 |
| 2 | 如何实时传输和清洗 | 三类 topic、生产者、Flink 作业 | 合法消息进入 clean，错误进入 error，重复可识别 |
| 3 | 如何存储和计算指标 | 入库服务、索引、聚合 SQL、质量报告 | 重放不重复计数，指标可手工复核 |
| 4 | 如何自然语言问数 | DB-GPT、字典、安全控制、图表、评测 | 问题到报告端到端可演示 |

按每周五个工作日安排，第六、七天用于补课、联调与周报；不建议在上游数据不可靠时提前投入复杂 Agent 开发。

## 3. 第一周：业务分析、数据采集与建模

### Day 1：明确业务需求和指标口径（原任务一·1）

1. 新建 `docs/requirements.md`，写明使用者是新闻运营人员，目标是辅助选题、热点识别和板块运营，不是预测真实用户画像。
2. 确定财经、体育、教育、地产、其他等标准板块，保存原始分类与标准分类的映射。无法匹配归入 other，不直接丢弃。
3. 区分新闻发布时间 `published_at`、互动发生时间 `event_time`、采集时间 `observed_at`。查询最近七天互动时必须用互动发生时间；查询最近七天发布的新闻才用发布时间。
4. 设计问题清单：板块互动排名、评论增长、点赞高评论低、周末与工作日差异、互动突增、热点前后对比、连续三天下降。每个问题写出输入、过滤条件、分组维度、指标、输出形式及不确定性。
5. 定义互动量 = 点赞 + 评论（可扩展分享，但须更新字典）；点击单独统计。模拟事件计数不是去重用户数，不能称为 UV。点赞高评论低可定义为点赞量位于前 25% 且评论/点赞低于 0.1，阈值是可配置业务假设。

交付：需求文档、指标初稿、至少 7 个业务问题及预期输出。

### Day 2：设计架构并建立环境（原任务一·2、5）

安装 Git、Docker Desktop/Engine 与 Compose、Python、IDE；Windows 建议 WSL2（若使用 Linux 容器）。执行：

```bash
git init
python -m venv .venv
# Linux/macOS/WSL
source .venv/bin/activate
python -m pip install requests beautifulsoup4 kafka-python mysql-connector-python pytest jsonschema
python -m pip freeze > requirements.txt
docker version
docker compose version
```

在 compose.yaml 中配置 kafka、mysql、flink-jobmanager、flink-taskmanager，使用固定镜像版本、持久卷、同一内部网络和健康检查。容器间连接用服务名，如 `kafka:9092`、`mysql:3306`；宿主机连接使用映射端口。Kafka 内外监听地址须分别正确配置。MySQL 密码放 `.env`，不提交仓库；仅本地绑定端口。先不启动 DB-GPT，节约资源。

```bash
docker compose config
docker compose up -d
docker compose ps
docker compose logs --tail=100 kafka mysql
```

验证 MySQL 能执行 `SELECT 1`、Kafka 能列出 topic、Flink Web UI 可访问且有 TaskManager。若失败先检查端口冲突、内存、容器日志、监听地址，不能仅凭容器处于 running 判断成功。

交付：架构图、compose 配置、环境版本清单、启动记录。本文命令为操作模板，compose 文件需要根据实际镜像文档编写。

### Day 3：调查数据源与开发爬虫（原任务一·3）

先查看目标公开新闻页面的使用条款、robots.txt 和公开访问限制，选择允许采集的范围。不得绕过登录、验证码、限流或访问控制；没有允许的接口时改为公开授权数据、人工样本或模拟数据。公开可见不等于可以无限抓取或再分发。避免收集用户名、头像、评论原文等个人信息；展示项目仅保留必要字段。

执行顺序：

1. 人工选取少量允许采集的公开页面，检查 HTML 是否直接包含标题、链接、发布时间、分类；动态加载页面若无授权接口则不强行获取。
2. `crawler/fetch.py` 使用 requests 设置超时、合理请求间隔和有限重试；收到 403/429 停止或按服务方要求退避。
3. `crawler/parse.py` 用 BeautifulSoup 按实际页面结构解析字段，不预设腾讯页面固定 CSS 选择器。
4. 规范化 URL，优先采用稳定的公开文章 ID；没有 ID 时用规范化 URL 的 SHA-256 作为本地 ID，保留来源链接。
5. 将时间转换为带时区格式，统一 UTC 入库，展示时转 Asia/Shanghai。无法解析的时间记录错误，不猜测。
6. 输出 JSONL，每行一条新闻；保存采集批次、来源、解析失败原因。测试至少覆盖缺字段、重复 URL、错误日期、空页面。

示例新闻记录（完全虚构）：

```json
{"news_id":"demo-001","title":"示例财经新闻","category":"finance","published_at":"2026-11-01T01:00:00Z","observed_at":"2026-11-01T02:00:00Z","source_url":null,"data_origin":"synthetic"}
```

交付：采集程序、解析测试、字段样本、采集限制说明。建议先取得 20–50 条可用新闻样本；若无法合法采集，用标注清楚的模拟新闻完成链路。

### Day 4：设计模拟事件及数据库（原任务一·4）

新闻网页即使显示累计点赞数，也不能据此得出真实的每次点赞事件。因此采用两条独立数据线：真实公开新闻元数据（若可获取）与 synthetic 模拟互动事件；若获取公开累计计数，另存快照表，不转换成伪造的真实事件。原表“新闻围标”“模拟时间”“时间ID”结合上下文理解为新闻维表、模拟事件、事件 ID；这里明确按此实施。

模拟器使用固定随机种子，生成至少 14 天事件，覆盖工作日与周末、板块差异、突增、连续下降、重复和异常样本。建议 100 条新闻、1 万条互动作为初始规模（可调整）；保存 seed 和生成规则，所有报告标注模拟数据。

```json
{"schema_version":1,"event_id":"evt-000001","news_id":"demo-001","event_type":"like","event_time":"2026-11-03T05:10:00Z","data_origin":"synthetic"}
```

推荐数据库 DDL（保存到 `sql/001_init.sql`）：

```sql
CREATE DATABASE IF NOT EXISTS news_analytics CHARACTER SET utf8mb4;
USE news_analytics;
CREATE TABLE news_dim (
 news_id VARCHAR(128) PRIMARY KEY,
 title VARCHAR(500) NOT NULL,
 category VARCHAR(40) NOT NULL,
 published_at DATETIME(3) NOT NULL,
 observed_at DATETIME(3) NOT NULL,
 source_url TEXT,
 data_origin VARCHAR(20) NOT NULL,
 INDEX idx_category_pub(category,published_at)
);
CREATE TABLE behavior_event (
 event_id VARCHAR(128) PRIMARY KEY,
 news_id VARCHAR(128) NOT NULL,
 event_type VARCHAR(20) NOT NULL,
 event_time DATETIME(3) NOT NULL,
 data_origin VARCHAR(20) NOT NULL,
 INDEX idx_time_type(event_time,event_type),
 INDEX idx_news_time(news_id,event_time),
 FOREIGN KEY(news_id) REFERENCES news_dim(news_id)
);
CREATE TABLE daily_category_metrics (
 stat_date DATE NOT NULL,
 category VARCHAR(40) NOT NULL,
 data_origin VARCHAR(20) NOT NULL,
 clicks BIGINT NOT NULL,
 likes BIGINT NOT NULL,
 comments BIGINT NOT NULL,
 PRIMARY KEY(stat_date,category,data_origin)
);
```

新闻维表一行一篇新闻；行为明细表一行一次行为；聚合表一行一天一个板块一个数据来源。主键保证重复事件不重复入库。若未来需要历史分类变化，另行实现维度版本控制，本项目先采用固定分类。

### Day 5：建立第一版数据集并验收

运行采集器和模拟器，将样本保存到 JSONL；检查 ID 唯一性、非空字段、时间范围、分类、事件关联新闻是否存在。先直接通过脚本写入测试 MySQL 验证 DDL，再清理测试库，第二周改由流链路传输。编写数据字典，记录字段名、类型、含义、可空性、枚举、来源。提交第一周 Git tag `week1`。

验收：可从空环境重建基础服务；至少一种可合法取得的数据源或明确模拟替代；模拟结果可复现；所有样本来源可追踪；DDL 可成功创建。未满足项记入周报，不隐瞒。

## 4. 第二周：Kafka 消息链路与 Flink 实时处理

### Day 1：创建 Topic 与消息协议（原任务二·1、3）

| Topic | 内容 | Key |
|---|---|---|
| news.raw.v1 | 原始新闻与互动消息 | news_id |
| news.clean.v1 | 清洗后消息 | news_id |
| news.error.v1 | 异常消息与错误码 | 原消息 key |

采用统一 envelope：`schema_version`、`message_type`（news/event）、`payload`、`ingested_at`。消息使用 UTF-8 JSON，时间 ISO 8601 UTC；同一 news_id 尽量进入同一分区，但不依赖跨分区全局顺序。开发环境可用 3 分区、1 副本；单 broker 不具备高可用性。用镜像内 Kafka CLI 创建（可执行文件路径依镜像而异）：

```bash
kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic news.raw.v1 --partitions 3 --replication-factor 1
```

同理创建 clean/error；用 `--list`、`--describe` 验证。定义 JSON Schema，区别新闻与事件必填字段，未知版本进 error。

### Day 2：编写 Producer（原任务二·2）

从 JSONL 逐行读取，先发送新闻再发送互动，传输前序列化，不在 Producer 吞掉所有错误（保留给 Flink 校验）。示例 `producer/send.py`：

```python
import json, os
from kafka import KafkaProducer
from datetime import datetime, timezone
p = KafkaProducer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP'],
    key_serializer=lambda x: x.encode(),
    value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode(),
    acks='all', retries=3)

def send(path, kind):
    with open(path, encoding='utf-8') as f:
        for line in f:
            row = json.loads(line)
            msg = {'schema_version': 1, 'message_type': kind,
                   'payload': row, 'ingested_at': datetime.now(timezone.utc).isoformat()}
            p.send('news.raw.v1', key=row['news_id'], value=msg).get(timeout=15)

send('data/sample/news.jsonl', 'news')
send('data/sample/events.jsonl', 'event')
p.flush()
p.close()
```

先发送 10 条，使用 console consumer 从头查看，再批量发送。逐条等待确认方便调试，但吞吐量不高；后续可改异步发送并汇总失败回调。Kafka 重试可能重复，不能仅依靠 Producer 保证端到端唯一。

### Day 3：开发 Flink 消费任务（原任务二·4）

推荐选 Java DataStream（需学习 Maven、JDK 与 connector）或 PyFlink（注意 Python 环境和 Java connector JAR），不要两套同时做。作业拆为 source → parse → validate → normalize → deduplicate → sink。Kafka Source 消费 raw topic，设置独立 group ID；首次测试从 earliest 读，恢复时使用 checkpoint 保存的位置。解析阶段捕获 JSON 异常并送侧输出，避免一条坏消息使整个作业失败。

实现伪代码（非可直接编译代码）：

```text
source = KafkaSource(raw, group_id='flink-clean-v1')
parsed = source.process(parse_or_side_output)
validated = parsed.process(validate_and_normalize)
news, events = split_by_message_type(validated)
unique_events = events.keyBy(event_id).process(deduplicate_with_state)
clean = news.union(unique_events)
clean.sinkTo(KafkaSink(clean_topic))
all_errors.sinkTo(KafkaSink(error_topic))
```

在 Flink UI 检查作业 RUNNING、任务并行度、记录进出计数；用小样本验证后启用 checkpoint（建议初始 30 秒，持久化目录），重启验证恢复。按官方版本选用相应 Kafka connector API。

### Day 4：清洗、标准化、去重（原任务二·5、6）

规则：消息版本、消息类型、必填字段、字段类型、时间格式、新闻分类、行为枚举、数据来源都要检查；非法类型和时间进入 error topic。不要以处理时间替代互动发生时间。模拟历史回放允许旧事件；未来异常时间规则需区分模拟时钟和真实时钟。

去重采用 `event_id`，而不是时间戳（同一毫秒可以有多条事件）。Flink keyed state 记录已见 ID，TTL 例如 7 天；相同 ID 不同 payload 标记冲突，不悄悄覆盖。TTL 过期仍可能重放，因此 MySQL 主键为最终防线。新闻元数据按 news_id 更新，不能因新闻 ID 已存在就丢弃合法更新。

错误消息保留错误码、原始消息、处理时间；如原文可能含个人信息，脱敏后保存。测试输入 100 条唯一合法事件、10 条重复、5 条非法事件，预期 100 条 clean event、10 条重复被过滤、5 条 error；单独统计新闻消息。若设计将重复写入 error，则应明确改变预期并单独计数。

### Day 5：Kafka Sink 与全链路联调（原任务二·7）

Flink clean sink 写入 clean topic，error sink 写入 error topic。首版采用至少一次语义，配合下游幂等；若采用 exactly-once Kafka sink，必须配置 checkpoint、事务 ID、超时和消费者 read_committed，不能未经测试宣称全链路 exactly-once。

操作：清空或新建测试 topic → 启动作业 → 发送固定样本 → 消费输出 → 核对记录数 → 重启 Flink → 再次发送相同 ID → 检查恢复和重复处理。保存日志、测试结果、作业截图，提交 `week2`。

## 5. 第三周：MySQL 入库、指标体系与查询服务

### Day 1：开发入库消费者（原任务三·1、2）

建议首版 Python Consumer 读取 clean topic，以便掌握 offset、事务及错误处理；熟悉 Flink JDBC Sink 后可再替换。消费组 `mysql-writer-v1`，关闭自动提交。每批处理流程：读取消息 → 开启数据库事务 → 新闻维表 upsert → 行为明细幂等 insert → 提交数据库 → 提交 Kafka offset。数据库失败则 rollback，不提交 offset。数据库提交后 offset 提交前崩溃会重复消费，依靠唯一约束消除重复。

```sql
INSERT INTO behavior_event(event_id,news_id,event_type,event_time,data_origin)
VALUES (%s,%s,%s,%s,%s)
ON DUPLICATE KEY UPDATE event_id=event_id;
```

上述语句仅用于已验证相同内容的重复事件；若 ID 相同但字段不同，应记录冲突而非忽略。使用参数化 SQL。维表更新仅接受较新的 observed_at，防止旧消息覆盖新值。即便同一 key 分区，也需考虑 Flink 分支合并后的顺序变化：缺失维表的事件暂缓重试，超过阈值转入异常队列，不默默丢弃。测试时可以先导入新闻维表再消费事件。

### Day 2：主键、索引、权限与性能（原任务三·3）

执行 `SHOW CREATE TABLE`、`SHOW INDEX FROM behavior_event` 确认约束。对常见统计执行 `EXPLAIN`，观察扫描行数和索引使用情况。索引不是越多越好，写入频繁时有额外成本。分别建立 writer 与 agent 账号：writer 仅对业务表具有必要读写权限；agent 只读分析视图或指定表，不授予全库管理权限。用事务测试回滚和重复事件。

### Day 3：定义指标并编写业务 SQL（原任务三·4）

统一使用 UTC 存储、北京时间自然日分析；最近七天采用指定截止日之前七个完整自然日，SQL 时间边界为左闭右开。以下示例以 `@end_date` 为北京时间截止日（不包含当日），设为模拟数据覆盖范围内的日期。真实与模拟数据不混合。

```sql
SET @end_date = '2026-11-15';
SET @start_utc = CONVERT_TZ(DATE_SUB(@end_date, INTERVAL 7 DAY),'+08:00','+00:00');
SET @end_utc = CONVERT_TZ(@end_date,'+08:00','+00:00');
SELECT n.category, COUNT(*) AS interactions
FROM behavior_event e JOIN news_dim n ON n.news_id=e.news_id
WHERE e.event_time >= @start_utc AND e.event_time < @end_utc
 AND e.event_type IN ('like','comment') AND e.data_origin='synthetic'
GROUP BY n.category ORDER BY interactions DESC;
```

其余业务问题编写独立 SQL 文件：

| 问题 | 实现思路 | 易错点 |
|---|---|---|
| 评论增长最快 | 按新闻比较最近7日与前7日评论数，同时展示绝对增量与增长率 | 前期为0时增长率 NULL，标为新增 |
| 高点赞低评论 | 按新闻计算点赞、评论及评论/点赞，比率与阈值联合过滤 | 分母为0需处理 |
| 工作日与周末 | 按北京时间日期分组，比较日均互动量 | 不能直接比较5天与2天总量 |
| 热度突增 | 当日互动与此前7日均值比，要求最低样本量 | 历史不足不判断 |
| 热点事件影响 | 给定事件时间与对称前后窗口，按板块对比 | 相关不等于因果 |
| 连续三天下降 | 生成连续日期序列并使用 LAG 比较四天数据 | 缺失日与确实为0要区分 |

热点阈值可先设为历史均值的2倍且当日互动≥20；这是演示参数，不是腾讯真实运营标准。保存每条 SQL 的手工核算结果。

### Day 4：按日、板块聚合（原任务三·5）

首版用定时 SQL 或 Python 脚本重算指定日期范围，避免重复执行导致累加两次。先删除对应日期范围聚合行，再插入重新统计结果，两步在同一事务完成。源事件表仍为事实依据。迟到数据需要重算受影响日期。

```sql
SELECT DATE(CONVERT_TZ(e.event_time,'+00:00','+08:00')) AS stat_date,
 n.category, e.data_origin,
 SUM(e.event_type='click') AS clicks,
 SUM(e.event_type='like') AS likes,
 SUM(e.event_type='comment') AS comments
FROM behavior_event e JOIN news_dim n ON n.news_id=e.news_id
GROUP BY stat_date,n.category,e.data_origin;
```

将结果写入 daily_category_metrics；空日期通过日期维表补齐，只有确认采集完整时才可补零。对比明细和聚合结果；公开累计快照不可与模拟事件相加。

### Day 5：质量检查和查询接口（原任务三·6）

检查空值、非法枚举、事件时间早于新闻发布、孤立事件、明细与聚合不一致、错误队列数量。例：

```sql
SELECT COUNT(*) AS invalid_time FROM behavior_event e
JOIN news_dim n ON n.news_id=e.news_id
WHERE e.event_time<n.published_at;
SELECT COUNT(*) AS orphan_events FROM behavior_event e
LEFT JOIN news_dim n ON n.news_id=e.news_id WHERE n.news_id IS NULL;
```

准备 `sql/quality_checks.sql` 和结果报告。可选 FastAPI 封装固定指标接口（如 GET /metrics/category），只接受明确日期参数并做校验，不开放任意 SQL。验收：重复回放后事件数不变；所有质量问题有解释；7 个业务问题均有标准 SQL；查询结果与手工计算相符。提交 `week3`。

## 6. 第四周：基于 DB-GPT 构建智能问数 Agent

### Day 1：部署 DB-GPT（原任务四·1）

访问官方仓库与文档，选择稳定 release，记录 commit/tag、依赖版本和部署方式。不要混用不同版本的启动命令。选择可用的模型 API 或本地模型；API key 从环境变量读取。先完成一轮普通对话，再测试数据库问答。API 调用可能收费，设置预算和限额；仅传递必要的表结构、查询结果，不上传秘密或个人数据。

排查顺序：服务日志 → 模型连通性 → API key/模型名 → 网络 → 数据库连接。若 DB-GPT 所选版本不支持所需图表或安全钩子，可使用外部 Python 服务补齐并在 README 说明，不假称框架原生支持。

### Day 2：接入数据源与数据字典（原任务四·2、3）

在所选 DB-GPT 版本的数据源配置界面或配置文件填写 MySQL 地址、端口、数据库名、只读用户。宿主机运行与容器运行的 host 不同。创建最小权限账户示例（实际 host 按部署网络限定，密码用安全方式替换）：

```sql
CREATE USER 'news_agent'@'localhost' IDENTIFIED BY 'REPLACE_WITH_STRONG_PASSWORD';
GRANT SELECT ON news_analytics.news_dim TO 'news_agent'@'localhost';
GRANT SELECT ON news_analytics.behavior_event TO 'news_agent'@'localhost';
GRANT SELECT ON news_analytics.daily_category_metrics TO 'news_agent'@'localhost';
```

从 Agent 所在网络测试账号权限，验证能 SELECT 而不能 INSERT/UPDATE/DELETE。数据字典应包含表粒度、主外键关系、字段含义、时间口径、分类映射、指标公式、模拟数据说明及少量正确 SQL 示例。业务同义词例如“热度”→互动量，“板块”→category。字典可通过框架支持的元数据或提示词配置接入；RAG 是后续增强，不是数据库实时查询的替代品。

### Day 3：Text2SQL 流程与安全控制（原任务四·4、5）

建议流程：问题 → 抽取指标/时间/维度 → 检索表结构 → LLM 生成 SQL → AST 安全检查 → 只读执行 → 结构化结果 → 分析文本。歧义问题先追问，例如“最近”究竟七天还是一个月；也可在报告明确默认七天。模拟数据使用数据集最新日期作为演示截止日，不伪装成现实当天。

提示词模板：

```text
你是新闻运营数据分析助手。仅使用授权的数据字典与查询结果。
默认查询 synthetic 数据，明确标注模拟；不得编造真实腾讯用户数据。
热度=点赞事件数+评论事件数，点击单独统计。
按北京时间自然日处理日期，SQL 使用 UTC 时间边界。
只生成一个 MySQL SELECT 查询，禁止写入、管理操作和未授权表。
结果为空时说明没有匹配数据，不编造数字。
先返回 SQL 与指标口径，执行后再根据真实返回值总结。
```

提示词不是安全边界。执行前使用 SQL 解析器（如 sqlglot，按 MySQL dialect）验证单条只读查询、允许表/列、拒绝 DML/DDL、多语句、系统库、INTO OUTFILE、危险函数（SLEEP、BENCHMARK、LOAD_FILE 等）及锁定读；递归检查 CTE、子查询和 UNION。无法解析则拒绝。设置结果行数上限（如500）、查询超时（如5秒，按驱动与数据库能力实测）、并发限流及日志。禁止模型直接持有管理员连接；如果框架不能在执行前强制校验，就用独立只读查询工具替代默认执行器。不要只用字符串 startswith('SELECT') 检查。

测试：正常聚合、错误列名、空结果、恶意 DELETE、DROP、多语句、系统库、危险函数、提示词注入。所有危险测试应在隔离测试库完成，确保实际未执行。SQL 错误最多有限重试（如2次），不得为修复错误自动放宽权限。

### Day 4：图表与有依据的分析摘要（原任务四·6、7）

数据结构决定图形：板块排名用柱状图；按日期变化用折线图；高赞低评论用散点图；前后对比用分组柱状图。使用 DB-GPT 对应版本的可视化能力或 Plotly/ECharts 生成。所有坐标、标题、单位、时间范围与数据来源必须一致；日期排序正确；空数据时显示空状态。

报告输出格式：

1. 问题理解及指标定义、时间范围、来源。
2. 实际执行的 SQL（便于复核）。
3. 数据表及图表。
4. 基于数据的结论（引用返回值、差异或增长率）。
5. 局限与建议（区分事实、推测、待验证原因）。

例如财经连续下降，只能先报告实际下降幅度，再建议核查发布量、单篇互动、主题构成、时间段、曝光或采集完整性；没有曝光字段就不能声称曝光下降。模拟数据只能验证方法，不能作为真实运营决策依据。

### Day 5：评测、演示与 GitHub 交付

准备 20–30 道测试问题，覆盖原任务七类业务问题及同义改写、歧义、无数据、危险请求。每题保存问题、参考 SQL、期望结果、实际 SQL、实际结果、图表类型、通过/失败原因。以结果等价为准，而非 SQL 字符串相同。建议正常问数正确率≥85%、危险 SQL 拦截率100%（仅指测试集）、数字与查询结果一致率100%；均为项目验收目标，不是已经取得的成绩。

录制一次端到端演示：启动基础服务 → 模拟事件进入 raw → Flink clean/error → MySQL 新增事件 → 自然语言问数 → 展示 SQL、图表、报告。再演示重复事件、坏消息与危险 SQL。README 写清安装、启动、样本、重放、数据口径、架构、限制、截图及测试结果。检查 Git 历史中无密码、API key、个人信息或未经许可的新闻全文。提交 `week4`，发布可复现版本。

## 7. 推荐的每日工作节奏与故障排查

每天先用 30–60 分钟了解当天组件，再完成最小可运行样例，随后编写项目代码、测试并提交 Git。周末优先修复阻塞下一周的问题。遇到故障按数据流逐级检查，而不是同时改多个组件。

| 现象 | 首先检查 | 下一步 |
|---|---|---|
| Kafka 连不上 | broker 日志、advertised listeners、容器网络 | 用相同网络的 CLI 测试 |
| Flink 无输出 | group offset、source topic、作业状态 | 看输入计数与 error topic |
| Flink 重启后重复 | checkpoint、TTL、恢复位置 | 检查 DB 幂等约束 |
| MySQL 数据少 | offset、事务、外键失败 | 比较 clean 与入库成功/失败计数 |
| Agent SQL 错误 | 字典、表名、日期口径 | 用参考 SQL 手动验证 |
| 报告数字错误 | 查询结果、摘要提示词 | 禁止模型凭空补数，增加结构化校验 |

## 8. 核心完成后再扩展的功能

- MCP：把已实现且有权限限制的查询服务封装为 `query_metrics`、`describe_schema` 等工具，通过 MCP server 暴露；先定义 JSON 输入输出，再接入支持 MCP 的客户端。不要直接将无限制 SQL 工具开放给模型。
- RAG：将指标字典、运营术语、参考 SQL 做成知识库，按问题检索相关定义；实时数据仍由 SQL 获取。
- API 与前端：通过 FastAPI 提供问数 API，增加请求 ID、参数校验、鉴权、超时，前端展示查询过程、图表和可导出报告。
- 性能：测量固定数据量下 Kafka 吞吐、Flink 延迟、MySQL 写入速率与查询 P95，报告测试机器、数据规模、配置及重复次数。先测基线再优化，不编造性能成绩。

## 9. 官方资料入口

以下为学习入口，具体安装步骤与兼容性以所选版本官方说明为准；本手册未在线验证当前最新版本。

- Docker Compose：https://docs.docker.com/compose/
- Apache Kafka：https://kafka.apache.org/documentation/
- Apache Flink：https://flink.apache.org/ （选择对应版本文档）
- MySQL：https://dev.mysql.com/doc/
- DB-GPT：https://github.com/eosphoros-ai/DB-GPT
- DB-GPT 文档：https://docs.dbgpt.cn/
- Python：https://docs.python.org/3/
- MCP：https://modelcontextprotocol.io/

## 10. 最终交付清单

- [ ] 需求、架构、数据字典、来源与许可说明
- [ ] 可重建的 Compose 环境和版本锁定
- [ ] 爬虫或明确标注的替代数据源、可复现模拟器
- [ ] Kafka raw/clean/error 三类 topic 与 Flink 清洗作业
- [ ] MySQL DDL、幂等入库、指标 SQL、聚合与质量报告
- [ ] DB-GPT 问数、只读权限与执行前 SQL 校验
- [ ] 至少七类问题的可视化和分析结论
- [ ] 端到端评测、运行说明、GitHub 仓库和演示视频

**完成标准：** 在另一台具备相应环境的机器上，按照 README 使用小样本重新运行完整链路，并得到可复核的查询结果。四周只是计划，若延期优先保留核心链路与安全、数据质量，不以增加功能数量代替项目完成度。
