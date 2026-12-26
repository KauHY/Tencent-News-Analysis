# 腾讯新闻分析项目 · 第二周 Kafka 消息链路与 Flink 实时处理

本页保留第二周的任务安排和验收口径。当前实现、实测数字和启动入口见[第二周验收记录](./第二周验收记录.md)与[README](../README.md#运行-flink-清洗作业)。

[腾讯新闻爬虫](../crawler/tencent_news.py)将新闻及点赞、收藏、转发累计计数写入 Kafka 的 `news_raw`。[README](../README.md) 记录了按分区和偏移量回读的样例。第二周要让 Flink 接手这些消息，另接一条模拟行为流，做到**合法记录可回读、异常记录可定位、重复事件可识别、作业重启后可恢复**。

## 整体架构

实线表示已有代码实现的读写方向，虚线表示本周待接通的部分。新闻和行为分别进入各自的主题，共用一条异常通道。

```mermaid
flowchart TD
    A["腾讯新闻爬虫 · 新闻与累计计数"] --> N["Kafka · news_raw"]
    P["Python 测试生产者 · 三字段新闻"] --> N
    S["固定样本 · 模拟行为"] -.-> B["Kafka · behavior_raw"]
    N -.-> F["Flink · 解析、校验、标准化"]
    B -.-> F
    F -.->|新闻与快照| C["Kafka · news_clean"]
    F -.->|行为事件| D["按 event_id 去重"]
    D -.->|首次出现| E["Kafka · behavior_clean"]
    D -.->|内容相同| M["重复计数"]
    F -.->|解析或校验失败| X["Kafka · news_error"]
    D -.->|同 ID 内容冲突| X
    C --> T["测试消费者 · 打印新闻"]
```

### 制定计划时的进度与本周任务

| 环节 | 当前进度 | 本周要完成的工作 |
|---|---|---|
| 新闻采集 | 爬虫支持 15 个频道，按 `news_id` 单轮去重，可将 Kafka 已确认的消息追加到 JSONL | 保留中文频道和三项可空计数，补充采集时间、来源和版本信息 |
| Kafka | [第一周记录](./第一周环境与系统架构.md)显示已建两组 raw、clean 主题。[Compose](../compose.yaml) 关闭了自动建主题 | 复查四个主题，补建异常主题，明确消息格式和分区键 |
| 模拟行为 | `simulator/` 暂无实现，仓库中尚无固定事件样本 | 生成可复现的事件集，补齐 JSONL 回放程序 |
| Flink | [镜像构建文件](../docker/flink/Dockerfile)已包含 Kafka SQL connector；`flink-job/` 暂无可提交作业 | 实现两路输入、清洗、去重、异常分流和状态恢复 |
| 输出验证 | [测试消费者](../tests/test_consumer.py)只监听 `news_clean` | 补验行为和异常输出，逐批核对数量及 ID，交给第三周入库 |

制定计划时 `docker compose config --services` 已能解析四个服务，当时 Docker Desktop 的 Linux 引擎连接失败。后续本机复查结果见验收记录。

## 第二周任务安排

以下命令在项目根目录用 Windows PowerShell 执行。五天的任务安排沿用[四周实操手册第二周](./腾讯新闻智能数据分析Agent_四周实操手册.md#4-第二周kafka-消息链路与-flink-实时处理)，频道和互动量采用[项目业务需求](./requirements.md)中的定义。

### Day 1 · 核对主题，确定消息协议

1. **启动基础服务。** 打开 Docker Desktop，确认 `docker version` 显示 Server 信息。首次构建或更换连接器时，先由 JobManager 构建两个 Flink 服务共用的镜像。

   ```powershell
   docker version
   docker compose config --quiet
   docker compose build jobmanager
   docker compose up -d kafka jobmanager taskmanager
   docker compose ps
   Invoke-RestMethod http://127.0.0.1:8081/overview
   ```

2. **复用现有主题。** 手册按 raw、clean、error 三类组织消息。项目已按新闻和行为拆分前两类，本周建议新增共用的 `news_error`，用原主题名区分错误来源。Windows 客户端连接 `127.0.0.1:9092`，容器内连接 `kafka:29092`。

   ```powershell
   $topics = 'news_raw', 'behavior_raw', 'news_clean', 'behavior_clean', 'news_error'
   foreach ($topic in $topics) {
       docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
       docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic $topic
   }
   ```

   新主题按开发环境设置 3 个分区、1 个副本。已有主题保留原配置，记录实际分区数，并检查每个分区是否有可用的 Leader。

3. **定义消息协议。** 在 `schemas/` 分别定义新闻、行为和异常消息的 JSON Schema。新消息用 UTF-8 JSON，外层统一为 `schema_version`、`message_type`、`ingested_at`、`payload`。新闻和行为均以 `news_id` 为 Kafka key，行为去重时在 Flink 内按 `event_id` 重新分组。

   ```json
   {
     "schema_version": 1,
     "message_type": "event",
     "ingested_at": "2026-12-05T02:31:00Z",
     "payload": {
       "event_id": "w2-evt-001",
       "news_id": "w2-news-001",
       "event_type": "favorite",
       "event_time": "2026-12-05T02:30:15Z",
       "data_origin": "synthetic"
     }
   }
   ```

   **兼容已有数据。** 当前爬虫发七字段扁平 JSON，[测试生产者](../producer/test_producer.py)只发 `news_id`、`title`、`category`。先让 Flink 识别这两种旧新闻，再切换生产端。旧消息缺少的计数保留为 `null`，未知来源和采集时间留空并标记为旧格式。显式声明了未知版本的消息进入异常主题。

### Day 2 · 留存新闻样本，补齐行为生产者

1. **回读一条新闻。** 以下命令会实际向 `news_raw` 写入新闻。每次使用新文件，避免爬虫的追加模式混入上次样本。

   ```powershell
   $batch = Get-Date -Format 'yyyyMMdd-HHmmss'
   New-Item -ItemType Directory -Force -Path "data/sample/$batch" | Out-Null
   .\.venv\Scripts\python.exe crawler/tencent_news.py --channels AI --limit 1 --output "data/sample/$batch/news.jsonl"
   ```

   若日志为 `news_raw[2] offset=0`，用下面的命令回读。实际操作时替换分区号和偏移量，核对日志、JSONL 和回读消息的 `news_id` 一致。

   ```powershell
   docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic news_raw --partition 2 --offset 0 --max-messages 1 --timeout-ms 10000
   ```

2. **准备固定事件。** 在 `simulator/` 记录随机种子和时间范围，从样本中选取已有 `news_id` 生成 `events.jsonl`。同一批次重放时复用原 `event_id` 和 `event_time`。采集受限时可用标明 `synthetic` 的新闻样本。
3. **编写回放程序。** 新增 `producer/send.py`，逐行读取 JSONL，先发新闻再发事件。首轮合计发送 10 条，设置 `acks=all`、有限重试和发送超时，记录成功数量、分区、偏移量及失败行号。爬虫已向 `news_raw` 投递过的新闻，在同一批次直接引用其 ID。完整回放时使用独立测试主题。

### Day 3 · 提交 Flink 消费作业

1. **建立工程。** 本周建议在 `flink-job/` 使用 Java DataStream，便于处理异常侧输出和按 ID 保存状态。按项目的 Flink 1.20.3 核对 Kafka DataStream 连接器依赖，记录构建方式、作业入口和提交命令。现有镜像带有 SQL 连接器，打包前检查重复依赖。
2. **先验证消费。** 使用独立消费组 `flink-clean-v1` 读取两类 raw 主题，首次联调从 `earliest` 读取。保留原始字节、key、主题、分区和偏移量，再逐条解析。让一条损坏的 JSON 和一条正常记录连续到达，确认正常记录仍可处理。
3. **验证状态保存。** 在 [Flink 控制台](http://127.0.0.1:8081)确认作业为 `RUNNING`、TaskManager 已注册、输入计数随发送增长。建议从 30 秒一次的 checkpoint 开始，存到两个容器共享的 `file:///opt/flink/checkpoints`。记录一次成功的检查点及其路径，供 Day 5 恢复验证。

### Day 4 · 校验、标准化和去重

| 输入场景 | Flink 处理规则 | 验收时检查 |
|---|---|---|
| 新闻标题与频道 | 去除标题首尾空白，将原频道存入 `raw_category`，标准板块写入 `category` | `房产 → real_estate`、`NBA → sports`、`AI → technology`。无法归类时保留原值并归入 `other` |
| 新闻累计计数 | 保留 `like_count`、`favorite_count`、`share_count`，只接受非负整数或 `null` | 缺失值和明确的零值可区分。相同新闻的新快照允许更新，各轮累计值不能相加 |
| 模拟行为 | 校验 ID、来源和带时区的 `event_time`，统一转为 UTC，单独保留 `ingested_at` | 合法类型为 `like`、`favorite`、`share`、`click`。点赞、收藏、转发计入综合互动量，点击单列 |
| 事件重复 | 按 `event_id` 保存规范化后的业务内容，状态 TTL 初设 7 天。比较时排除本次投递的 `ingested_at` | 同 ID 同内容只计一次；同 ID 不同内容记冲突；同一毫秒的不同 ID 均保留 |
| 消息异常 | 解析失败、未知版本、类型与主题不符、必填字段缺失、非法时间或枚举进入 `news_error` | 保留原 key、来源主题、分区、偏移量、错误码、处理时间和脱敏后的原消息 |

**两类数据分开验收。** 页面显示的累计点赞数无法还原每次点赞的发生时间。将公开计数作为快照保存，按日统计使用行为的 `event_time`，模拟事件与公开快照分别标明来源。

### Day 5 · 写回 Kafka，验证重启恢复

1. **接通输出。** 新闻写入 `news_clean`，事件写入 `behavior_clean`，异常写入 `news_error`。首版按至少一次投递设计，第三周用 MySQL 主键处理重放。现有消费者可在单独的终端查看新闻输出，按 `Ctrl+C` 结束监听。

   ```powershell
   .\.venv\Scripts\python.exe tests/test_consumer.py
   ```

2. **核对固定批次。** 为本轮样本设置唯一的 ID 前缀。发送前和作业处理完毕后各执行一次以下命令，记录各输出分区的末尾偏移量。若有其他批次并行写入，按消息 ID 和异常记录的来源偏移量核对本批结果。先发送关联新闻，再发送下表中的 115 条行为消息。新闻数量单独记录，冲突测试另开一批。

   ```powershell
   foreach ($topic in 'news_clean', 'behavior_clean', 'news_error') {
       docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic $topic --time latest
   }
   ```

   | 行为输入 | 预期结果 | 核对方法 |
   |---|---|---|
   | 100 条唯一合法事件 | `behavior_clean` 新增 100 条 | 逐一比对 ID，检查有效事件无遗漏 |
   | 重放其中 10 条 | 重复计数增加 10，clean 和 error 均无新增 | 比对重复计数及输出偏移量 |
   | 5 条非法事件 | `news_error` 新增 5 条 | 各发一条损坏 JSON、未知版本、缺 ID、非法行为、错误时间，核对错误码 |

3. **恢复后重放。** 待上述事件进入已完成的 checkpoint，再重启测试作业并确认从该检查点恢复。在 TTL 内重发同一批 10 个 ID，预期新增 0 条有效事件。随后修改其中一个 ID 的行为类型再发一次，预期新增 1 条冲突异常。最后发送一个新 ID，确认能正常输出。

## 联调排查与交付

| 现象 | 优先检查 | 复查方法 |
|---|---|---|
| Docker 提示找不到 `dockerDesktopLinuxEngine` | Docker Desktop 的 Linux 引擎状态 | `docker version` 能显示 Server 后，再执行 Day 1 的命令 |
| `news_raw` 有消息，`news_clean` 为空 | 是否已提交作业、输入主题和消费组位置、旧格式是否被拒绝 | 查 Flink 输入输出计数和 `news_error`，用同一个 `news_id` 追踪 |
| 测试消费者输出过多 | 默认从最早的可用偏移量读取三类输出 | 传入单个主题并用 `--max-messages` 限制条数，或按分区和偏移量回读 |
| 重启后重复输出 | 恢复路径、状态 TTL、重放时的事件 ID | 对照检查点、批次 ID 和重复计数，记录故障恢复期间的重复投递 |

验收后提交消息 Schema、固定样本与生成规则、生产者、Flink 工程及启动说明。周报附上主题配置、作业截图、检查点路径、三类输出样例和预期与实测数量，注明未通过项。完成代码提交和复核后再创建 `week2` 标签。第三周从两条 clean 主题开始接入 MySQL。
