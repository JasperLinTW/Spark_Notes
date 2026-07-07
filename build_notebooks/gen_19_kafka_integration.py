from nbhelper import NB

nb = NB(title="第 19 課:Kafka 整合")

nb.md("""
# 第 19 課:Kafka 整合 📨

Structured Streaming 談過怎麼「持續處理一份會長大的表」,但資料到底**從哪裡來**?
在真實世界,答案九成是 **Apache Kafka**。這一課把 Spark 和 Kafka 接起來:
怎麼讀、怎麼寫、offset 誰來管、exactly-once 怎麼來,以及最重要的——
**本機沒有 Kafka 時,你怎麼把整條 pipeline 練到滾瓜爛熟**。

> ℹ️ 本節有不少 cell 為觀念/指令示範,標記 **[需 Kafka]** 或 **[不需執行]** 的 cell 是給你在
> 真實環境跑的。但本課會提供一條**用 file source 模擬 Kafka**、你本機真的能跑一次的等價 pipeline
> (解析 → 開窗聚合 → sink),把肌肉記憶練起來。
""")

nb.md("""
## 學習目標
- 說得出**為什麼 Kafka 是最常見的串流來源**(解耦、可重播、高吞吐、多消費者)。
- 對得上 Kafka 的 topic / partition / offset / consumer group 與 **Spark 端**的關係。
- 用 `readStream.format("kafka")` 讀取,並知道 **value 是 binary、必須 `CAST` 再 `from_json`**。
- 用 `writeStream.format("kafka")` 寫出(key / value / topic / checkpointLocation)。
- 講清楚 Spark 端的 **offset 管理與 exactly-once** 為什麼**不靠 consumer group commit**。
- 在**本機無 Kafka** 的情況下,用 file source 跑完一條「解析 → 開窗聚合」的等價 pipeline。
""")

nb.md("""
## 先修 / 前置
- **第 17 課:Structured Streaming 基礎**(readStream/writeStream、trigger、output mode)。
- **第 18 課:Watermark 與視窗聚合**(event-time、`withWatermark`、`window`、late data)。
- 本機需要:events.jsonl(`../data/events.jsonl`)——本課會把它切片,模擬 Kafka 訊息。
- 真正連 Kafka 需要額外套件(見下方,標 [需 Kafka / 需套件]),本機模擬則**不需要**。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第19課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")     # 單機資料小,降低 shuffle 分區數
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 需要真的連 Kafka?先記住這一行

Spark 核心**不內建** Kafka connector,要額外掛套件(版本要對齊你的 Spark / Scala 版本):

```bash
# Scala 2.13、Spark 4.0.0 的座標;啟動時用 --packages 下載
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 your_job.py
```

或在建立 SparkSession 時用 config(第一次會連網下載 jar):

```python
.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0")
```

> ℹ️ 本課**本機一定要跑**的 SparkSession(上一個 cell)**故意不掛這個套件**——因為我們用 file source
> 模擬,不連 Kafka。凡是標 **[需 Kafka / 需套件]** 的 cell,才需要把上面的 `spark.jars.packages` 加回去。
""")

nb.divider("一、Kafka 為何是最常見的串流來源")

nb.md("""
## 1. 為什麼串流幾乎都接 Kafka?

把 Kafka 想成一條**持久化、可重播的 log**(不是傳統的「取了就消失」的 queue)。它解決四件事:

- **解耦(decoupling)**:producer 只管寫,consumer 只管讀,兩邊不需要同時在線、不需要互相認識。
  上游服務改版、下游分析壞掉,彼此不影響。
- **可重播(replayable)**:訊息按 offset 存在磁碟(依保留期),下游可以**從任意 offset 重讀**。
  Spark job 掛掉重啟、或你想重算昨天的資料,都靠這個。
- **高吞吐(high throughput)**:順序寫磁碟 + 零拷貝 + partition 水平擴展,單叢集輕鬆百萬 msg/s。
- **多消費者(multi-subscriber)**:同一份資料,即時看板、風控、資料湖入湖可以**各讀各的**,互不干擾。

> 對比:如果用資料庫輪詢(polling)當串流來源,你會遇到「取了怎麼標記已讀」「重讀很難」
> 「輪詢造成負載」——這些 Kafka 用 offset + 保留期一次解決。
""")

nb.md("""
## 2. Kafka 的四個核心名詞,以及它們對應到 Spark 的什麼

| Kafka 概念 | 白話 | 對應到 Spark 端 |
|-----------|------|----------------|
| **topic** | 一類訊息的邏輯名稱(像資料表名) | `subscribe` 的目標 |
| **partition** | topic 底下的平行單位,訊息在 partition 內**嚴格有序** | **每個 Kafka partition → Spark 的一個 task**(讀取平行度直接由此決定) |
| **offset** | 訊息在 partition 內的序號(單調遞增) | Spark **自己把「讀到哪個 offset」寫進 checkpoint**,failure 後從那續讀 |
| **consumer group** | 一群 consumer 分攤 partition、共享 commit 的進度 | **Spark 不用它管進度!** offset 由 checkpoint 管,不走 group commit(見第四節) |

兩個關鍵推論,先記住,後面反覆出現:

1. **讀取平行度 = topic 的 partition 數**。topic 只有 3 個 partition,你給 Spark 再多 core 也只有 3 個 task 在讀。
2. **Spark 用 checkpoint 管 offset,不依賴 Kafka 的 consumer group offset commit**。
   這是 Spark 能做到端到端保證的基礎,也是新手最常誤解的地方。
""")

nb.divider("二、用 readStream 讀取 Kafka")

nb.md("""
## 3. `readStream.format("kafka")`:必要 options 與產出 schema  [需 Kafka / 需套件]

> ℹ️ 這個 cell 需要連到真的 Kafka broker,本機沒有就**不要執行**;先看懂每個 option。

必要 / 常用 options:

| option | 說明 |
|--------|------|
| `kafka.bootstrap.servers` | broker 位址,如 `localhost:9092`(**必填**) |
| `subscribe` | 訂閱的 topic(可逗號多個)。二選一:`subscribePattern`(regex)、`assign`(指定 partition) |
| `startingOffsets` | 起始位置:`earliest` / `latest` / JSON 指定每個 partition。**只在第一次(無 checkpoint)生效** |
| `endingOffsets` | 結束位置,**只有 batch 讀(`spark.read`)才有意義**,串流讀會被忽略 |
| `maxOffsetsPerTrigger` | 每個 micro-batch 最多讀幾筆(控速,避免第一批爆量) |

Kafka source 產生的 **schema 是固定的**:

```
key       binary      -- 訊息 key(常放路由/分區鍵)
value     binary      -- 訊息內容,★真正的 payload,是 binary★
topic     string
partition int
offset    long
timestamp timestamp   -- broker 或 producer 的時間戳
timestampType int
```

**重點:`value` 是 `binary`,直接 show 會是亂碼。** 一定要 `CAST(value AS STRING)` 再用 `from_json` 配 schema 解析。
""")

nb.code("""
# [需 Kafka / 需套件] —— 本機無 Kafka 請勿執行;需先掛 spark.jars.packages(見前面)
# 讀取 Kafka topic,並示範「value 是 binary → cast string → from_json」的標準三步

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "events")           # 訂閱 events topic;多個用逗號,或改 subscribePattern
    .option("startingOffsets", "earliest")   # 第一次從頭讀;有 checkpoint 後此值被忽略
    .option("maxOffsetsPerTrigger", "5000")  # 每批最多 5000 筆,避免歷史資料一次灌爆
    .load()
)

# raw 的 schema 是固定的:key/value(binary)、topic/partition/offset/timestamp...
raw.printSchema()

# 定義 payload 的 schema(對應 events.jsonl 的結構)
event_schema = T.StructType([
    T.StructField("event_id", T.LongType()),
    T.StructField("type", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("user", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("device", T.StringType()),
    ])),
    T.StructField("props", T.MapType(T.StringType(), T.StringType())),
])

# ★三步:cast value 為 string → from_json 解析 → 展平需要的欄位
parsed = (
    raw
    .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS json_str",
                "topic", "partition", "offset", "timestamp")
    .withColumn("data", F.from_json("json_str", event_schema))
    .select("timestamp", "partition", "offset", "data.*")
)
parsed.printSchema()
""")

nb.md("""
### 這段在做什麼(把三步刻進腦裡)

1. **`CAST(value AS STRING)`**:Kafka 的 payload 是 bytes,先轉字串。忘了這步,`from_json` 會對著 binary 發呆。
2. **`from_json(json_str, schema)`**:用你給的 schema 把 JSON 字串解析成 struct。
   schema 對不上的欄位會變 `null`(不是報錯——這是踩坑重點,見第七節)。
3. **`data.*`**:把 struct 展平成一般欄位,之後就能像普通 DataFrame 一樣 `groupBy` / `window`。

> 為什麼不用 `spark.read.json` 自動推斷 schema?串流**不允許**推斷 schema(每批資料不同,推斷不穩定)。
> 串流一律**明確給 schema**,這也讓 schema 演進在你掌控之中。
""")

nb.divider("三、用 writeStream 寫回 Kafka")

nb.md("""
## 4. `writeStream.format("kafka")`:把結果寫回 Kafka  [需 Kafka / 需套件]

寫回 Kafka 時,Spark 只認得**特定欄位名**:

| 欄位 | 型別 | 說明 |
|------|------|------|
| `topic` | string | 目標 topic(也可用 `.option("topic", ...)` 統一指定,就不必帶這欄) |
| `key` | string / binary | 訊息 key(決定進哪個 partition;同 key 進同 partition → 保序)。可省略 |
| `value` | string / binary | 訊息內容(**必填**)。通常把多欄 `to_json` 成一個字串 |

所以寫回前,要先把 DataFrame **整形成 key / value(/ topic)** 這幾欄。
另外 **`checkpointLocation` 必填**——沒有它,Spark 無從記錄寫到哪、也無法容錯。
""")

nb.code("""
# [需 Kafka / 需套件] —— 本機無 Kafka 請勿執行
# 把上一段 parsed 的結果,整形成 key/value 再寫回另一個 topic

out = (
    parsed
    .select(
        F.col("data.user.id").cast("string").alias("key"),          # 用 user id 當 key → 同用戶進同 partition
        F.to_json(F.struct("event_id", "type", "ts")).alias("value") # 多欄打包成 JSON 字串當 value
    )
)

query = (
    out.writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("topic", "events_enriched")                    # 目標 topic
    .option("checkpointLocation", "/tmp/ckpt_kafka_sink")  # ★必填:offset/進度存這裡
    .outputMode("append")
    .start()
)
# query.awaitTermination(30)   # 真實環境跑一段時間
# query.stop()                 # 記得收尾
""")

nb.divider("四、offset 管理與 exactly-once")

nb.md("""
## 5. offset 誰管?為什麼 exactly-once 不靠 consumer group?

新手最大的誤解:「Spark 是 Kafka 的 consumer,所以進度應該存在 Kafka 的 consumer group 裡。」**錯。**

**Spark 自己用 checkpoint 管 offset:**
- 每個 micro-batch **開始前**,Spark 把「這批要讀的 offset 範圍」寫進 checkpoint 的 `offsets/` 目錄(WAL,預寫)。
- 批次**成功處理**後,寫進 `commits/`。
- Job 掛掉重啟時,Spark 讀 checkpoint:沒 commit 的批次會用**同一組 offset 範圍重跑**(deterministic replay),
  所以每筆資料的處理結果不會變。

**為什麼不靠 Kafka consumer group 的 offset commit?**
- consumer group commit 是「讀到就 commit」,和「下游有沒有真的算完 / 寫出去」**脫鉤**——這只能給你 at-least/at-most-once。
- Spark 要的是**「offset 前進」和「結果落地」綁在同一個原子單位**裡,這只有 Spark 自己管 checkpoint 才做得到。
- 所以 Spark 讀 Kafka 時,**你不會、也不該去看 Kafka 的 consumer group lag**(那個數字對 Spark 沒意義)。

**端到端 exactly-once 的完整條件(記這條公式):**

```
可重播來源(Kafka replay)  +  Spark checkpoint 記 offset  +  冪等 / 交易性 sink
= end-to-end exactly-once
```

- 少了**冪等/交易 sink**(例如寫到只支援 append 的普通檔案),失敗重跑會**重複寫**,退回 at-least-once。
- Delta Lake / 支援 idempotent producer 的 Kafka sink / 用 `foreachBatch` + 交易 upsert,才是端到端保證的那塊拼圖。
""")

nb.md("""
> ⚠️ **絕對不要**在 Spark 讀 Kafka 時「手動 commit offset」或「設一個 `group.id` 想用它管進度」。
> Spark 會自己指派內部 group,你手動 commit 只會製造混亂,而且**根本不影響** Spark 從 checkpoint 續讀的行為。
> 要「換位置重讀」,正確做法是:**換一個新的 checkpointLocation**(或清掉舊的),再用 `startingOffsets` 指定。
""")

nb.divider("五、本機沒有 Kafka?這樣練")

nb.md("""
## 6-A. 用 Docker 起一個 Kafka(KRaft 模式,免 ZooKeeper)  [不需執行]

想在自己機器上玩真的 Kafka,最省事是 Docker。以下 `docker-compose.yml` 用 bitnami/kafka 的
**KRaft 模式**(Kafka 3.x 後可不用 ZooKeeper):

```yaml
# docker-compose.yml
services:
  kafka:
    image: bitnami/kafka:3.7
    ports:
      - "9092:9092"
    environment:
      - KAFKA_CFG_NODE_ID=0
      - KAFKA_CFG_PROCESS_ROLES=controller,broker
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@kafka:9093
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      - ALLOW_PLAINTEXT_LISTENER=yes
```

啟動:

```bash
docker compose up -d          # 背景啟動
docker compose logs -f kafka  # 看 log 確認起來了
docker compose down           # 玩完關掉
```
""")

nb.md("""
## 6-B. 建 topic、灌資料、讀資料(console 工具)  [不需執行]

進到容器裡用 Kafka 自帶的 CLI(路徑依 image 而定,bitnami 在 `/opt/bitnami/kafka/bin`):

```bash
# 建一個 3 partitions 的 topic(partition 數 = Spark 讀取平行度上限)
docker exec -it <container> kafka-topics.sh \\
  --bootstrap-server localhost:9092 --create --topic events --partitions 3 --replication-factor 1

# console producer:一行一則訊息,貼 JSON 進去就是一則 event
docker exec -it <container> kafka-console-producer.sh \\
  --bootstrap-server localhost:9092 --topic events
# 然後貼:{"event_id":1,"type":"purchase","ts":"2024-01-26 14:34:00","user":{"id":2204,"device":"web"},"props":{}}

# console consumer:從頭把 topic 內容印出來,驗證有沒有進去
docker exec -it <container> kafka-console-consumer.sh \\
  --bootstrap-server localhost:9092 --topic events --from-beginning
```

> 把 events.jsonl **每一行**當作 producer 的一則訊息 value 貼進去,你就得到一個內容跟本課完全一致的 topic。
""")

nb.md("""
## 6-C. 可跑的模擬 pipeline:file source 假裝成 Kafka ✅（本機真的跑一次）

沒有 Kafka 也能把**核心技能**練到位。關鍵洞察:**Kafka source 產出的 `value` 就是一則 JSON 字串,
file / rate source 一樣能餵給你「每行一則 JSON」。** 我們把 events.jsonl 前 N 行切成幾個小檔,
一個檔案 = 一批「新到的訊息」,用 `readStream.format("text")` 讀進來,**整行當 value string**,
接下來的 `from_json → withWatermark → window → sink` **和真 Kafka 一模一樣**。

先把資料切片到 `/tmp/kafka_sim/`:
""")

nb.code("""
# 把 events.jsonl 前 N 行切成多個小檔,模擬「訊息陸續進來」
# 每一行 = 一則 Kafka 訊息的 value(binary→string 後就是這行 JSON 字串)
import os, shutil, json

SIM_DIR = "/tmp/kafka_sim"
shutil.rmtree(SIM_DIR, ignore_errors=True)   # 每次重跑先清乾淨
os.makedirs(SIM_DIR, exist_ok=True)

N = 3000          # 取前 3000 筆來玩
PER_FILE = 500    # 每個小檔 500 行,模擬 6 個 micro-batch 的量

with open("../data/events.jsonl") as f:
    lines = [next(f) for _ in range(N)]

for i in range(0, len(lines), PER_FILE):
    chunk = lines[i:i + PER_FILE]
    # 檔名補零,確保 file source 讀取順序穩定
    with open(os.path.join(SIM_DIR, f"part_{i//PER_FILE:03d}.jsonl"), "w") as out:
        out.writelines(chunk)

print("切好了:", sorted(os.listdir(SIM_DIR)))
print("每檔第一行(這就是我們要當成 Kafka value 的東西):")
print(open(os.path.join(SIM_DIR, "part_000.jsonl")).readline().strip())
""")

nb.code("""
# ★可跑★ 模擬 pipeline:file source(整行當 value)→ from_json → watermark → window 聚合 → memory sink
# 這條流程和「真 Kafka」的差別只在 source 那一行;解析與聚合完全一致

# 1) 讀入:format("text") 把每一行當成一欄 `value`(string),正好模擬 Kafka value 已 cast 成 string 的狀態
stream_raw = (
    spark.readStream
    .format("text")
    .option("maxFilesPerTrigger", 1)   # 一次只讀一個檔 → 模擬一批訊息一個 micro-batch
    .load(SIM_DIR)
)
# stream_raw 只有一欄:value(string)。這就等同 Kafka 的 CAST(value AS STRING)

# 2) 定義 payload schema(和第三節的 event_schema 相同)
event_schema = T.StructType([
    T.StructField("event_id", T.LongType()),
    T.StructField("type", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("user", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("device", T.StringType()),
    ])),
    T.StructField("props", T.MapType(T.StringType(), T.StringType())),
])

# 3) from_json 解析 → 轉出 event-time 欄位
parsed = (
    stream_raw
    .select(F.from_json("value", event_schema).alias("d"))
    .select(
        F.col("d.event_id").alias("event_id"),
        F.col("d.type").alias("type"),
        F.to_timestamp("d.ts").alias("event_time"),   # ts 字串 → timestamp 當 event-time
        F.col("d.user.device").alias("device"),
    )
)

# 4) withWatermark + window 聚合:每 1 小時視窗、依 type 計數(和第 18 課一致)
agg = (
    parsed
    .withWatermark("event_time", "2 hours")
    .groupBy(F.window("event_time", "1 hour"), F.col("type"))
    .count()
)

# 5) memory sink + trigger(availableNow=True):把現有檔案全部處理完就自動停,不會卡死
query = (
    agg.writeStream
    .format("memory")
    .queryName("event_counts")     # 之後用 spark.sql 查這個記憶體表
    .outputMode("complete")        # 聚合 + 想看全量結果 → complete
    .trigger(availableNow=True)    # ★把目前所有資料處理完就結束,適合本機一次性驗證
    .start()
)
query.awaitTermination()           # availableNow 會在跑完後自己結束
print("模擬 pipeline 跑完,query 是否還在跑:", query.isActive)
""")

nb.code("""
# 讀出 memory sink 的結果:看每個小時視窗、每種 event type 的計數
(spark.sql('''
    SELECT window.start AS win_start, window.end AS win_end, type, count
    FROM event_counts
    ORDER BY win_start, type
''').show(20, truncate=False))

# 保險起見再停一次(availableNow 已結束;這行是好習慣,確保不留 active query)
if query.isActive:
    query.stop()
print("目前 active queries:", [q.name for q in spark.streams.active])
""")

nb.md("""
### 你剛剛做完的,就是真 Kafka pipeline 的全部核心

回頭比對:真 Kafka 版本只是把 **step 1** 換成
`readStream.format("kafka")...load()` 再 `selectExpr("CAST(value AS STRING) AS value")`——
**step 2~5(from_json / watermark / window / sink)一字不改**。
所以本機把這條練熟,上叢集只是換 source 那一行 + 掛套件而已。

> 想更像串流?把 `format("text")` 換成 `format("rate")` 造持續資料,或把 sink 換成寫 Parquet /
> Delta(記得加 `checkpointLocation`),並用 `trigger(processingTime="5 seconds")` +
> `awaitTermination(30)` 跑一段時間後 `query.stop()`——**務必 stop,否則 query 會一直跑卡住 kernel**。
""")

nb.divider("六、端到端 pipeline 骨架")

nb.md("""
## 7. 生產級端到端骨架:Kafka → 解析 → watermark → 開窗聚合 → sink  [需 Kafka / 需套件]

把前面所有片段串成一條「你到職第一週會看到」的骨架。**每一段的職責都標在註解裡。**
本機無 Kafka 請勿執行,但要能逐段講出它在幹嘛。
""")

nb.code("""
# [需 Kafka / 需套件] —— 生產骨架,本機無 Kafka 請勿執行

# (A) SOURCE:從 Kafka 讀,控速避免第一批爆量
src = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker1:9092,broker2:9092")  # 多 broker 容錯
    .option("subscribe", "events")
    .option("startingOffsets", "latest")        # 生產上線常用 latest;要回補歷史才用 earliest
    .option("maxOffsetsPerTrigger", "100000")   # 控速:每批上限,平滑吞吐、避免 OOM
    .load()
)

# (B) PARSE:value 是 binary → cast string → from_json;順手保留 kafka metadata 方便除錯
event_schema = T.StructType([
    T.StructField("event_id", T.LongType()),
    T.StructField("type", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("user", T.StructType([T.StructField("id", T.LongType()),
                                         T.StructField("device", T.StringType())])),
])
parsed = (
    src.selectExpr("CAST(value AS STRING) AS json_str", "topic", "partition", "offset", "timestamp")
       .withColumn("d", F.from_json("json_str", event_schema))
       .select(F.to_timestamp("d.ts").alias("event_time"), "d.type",
               F.col("d.user.device").alias("device"), "partition", "offset")
)

# (C) WATERMARK + WINDOW:宣告可容忍的遲到上限,超過 watermark 的 late data 會被丟棄
agg = (
    parsed.withWatermark("event_time", "10 minutes")   # late data 容忍度
          .groupBy(F.window("event_time", "5 minutes"), F.col("type"))
          .count()
)

# (D) SINK:寫回 Kafka(或改 Delta / foreachBatch upsert 做交易性 sink)
#     checkpointLocation ★必填★:offset + 聚合狀態都存這,failure 後從這續跑
sink = (
    agg.select(F.col("type").alias("key"),
               F.to_json(F.struct("window", "type", "count")).alias("value"))
       .writeStream.format("kafka")
       .option("kafka.bootstrap.servers", "broker1:9092")
       .option("topic", "event_5min_counts")
       .option("checkpointLocation", "/data/ckpt/event_5min_counts")  # 每個 query 一個獨立目錄
       .outputMode("update")               # 視窗計數更新就輸出(配合 watermark 清狀態)
       .trigger(processingTime="30 seconds")
       .start()
)
# sink.awaitTermination()   # 生產上長跑;測試時用 awaitTermination(60) 後 sink.stop()
""")

nb.divider("七、踩坑與面試點")

nb.md("""
## 8. 踩坑清單(每一條都有人真的中過)

> ⚠️ **`startingOffsets` 用錯 earliest / latest**:`latest` 只讀「你連上之後才進來的新訊息」,
> **歷史資料全漏**;`earliest` 從頭讀,歷史大 topic 第一批可能爆量。回補歷史用 `earliest`,
> 純接新資料用 `latest`。而且**只在第一次(無 checkpoint)生效**,之後一律以 checkpoint 為準。

> ⚠️ **忘了 `CAST(value AS STRING)`**:`value` 是 binary,直接 show 是亂碼、直接 `from_json` 解不出東西。
> 標準三步永遠是 cast string → from_json → 展平。

> ⚠️ **`maxOffsetsPerTrigger` 沒設 → 第一批爆量**:接一個已經堆了幾億筆的舊 topic,
> 第一個 micro-batch 會想一次吞完 → OOM / 巨大延遲。上線前務必設一個合理上限來控速。

> ⚠️ **schema 變動 → `from_json` 悄悄變 `null`**:上游多加/改欄位,你的 schema 對不上時,
> `from_json` **不報錯**,而是把對不上的欄位塞 `null`。要主動監控 null 率,或用寬鬆 schema + 後處理。

> ⚠️ **忘了 `checkpointLocation`**:writeStream 沒給它會直接報錯或無法容錯;而且**每個 query 要用獨立目錄**。

> ⚠️ **多個 query 共用同一個 checkpoint 目錄**:offset / 狀態會互相踩踏,導致資料錯亂或啟動失敗。
> 一條 query 一個 checkpointLocation,天條。
""")

nb.md("""
## 9. 面試會問(把答案講成一段話)

**Q1:Spark 讀 Kafka 怎麼保證 exactly-once?**
> 靠三件事湊齊:Kafka 可重播(replay)、Spark 用 **checkpoint 記 offset**(每批前預寫 offset 範圍、成功後 commit,
> failure 後用同一組 offset **deterministic 重跑**)、以及**冪等或交易性的 sink**。三者缺一,只能到 at-least-once。

**Q2:為什麼不用 Kafka 的 consumer group offset 來管進度?**
> 因為 consumer group commit 和「下游是否真的算完並落地」脫鉤,只能給 at-least/at-most-once。
> Spark 要把「offset 前進」和「結果落地」綁進同一個原子單位,只有自己管 checkpoint 才做得到;
> 所以看 Kafka 的 consumer lag 對 Spark 沒意義。

**Q3:`maxOffsetsPerTrigger` 的作用?**
> 限制每個 micro-batch 最多讀多少筆,用來**控速**:平滑吞吐、避免接舊 topic 時第一批一次吞太多而 OOM 或延遲爆炸。

**Q4:Spark 讀 Kafka 的平行度由什麼決定?**
> 由 **topic 的 partition 數**決定——每個 Kafka partition 對應一個 Spark task。partition 太少會限制吞吐,
> 給再多 executor core 也用不上。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:改變切片粒度,觀察 micro-batch**

把模擬 pipeline 的 `PER_FILE` 改成 1000(每檔 1000 行)、`maxFilesPerTrigger` 改成 2,
重跑一次,觀察:視窗計數的結果會不會變?為什麼「怎麼切檔」不影響最終聚合結果?
(提示:想想 event-time 聚合和「資料以什麼順序/批次進來」的關係。)
""", starter="""# 修改 PER_FILE 與 maxFilesPerTrigger 後,重跑切片 + pipeline + 查詢三個 cell
""")

nb.exercise("""
**練習 2:把 sink 換成檔案並加 checkpoint**

把模擬 pipeline 的 memory sink 換成寫 Parquet:
`format("parquet").option("path", "/tmp/out_parquet").option("checkpointLocation", "/tmp/out_ckpt")`,
output mode 改成 `append`(檔案 sink 不支援 complete),聚合改成不開窗的簡單計數或直接輸出 parsed。
跑完後用 `spark.read.parquet(...)` 讀回來確認。記得 `trigger(availableNow=True)` 收尾。
""", starter="""# 提示:檔案 sink 只支援 append,所以不能配 complete 的開窗聚合;可先輸出 parsed 明細
""")

nb.exercise("""
**練習 3:模擬 schema 變動的踩坑**

在 event_schema 裡故意把 `type` 欄位改名成 `event_type`(Kafka 端沒有這欄),重跑解析,
觀察 `from_json` 出來的 `event_type` 是不是整欄 `null`,而且**不會報錯**。
想一想:生產環境你要怎麼**及早發現**這種 schema drift?
""", starter="""# 改 schema 後重跑,對 parsed 做 .filter(F.col("event_type").isNull()).count() 之類的檢查
""")

nb.note("把「Kafka 名詞 ↔ Spark 對應」「exactly-once 三要素」「value 三步 cast→from_json→展平」用自己的話寫下來。")

nb.md("""
## 📋 本課小抄

| 項目 | 重點 / 指令 |
|------|-------------|
| 掛套件 | `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0`(或 `spark.jars.packages`) |
| 讀 | `readStream.format("kafka").option("kafka.bootstrap.servers", ...).option("subscribe", ...)` |
| 起始位置 | `startingOffsets` = `earliest`(回補歷史)/ `latest`(只接新的);只第一次生效 |
| 控速 | `maxOffsetsPerTrigger`(每批上限,防第一批爆量) |
| value 解析 | **`CAST(value AS STRING)` → `from_json(schema)` → `data.*` 展平**(三步) |
| Kafka source schema | key, value(**binary**), topic, partition, offset, timestamp |
| 寫 | `writeStream.format("kafka")`,DataFrame 要有 `key`/`value`(/`topic`)+ `checkpointLocation` |
| offset 誰管 | **Spark checkpoint**,不靠 consumer group commit;換位置重讀 → 換 checkpoint 目錄 |
| exactly-once | 可重播來源 + checkpoint 記 offset + 冪等/交易 sink |
| 讀取平行度 | = topic 的 **partition 數**(每 partition → 一個 task) |
| 本機無 Kafka | file/rate source 餵「每行一則 JSON」→ from_json → window → memory sink,`trigger(availableNow=True)` |
| 收尾 | 一律 `query.stop()`;跑完用 `availableNow` 或 `awaitTermination(timeout)` 收尾,別卡死 kernel |

## 📖 延伸閱讀
- Structured Streaming + Kafka Integration Guide:https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html
- Structured Streaming Programming Guide:https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- Kafka 官方文件(topic/partition/offset/consumer group):https://kafka.apache.org/documentation/
- 下一課:進到「交易性 sink 與 Delta Lake 串流」,把本課的 exactly-once 拼圖補齊。
""")

nb.save("../notebooks/19_kafka_integration.ipynb")
