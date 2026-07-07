from nbhelper import NB

nb = NB(title="第 17 課:Structured Streaming 基礎")

nb.md("""
# 第 17 課:Structured Streaming 基礎 🌊

從這一課開始進入**串流**世界。很多人以為串流是另一套完全不同的技術,要重學一次;
Structured Streaming 最聰明的地方就是告訴你:**別重學**。你把一條無止盡的串流,
想成一張「**不斷長高的表**」(unbounded table),然後用你已經很熟的 DataFrame API 去查它——
Spark 會在背後把「持續有新資料進來」這件事幫你處理掉。

這一課我們會在**本機真的把 streaming query 跑起來**(用 rate source 與 file source),
並學會怎麼**優雅地停止**它,不讓 notebook 卡死。
""")

nb.md("""
## 學習目標
- 建立「串流 = 不斷增長的表」的心智模型,理解 micro-batch 執行模型(以及 continuous 模式)。
- 分清楚 **trigger** 的種類(default / processingTime / once / availableNow)與各自用途。
- 用 **rate source** 與 **file source** 在本機跑出你的第一個 streaming query,並會 `query.stop()`。
- 理解 **event time vs processing time**,會用 `window()` 做時間視窗聚合。
- 理解 **watermark**(`withWatermark`)如何處理遲到資料與清理狀態。
- 說得出 **output mode**(append / update / complete)的差異、限制與和 watermark 的關係。
- 說得出 **exactly-once** 靠哪三根柱子(checkpoint + 可重播 source + 冪等 sink)。
""")

nb.md("""
## 先修 / 前置
- 建議先讀:第 01 課(partition / shuffle)、第 03 課(DataFrame API)、第 06 課(explain / Catalyst)。
- 資料檔:`../data/events.jsonl`(巢狀事件,每行一個 JSON,含 `ts` 事件時間欄)。
- 環境:單機 `local[*]` 即可,不需要叢集,也不需要 Kafka(那是第 19 課)。

> ℹ️ 本課所有 code cell **都能在本機跑**。每個 streaming query 都會用 `trigger(availableNow=True)`
> 或 `processingTime` + `stop()` 讓 cell **一定會結束**,不會把 notebook 卡住。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第17課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")     # 串流聚合也走 shuffle,單機降到 8
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
> ⚠️ 小提醒:AQE(`spark.sql.adaptive.enabled`)主要作用在**批次**查詢;Structured Streaming 的
> micro-batch 不會套用 AQE 的動態重規劃。這個 config 留著無害,但別期待它在串流裡幫你調 partition。
""")

nb.divider("一、心智模型:串流是一張不斷長高的表")

nb.md("""
## 1. 批次 vs 串流:同一套 API,不同的「表」

Structured Streaming 的核心抽象:**把輸入串流當成一張沒有盡頭的輸入表(unbounded input table)**。
每當有新資料進來,就等於在這張表**尾端 append 幾列**。你對它下的查詢,會被 Spark 反覆地、
增量地套用到「新來的那幾列」上,並更新結果表。

```
             新資料不斷 append 進來
                     │
                     ▼
   ┌─────────────────────────────────┐
   │   Input Table(unbounded)        │   ← 概念上無限長,實際只保留需要的狀態
   │   row row row row row ... ▼▼▼    │
   └─────────────────────────────────┘
                     │  你的 DataFrame 查詢(select / groupBy / window ...)
                     ▼
   ┌─────────────────────────────────┐
   │   Result Table                   │   ← 每個 micro-batch 後被增量更新
   └─────────────────────────────────┘
                     │  依 output mode 寫出「變動的部分」
                     ▼
                  Sink(console / memory / file / kafka ...)
```

**關鍵洞見**:你寫的查詢程式碼,和批次幾乎一模一樣。差別只在:
- 讀取用 `spark.readStream`(不是 `spark.read`)。
- 寫出用 `df.writeStream`(不是 `df.write`),而且回傳一個**長時間執行**的 `StreamingQuery`。

這就是為什麼官方叫它 "Structured" Streaming:它建立在 DataFrame / Dataset 之上,不是另一套 API。

## 2. micro-batch 執行模型

預設情況下,Structured Streaming 用 **micro-batch(微批)** 執行:

1. 引擎定期去問各個 source:「從我上次處理到現在,有哪些新資料?」(用 offset 界定範圍)。
2. 把這批新資料當成一個小型 batch DataFrame,套用你的查詢,產生這一批的結果。
3. 把結果依 output mode 寫到 sink,並把「處理到哪個 offset」記進 **checkpoint**。
4. 回到步驟 1,等下一個 trigger。

所以 micro-batch 的延遲大約是「一個 batch 的處理時間」,通常是**數百毫秒到數秒**級別。

### continuous 模式(了解即可)
Spark 另有一個實驗性的 **continuous processing** 模式(`trigger(continuous="1 second")`),
能把端到端延遲壓到**毫秒級**,但代價是:
- 只支援有限的操作(map-like,基本上不支援聚合 / join)。
- 只提供 **at-least-once** 保證(不是 exactly-once)。

> 結論:**99% 的場景用預設的 micro-batch**。continuous 模式知道它存在、知道它為什麼受限就好。
""")

nb.md("""
## 3. Trigger:多久處理一次?

Trigger 決定引擎「多久檢查一次新資料、跑一個 micro-batch」。四種常見設定:

| Trigger | 寫法 | 行為 | 適用 |
|---------|------|------|------|
| **default** | 不指定 | 前一批做完就立刻做下一批(盡快) | 想要最低延遲的長駐串流 |
| **processingTime** | `trigger(processingTime="5 seconds")` | 固定間隔跑一批 | 想控制批次頻率、節省資源 |
| **once**(舊) | `trigger(once=True)` | 只跑一批就停(處理當下所有可用資料) | 已被 availableNow 取代 |
| **availableNow** | `trigger(availableNow=True)` | 分多批處理完「當下所有」可用資料後**自動停止** | **批次化跑串流**、教學、排程式 ETL |

> 💡 **教學與排程首選 `availableNow`**:它會把現有資料處理完就結束,cell 不會卡死;
> 又保留了 streaming 的 checkpoint / 增量語義。它比 `once` 好在會**分批**處理(不會一批塞爆記憶體)。
""")

nb.divider("二、第一個 streaming query:rate source")

nb.md("""
## 4. source 與 sink 全景

**Source(讀)**
- `rate`:內建,每秒產生指定列數的 `(timestamp, value)`,**最適合教學/壓測**,不需任何外部資料。
- `file`:監看一個資料夾,有新檔就讀進來(csv/json/parquet…)。**需要明確 schema**。
- `socket`:讀 TCP socket,**只能測試**(無容錯,不要用在正式環境)。
- `kafka`:正式環境最常見(第 19 課)。

**Sink(寫)**
- `console`:印到 stdout。**注意:在 Jupyter 裡通常看不到**(印到啟動 kernel 的終端機)。
- `memory`:寫進一張記憶體內的暫存表,可用 `spark.sql("select * from <name>")` 查——**教學最好用**。
- `file`:寫成檔案(exactly-once)。
- `foreachBatch`:把每個 micro-batch 當成一般 DataFrame,你自己決定怎麼寫(最靈活)。
- `kafka`:寫回 Kafka。

> 因為 console sink 在 notebook 看不到輸出,本課一律用 **memory sink**,再用 `spark.sql().show()` 看結果。
""")

nb.code("""
# 你的第一個 streaming query:rate source → 簡單轉換 → memory sink
# rate source 每秒吐 rowsPerSecond 列,欄位是 (timestamp, value)
stream_df = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 5)      # 每秒 5 列,方便觀察
    .load()
)

print("這是不是一個串流 DataFrame?", stream_df.isStreaming)   # True
stream_df.printSchema()               # timestamp: timestamp, value: long
""")

nb.code("""
# 加一點轉換:把 value 分桶,標記處理當下時間
transformed = (
    stream_df
    .withColumn("bucket", F.col("value") % 3)
    .withColumn("proc_time", F.current_timestamp())
)

# 寫到 memory sink,取一個 queryName 方便之後查
query = (
    transformed.writeStream
    .format("memory")
    .queryName("rate_demo")           # spark.sql 查這張表
    .outputMode("append")             # 沒有聚合,用 append
    .trigger(processingTime="1 second")
    .start()
)
print("query 已啟動,isActive =", query.isActive)
""")

nb.code("""
# 讓它跑幾秒,收集一些資料(用 sleep 控制,之後一定 stop,避免卡死)
import time
time.sleep(6)                          # 跑約 6 秒 → 預期約 30 列

print("== 目前累積到 memory 表的內容 ==")
spark.sql("SELECT * FROM rate_demo ORDER BY value").show(50, truncate=False)
print("目前列數:", spark.sql("SELECT count(*) FROM rate_demo").collect()[0][0])
""")

nb.code("""
# 觀察 query 的健康狀態:這三個是排障時最常看的
import json
print("== status(現在在幹嘛) ==")
print(query.status)

print("\\n== lastProgress(上一批的統計:輸入列數、處理速率、各 source/sink) ==")
print(json.dumps(query.lastProgress, indent=2, default=str))
""")

nb.code("""
# 【非常重要】優雅停止 query,釋放背景執行緒,否則 notebook 會一直有 query 在跑
query.stop()
print("已停止;isActive =", query.isActive)
""")

nb.divider("三、用 file source 真的跑一次")

nb.md("""
## 5. File source:把檔案「餵」進資料夾模擬串流

File source 會**監看一個資料夾**,每個 trigger 去看有沒有**新檔案**出現,有就讀進來。
我們用一個很實際的手法在本機模擬串流:先把 `../data/events.jsonl` 切成幾個小檔,
丟進一個資料夾,再用 `readStream` 讀那個資料夾。

### 為什麼 file source **必須**給明確 schema?
批次 `spark.read.json(...)` 可以 `inferSchema`,因為它能先掃一遍全部資料。
但串流是「未來才會有的資料」,引擎在啟動時**根本還沒看到檔案**,無從推斷 schema,
所以**你必須事先用 `.schema(...)` 告訴它**。不給就會直接報錯。這是 file source 最常見的第一個坑。
""")

nb.code("""
# 步驟 1:用普通 Python 把 events.jsonl 前面幾百行切成 5 個小檔,寫到一個乾淨資料夾
import os, shutil

SRC = "../data/events.jsonl"
STREAM_DIR = "/tmp/spark_notes_17/stream_events"
shutil.rmtree("/tmp/spark_notes_17", ignore_errors=True)   # 每次重跑前清乾淨
os.makedirs(STREAM_DIR, exist_ok=True)

with open(SRC, "r", encoding="utf-8") as f:
    lines = [next(f) for _ in range(500)]      # 取前 500 行做示範

# 切成 5 份,每份 100 行,分別寫成獨立的 .json 檔
for i in range(5):
    chunk = lines[i*100:(i+1)*100]
    with open(f"{STREAM_DIR}/part_{i}.json", "w", encoding="utf-8") as out:
        out.writelines(chunk)

print("已寫出檔案:", os.listdir(STREAM_DIR))
""")

nb.code("""
# 步驟 2:明確定義 schema(對應 events.jsonl 的巢狀結構)
event_schema = T.StructType([
    T.StructField("event_id", T.LongType()),
    T.StructField("type", T.StringType()),
    T.StructField("ts", T.StringType()),        # 先讀成字串,稍後轉 timestamp
    T.StructField("user", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("device", T.StringType()),
    ])),
    # props 是不定結構,示範上先不展開;需要時可用 VARIANT(第 08 課)
])

# 步驟 3:readStream 讀那個資料夾;maxFilesPerTrigger 控制每批讀幾個檔(模擬分批到達)
file_stream = (
    spark.readStream
    .schema(event_schema)                 # ← file source 一定要給 schema
    .option("maxFilesPerTrigger", 1)      # 每批只讀 1 個檔,模擬資料陸續進來
    .json(STREAM_DIR)
    .withColumn("event_time", F.to_timestamp("ts"))   # 字串 → timestamp
)
print("isStreaming =", file_stream.isStreaming)
""")

nb.code("""
# 步驟 4:用 availableNow 一次把「現有的檔案」分批處理完後自動停止 → cell 一定會結束
q = (
    file_stream
    .select("event_id", "type", "event_time", F.col("user.device").alias("device"))
    .writeStream
    .format("memory")
    .queryName("events_ingest")
    .outputMode("append")
    .trigger(availableNow=True)            # 處理完當下所有檔案就停,不卡死
    .start()
)
q.awaitTermination()                       # 等它跑完(availableNow 會自動結束)
print("處理完成,共讀入列數:",
      spark.sql("SELECT count(*) FROM events_ingest").collect()[0][0])
spark.sql("SELECT type, count(*) c FROM events_ingest GROUP BY type ORDER BY c DESC").show()
""")

nb.md("""
> ⚠️ File source 常見坑:
> - **忘了 schema** → 啟動即報錯(如上所述)。
> - **checkpoint 記得已讀過的檔**:同一個檔名處理過就不會再讀。想重跑示範,要換 checkpoint 目錄或清掉。
> - **小檔爆量**:正式環境若上游一次丟進幾萬個小檔,一批全讀會 OOM;用 `maxFilesPerTrigger` 限流。
""")

nb.divider("四、event time、window 與 watermark")

nb.md("""
## 6. Event time vs Processing time

- **Event time(事件時間)**:事件**真正發生**的時間,通常內含在資料裡(我們的 `events.jsonl` 有 `ts`)。
- **Processing time(處理時間)**:Spark **實際處理到**這筆資料的時間(牆上時鐘)。

在真實世界,資料會**遲到**:網路延遲、裝置離線後補傳、上游重試……導致「event time 排序」和
「到達順序」不一致。**正確的串流分析要用 event time**(例如「每 10 分鐘的成交量」指的是事件發生的
那 10 分鐘,而不是 Spark 剛好處理到的那 10 分鐘)。這正是 Structured Streaming 相較舊 DStream 的一大進步。

## 7. Window:時間視窗聚合

用 `F.window(時間欄, "視窗長度", "滑動步長")` 把事件依 event time 分到時間桶裡,再 `groupBy` 聚合。
- **Tumbling window(不重疊)**:只給視窗長度,例 `window("event_time", "10 minutes")`。
- **Sliding window(重疊)**:給長度 + 步長,例 `window("event_time", "10 minutes", "5 minutes")`。
""")

nb.code("""
# 用剛剛切好的檔案,做「每 30 分鐘、各事件類型的計數」(tumbling window)
# 一樣用 availableNow 跑完即停
windowed = (
    spark.readStream
    .schema(event_schema)
    .option("maxFilesPerTrigger", 1)
    .json(STREAM_DIR)
    .withColumn("event_time", F.to_timestamp("ts"))
    .groupBy(
        F.window("event_time", "30 minutes"),   # 依 event time 分 30 分鐘的桶
        F.col("type"),
    )
    .count()
)

qw = (
    windowed.writeStream
    .format("memory")
    .queryName("windowed_counts")
    .outputMode("complete")     # 聚合 + 無 watermark → 只能用 complete(下一節解釋)
    .trigger(availableNow=True)
    .start()
)
qw.awaitTermination()

spark.sql('''
    SELECT window.start AS w_start, window.end AS w_end, type, count
    FROM windowed_counts
    ORDER BY w_start, type
''').show(20, truncate=False)
""")

nb.md("""
## 8. Watermark:處理遲到資料 + 清理狀態

上面那個聚合有個隱藏問題:Spark 必須**永遠保留所有視窗的狀態**,因為它不知道「還會不會有
更早的事件遲到進來」。資料一多,**狀態會無限成長直到 OOM**。

**Watermark** 就是你給引擎的一個承諾:「event time 比『目前看過的最大 event time − 門檻』還舊的資料,
我**不在乎**了,可以丟掉。」

```
watermark = (目前看過的最大 event_time) − (你設定的門檻,如 10 分鐘)
```

- 比 watermark **還新**的遲到資料 → 仍會被納入對應視窗、更新結果。
- 比 watermark **還舊**的遲到資料 → **直接丟棄**,且該視窗的狀態可以安全清除。

設定方式:`df.withWatermark("event_time", "10 minutes")`,必須放在聚合**之前**。
""")

nb.code("""
# 加上 watermark 的視窗聚合:狀態會被清理,且可以用 append 模式(見下一節)
watermarked = (
    spark.readStream
    .schema(event_schema)
    .option("maxFilesPerTrigger", 1)
    .json(STREAM_DIR)
    .withColumn("event_time", F.to_timestamp("ts"))
    .withWatermark("event_time", "10 minutes")     # 容忍 10 分鐘內的遲到
    .groupBy(F.window("event_time", "30 minutes"), F.col("type"))
    .count()
)

qwm = (
    watermarked.writeStream
    .format("memory")
    .queryName("watermarked_counts")
    .outputMode("update")        # 有 watermark 的聚合:update(每批輸出有變動的視窗)
    .trigger(availableNow=True)
    .start()
)
qwm.awaitTermination()
spark.sql("SELECT window.start, type, count FROM watermarked_counts ORDER BY 1,2").show(20, truncate=False)
""")

nb.md("""
> ⚠️ Watermark 門檻怎麼設?這是**取捨**:
> - **太短**:合理的遲到資料被當成過期丟掉 → **結果不準**(少算)。
> - **太長**:狀態要保留很久才能清 → **記憶體壓力大、checkpoint 變肥**。
> 依你的資料「實際遲到分佈」來定:抓能涵蓋 95~99% 遲到資料的門檻,而不是拍腦袋。
""")

nb.divider("五、output mode 與 exactly-once")

nb.md("""
## 9. Output mode:每批要輸出什麼?

| Mode | 輸出內容 | 適用 | 限制 |
|------|----------|------|------|
| **append** | 只輸出「這批新確定、之後不會再變」的列 | 無聚合的轉換;或**有 watermark** 的聚合 | 聚合若沒 watermark,結果永遠可能再變 → **不允許 append** |
| **update** | 只輸出「這批有變動」的列(含更新的聚合結果) | 有聚合、想看即時更新 | 不適合需要「只 insert」的 sink |
| **complete** | 每批輸出**整張結果表** | 聚合結果不大、要完整快照 | 必須保留全部狀態 → 大資料會爆;不能用在無界 append 流 |

### 和 watermark 的關鍵關係
- **聚合 + append**:必須有 watermark。因為 append 只輸出「不會再變的列」,而 Spark 要靠 watermark
  才能判定「這個視窗已經關閉、不會再有遲到資料更新它」,關閉後才把該視窗的最終結果 append 出去。
- **聚合 + complete**:每批重印全部,不需要 watermark 也能跑,但**狀態不會被清**(complete 要保留全部)。
- **聚合 + update**:每批輸出有變動的視窗;搭配 watermark 可清理過期狀態。

> 一句話:**complete 好懂但不可擴展;正式環境的聚合請用 watermark + append/update。**
""")

nb.code("""
# 對照示範:同一個 window 聚合,append 模式「必須」有 watermark,否則報錯
# 這裡故意示範「正確用法」——watermark + append,只在視窗關閉後輸出最終計數
append_q = (
    spark.readStream
    .schema(event_schema)
    .option("maxFilesPerTrigger", 1)
    .json(STREAM_DIR)
    .withColumn("event_time", F.to_timestamp("ts"))
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "1 hour"))
    .count()
    .writeStream
    .format("memory")
    .queryName("append_windows")
    .outputMode("append")            # 有 watermark → append 合法
    .trigger(availableNow=True)
    .start()
)
append_q.awaitTermination()
print("append 模式:只會看到『已關閉』視窗的最終結果")
spark.sql("SELECT window.start, window.end, count FROM append_windows ORDER BY 1").show(truncate=False)
""")

nb.md("""
## 10. Exactly-once:靠三根柱子

「每筆資料的效果**剛好被算進結果一次**」——不多(重複)、不少(遺失)。Structured Streaming
的 end-to-end exactly-once 不是魔法,是三個東西**合作**出來的:

1. **可重播的 source(replayable)**:能用 **offset** 精確界定「這批是哪些資料」,失敗後能從指定
   offset **重讀**。rate、file、Kafka 都可以;socket 不行(所以 socket 沒有 exactly-once)。
2. **checkpointLocation**:引擎把「處理到哪個 offset」和「聚合狀態」持久化到這個目錄。
   重啟後從這裡接續,不會重算已提交的批、也不會漏掉。
3. **冪等 / 交易式 sink(idempotent)**:sink 要能保證「同一批寫兩次 = 寫一次」的效果。
   Spark 內建的 file sink、Delta sink、Kafka sink 用 offset/交易日誌達成;若你用 `foreachBatch`
   自己寫外部系統,**冪等性要你自己負責**(例如用 batchId 去重、或 upsert)。

### checkpoint 到底存了什麼?
- `offsets/`:每批處理的 source offset 範圍(界定「這批是哪些資料」)。
- `commits/`:哪些批已經成功提交(避免重複提交)。
- `state/`:有狀態運算(聚合 / window / join)的中間狀態。
- `metadata`:query 的 id 等。

> ⚠️ **最常見、最致命的坑:忘了設 `checkpointLocation`。** 沒有它,重啟後 Spark 不知道處理到哪,
> 無法保證 exactly-once,有狀態聚合也無法續跑。**正式環境的每個 query 都必須有獨立的 checkpoint 目錄。**
""")

nb.code("""
# 帶 checkpoint 的完整範例:file source → 聚合 → file sink(parquet),exactly-once
import shutil
OUT_DIR = "/tmp/spark_notes_17/agg_out"
CKPT_DIR = "/tmp/spark_notes_17/agg_ckpt"
shutil.rmtree(OUT_DIR, ignore_errors=True)
shutil.rmtree(CKPT_DIR, ignore_errors=True)

exactly_once_q = (
    spark.readStream
    .schema(event_schema)
    .option("maxFilesPerTrigger", 1)
    .json(STREAM_DIR)
    .withColumn("event_time", F.to_timestamp("ts"))
    .withWatermark("event_time", "10 minutes")
    .groupBy(F.window("event_time", "1 hour"), F.col("type"))
    .count()
    .writeStream
    .format("parquet")
    .option("path", OUT_DIR)
    .option("checkpointLocation", CKPT_DIR)   # ← exactly-once 的靈魂
    .outputMode("append")                      # file sink 只支援 append
    .trigger(availableNow=True)
    .start()
)
exactly_once_q.awaitTermination()

# 用批次讀回來確認結果落地
print("落地結果(讀回 parquet):")
spark.read.parquet(OUT_DIR).orderBy("window").show(truncate=False)
print("checkpoint 目錄內容:", __import__("os").listdir(CKPT_DIR))
""")

nb.code("""
# 收尾保險:停掉所有還活著的 streaming query(良好習慣)
for q in spark.streams.active:
    print("停止:", q.name)
    q.stop()
print("目前活躍 query 數:", len(spark.streams.active))
""")

nb.divider("六、踩坑總覽與面試點")

nb.md("""
## 常見踩坑(把這些貼在牆上)

> ⚠️ **忘了 `checkpointLocation`**:無法 exactly-once、有狀態聚合無法續跑。每個 query 一個獨立目錄。

> ⚠️ **output mode 用錯**:對「有聚合但沒 watermark」的流用 `append` → 直接報錯;`complete` 對大結果會 OOM。

> ⚠️ **watermark 太短丟資料 / 太長狀態爆**:依實際遲到分佈調,不要拍腦袋。

> ⚠️ **file source 沒給 schema**:啟動即報錯(串流不能 inferSchema)。

> ⚠️ **console sink 在 notebook 看不到**:輸出跑去 kernel 的終端機。教學用 memory sink + `spark.sql`。

> ⚠️ **忘了 `stop()`**:背景執行緒持續佔資源;同名 queryName 再 start 會衝突。收尾用
> `for q in spark.streams.active: q.stop()`。

> ⚠️ **兩個 query 共用同一個 checkpoint 目錄**:狀態/offset 互相踩踏,結果錯亂。一 query 一目錄。
""")

nb.md("""
## 面試會問

**Q:Structured Streaming 怎麼保證 exactly-once?**
A:三根柱子合作——(1) **可重播 source**,用 offset 精確界定批次、失敗能重讀;
(2) **checkpointLocation**,持久化 offset 與狀態,重啟後精確接續;
(3) **冪等 / 交易式 sink**,同批寫兩次效果等同一次。三者缺一(例如 socket source 不可重播、
或自寫 sink 不冪等)就只剩 at-least-once。

**Q:Watermark 的作用?**
A:它是「我不再等更舊資料」的門檻(= 最大 event time − 容忍值)。作用有二:(1) 決定**遲到資料**
被納入或丟棄;(2) 讓引擎能**安全清理**已關閉視窗的狀態,避免狀態無限成長。

**Q:append / update / complete 差在哪?**
A:append 只輸出「確定不再變」的列(聚合需 watermark);update 輸出「這批有變動」的列;
complete 每批輸出整張結果表(不清狀態,不可擴展)。正式環境聚合用 watermark + append/update。

**Q:micro-batch 和 continuous 模式差在哪?**
A:micro-batch 是預設,把新資料當小批處理,延遲數百 ms~秒,支援完整操作與 exactly-once;
continuous 延遲到毫秒級,但只支援 map-like 操作、且只有 at-least-once。絕大多數場景用 micro-batch。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:rate source + 每秒聚合**

用 rate source(`rowsPerSecond=10`),做「每 5 秒的 `value` 平均值與列數」的 tumbling window 聚合
(用 `timestamp` 當 event time)。用 memory sink + `update` 模式跑約 15 秒後 `stop()`,再 `spark.sql` 看結果。
思考:為什麼這裡 update 比 complete 好?
""", starter="""stream = spark.readStream.format("rate").option("rowsPerSecond", 10).load()
# 你的 window 聚合 + writeStream(記得最後 query.stop())
""")

nb.exercise("""
**練習 2:遲到資料與 watermark**

沿用本課切好的 `STREAM_DIR`,做「每 15 分鐘、各 device 的事件數」,分別用
(a) watermark = 5 minutes、(b) watermark = 2 hours 兩種設定,append 模式跑 availableNow。
比較兩者輸出的視窗數量,解釋為什麼不同(提示:哪些視窗被判定為「已關閉」而 append 出來)。
""", starter="""# 提示:withWatermark("event_time", "5 minutes") vs "2 hours"
# 各自 writeStream ... outputMode("append").trigger(availableNow=True)
""")

nb.exercise("""
**練習 3:foreachBatch 自訂 sink**

用 `writeStream.foreachBatch(fn)`,把每個 micro-batch(它是一般 batch DataFrame)印出
「batch_id + 本批列數」。想一想:如果 fn 裡是寫進外部資料庫,你要怎麼用 `batch_id` 保證冪等?
""", starter="""def handle_batch(batch_df, batch_id):
    print("batch", batch_id, "列數", batch_df.count())
    # 正式環境:用 batch_id 去重 / upsert 以達冪等

# stream = spark.readStream.format("rate")....load()
# stream.writeStream.foreachBatch(handle_batch).trigger(availableNow=True).start().awaitTermination()
""")

nb.note("把「串流=長高的表」「三根柱子=checkpoint+可重播source+冪等sink」「watermark 取捨」用自己的話寫下來。")

nb.md("""
## 📋 本課小抄

| 項目 | 重點 / 寫法 |
|------|-------------|
| 讀串流 | `spark.readStream.format("rate"/"file"/"kafka")...load()` |
| 寫串流 | `df.writeStream.format("memory").queryName("t").outputMode(...).start()` |
| 是否串流 | `df.isStreaming` |
| 教學 sink | `format("memory").queryName("t")` → `spark.sql("select * from t")` |
| trigger | `processingTime="5 seconds"` / `availableNow=True`(跑完即停,推薦) |
| event time 視窗 | `groupBy(F.window("event_time","10 minutes"), ...)` |
| watermark | `df.withWatermark("event_time","10 minutes")`(放在聚合前) |
| output mode | append(需 watermark)/ update / complete(不可擴展) |
| exactly-once | checkpointLocation + 可重播 source + 冪等 sink |
| checkpoint | `.option("checkpointLocation", "/path")`,一 query 一目錄 |
| 停止 | `query.stop()`;`for q in spark.streams.active: q.stop()` |
| 等待 | `query.awaitTermination(timeout)` |
| 健康檢查 | `query.status` / `query.lastProgress` / `query.isActive` |
| file source 注意 | **必須 `.schema(...)`**;`maxFilesPerTrigger` 限流 |

## 📖 延伸閱讀
- Structured Streaming Programming Guide:https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- 關鍵字:`watermark`、`window`、`outputMode`、`checkpointLocation`、`Trigger.AvailableNow`
- 下一課:`18_stateful_processing` —— 當內建 window/聚合不夠用時,用 `transformWithState` 寫任意狀態邏輯。
""")

nb.save("../notebooks/17_structured_streaming_basics.ipynb")
