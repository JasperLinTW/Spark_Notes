from nbhelper import NB

nb = NB(title="第 18 課:有狀態處理(Arbitrary Stateful Processing)")

nb.md("""
# 第 18 課:有狀態處理 — Arbitrary Stateful Processing 🧠

Structured Streaming 內建的 `window` / `groupBy` 聚合已經很強,但它們的狀態邏輯是**固定的**:
就是「把落在同一個 key、同一個 window 的列加總/計數」。真實世界很快就會遇到內建聚合表達不了的需求 ——
「依每個 user 的活動間隔切 session」「跨 batch 記住『上一個事件是什麼』來偵測序列」「維護一個會自己過期的計數器」。
這時你需要**任意狀態處理(arbitrary stateful processing)**:自己拿著一塊 per-key 的狀態,想怎麼更新就怎麼更新。

這一課把三代 API 講清楚:舊的 `mapGroupsWithState`(PySpark 幾乎用不到)、Spark 4.0 的
**`transformWithState`**(PySpark 終於有一等公民支援),以及用**內建 `session_window` / `window` + watermark**
就能在你本機**真的跑起來**的等價示範。最後教你用 **State Data Source** 把 streaming 的狀態當 DataFrame 讀出來 debug。
""")

nb.md("""
## 學習目標
- 說得出什麼時候「內建聚合不夠」、非得用任意狀態處理不可(sessionization、去重、狀態機、自訂 TTL 計數)。
- 理解舊 API `mapGroupsWithState` / `flatMapGroupsWithState` 的觀念與**為什麼 PySpark 用不了、要換新 API**。
- 掌握 Spark 4.0 `transformWithState` 的骨架:`StatefulProcessor` 的 `init` / `handleInputRows` / `handleExpiredTimer` / `close` 生命週期、`ValueState` / `ListState` / `MapState`、timer、TTL、state schema evolution。
- 能用內建 `session_window` + `withWatermark` 在本機跑出一個**真的會結束、不卡死**的有狀態 streaming query。
- 會用 **State Data Source**(`format("statestore")`)把 checkpoint 裡的狀態讀出來檢查。
""")

nb.md("""
## 先修 / 前置
- **建議先讀第 17 課(Structured Streaming 基礎)**:micro-batch 模型、`readStream` / `writeStream`、
  output mode(append / update / complete)、watermark、checkpoint —— 這一課全都會用到,不再重述。
- 資料檔:`../data/events.jsonl`(每行 `{"event_id", "type", "ts", "user":{"id","device"}, "props":{...}}`,共 3 萬列),
  很適合拿來做 sessionization / 去重 / 狀態機示範。本課會把它切成多個小檔當 **file source**。
- 環境:單機 `local[*]` 即可。部分 Spark 4.0 新 API(`transformWithState`、State Data Source)是否能跑,**取決於你本機的 Spark 版本**,下面會教你怎麼判斷。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第18課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 1. 為什麼需要「任意狀態處理」?

內建的 streaming 聚合(`groupBy().count()`、`groupBy(window(...))...`)背後其實**就是一種被寫死的狀態**:
Spark 幫你把 per-key 的中間結果(sum、count、min/max…)存進 state store,新資料來就更新。
問題是:**你只能做 Spark 預先定義好的聚合**。一旦邏輯需要「記住比較複雜的東西」或「跨 batch 的自訂決策」,內建聚合就表達不了。

四個典型場景(記住它們,面試與實戰都會遇到):

1. **Sessionization(切 session)**:同一個 user,連續活動之間間隔超過 30 分鐘就算一個新 session。
   session 的邊界**由資料本身決定**,不是固定時間窗 → 內建 `window` 的固定窗做不到(但注意:`session_window` 這個內建函式可以做「gap-based session」,見第 4 節)。
2. **跨 batch 去重**:同一個 `event_id` 可能在不同 micro-batch 重複出現,要「記得看過哪些 id」並在一段時間後忘掉(否則 state 無限成長)。
3. **狀態機 / 事件序列偵測**:偵測 `view → add_to_cart → purchase` 這種序列,或「login 失敗 5 次就告警」。要記住**每個 key 目前走到哪個狀態**。
4. **帶自訂 TTL 的 running aggregation**:維護一個計數器,但**閒置 1 小時就自動清掉**該 key 的狀態,避免 state 爆掉。

這些的共通點:**per-key 有一塊自己的記憶體(state),你要能任意讀寫它,還要能設定它何時過期**。這就是 arbitrary stateful processing。
""")

nb.code("""
# 先看一眼資料長相(批次讀,理解 schema);後面會把它切成小檔當 streaming file source
raw = spark.read.json("../data/events.jsonl")
raw.printSchema()
raw.show(5, truncate=False)

# 內建聚合能輕鬆做「每種 type 幾筆」——但它做不了「依每個 user 的活動間隔切 session」這種自訂狀態邏輯
raw.groupBy("type").count().orderBy(F.desc("count")).show()
""")

nb.md("""
### 內建聚合的邊界在哪?
- 內建 `groupBy(...).agg(...)`:狀態 = 各 key 的聚合中間值,**邏輯固定**,你不能塞入「上一個事件是什麼」這種任意欄位。
- 內建 `window(ts, "5 minutes")`:**固定**時間窗(滾動/滑動),窗的邊界跟資料無關。
- 內建 `session_window(ts, "30 minutes")`:**可變**長度的 gap session —— 這已經覆蓋「純粹依間隔切 session」的需求(第 4 節會用它做可跑示範)。
- **但**只要你的狀態邏輯是「條件分支 + 記住自訂欄位 + 自己決定何時輸出/過期」(狀態機、複雜去重、跨事件推導),就超出內建能表達的範圍 → 需要 `transformWithState`。
""")

nb.md("""
## 2. 舊 API:`mapGroupsWithState` / `flatMapGroupsWithState`(先懂觀念)

Spark 2.2 就提供了第一代任意狀態 API。核心概念:

- 先 `groupByKey(...)` 把資料依 key 分組,再對每個 key 呼叫你的函式。
- 函式簽名大致是 `(key, values: Iterator, state: GroupState[S]) => 輸出`。
- **`GroupState[S]`** 是 per-key 的狀態容器:`state.exists()` / `state.get()` / `state.update(s)` / `state.remove()`。
- **`mapGroupsWithState`**:每個 key 每個 batch 輸出**剛好一列**。
- **`flatMapGroupsWithState`**:每個 key 可輸出**零到多列**,而且能選 `append` / `update` output mode。
- **timeout**:`GroupStateTimeout.ProcessingTimeTimeout` 或 `EventTimeTimeout`,用來在 key 閒置一段時間後被叫醒(`state.hasTimedOut`)去清狀態。

> ℹ️ 下面這段是 **Scala**,標記 `[不需執行]` —— 因為 **PySpark 早期並不支援 `mapGroupsWithState` / `flatMapGroupsWithState`**
> (它綁定 JVM 的 typed Dataset API,Python 沒有對應的 typed encoder)。放這裡是讓你**看懂觀念**,理解新 API 想解決什麼。
""")

nb.code("""
// [不需執行 / Scala 觀念示範] flatMapGroupsWithState:做一個簡化的 sessionization
// PySpark 沒有這個 API;這是 Scala/Java 的舊寫法,列出來讓你理解狀態容器 GroupState 的用法。

import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}

case class Event(userId: Long, ts: Long)          // 輸入
case class SessionState(start: Long, last: Long, count: Long)  // per-key 狀態
case class SessionOut(userId: Long, start: Long, end: Long, count: Long)  // 輸出

def updateSession(
    userId: Long,
    events: Iterator[Event],
    state: GroupState[SessionState]): Iterator[SessionOut] = {

  if (state.hasTimedOut) {
    // timeout 被叫醒:代表這個 user 閒置太久 → 輸出 session 並清掉狀態
    val s = state.get
    state.remove()
    Iterator(SessionOut(userId, s.start, s.last, s.count))
  } else {
    var s = state.getOption.getOrElse(SessionState(Long.MaxValue, 0L, 0L))
    for (e <- events) {
      s = SessionState(math.min(s.start, e.ts), math.max(s.last, e.ts), s.count + 1)
    }
    state.update(s)
    state.setTimeoutDuration("30 minutes")   // 30 分鐘沒新事件就 timeout
    Iterator.empty                            // 還沒結束,先不輸出
  }
}

// spark.readStream... .as[Event]
//   .groupByKey(_.userId)
//   .flatMapGroupsWithState(OutputMode.Append, GroupStateTimeout.ProcessingTimeTimeout)(updateSession)
""")

nb.md("""
### 舊 API 的限制 → 為什麼要新 API(`transformWithState`)?
- **PySpark 不支援**:綁 JVM typed Dataset,Python 開發者只能乾瞪眼。
- **每個 key 只有一個 state 物件**:想同時維護「計數 + 一份清單 + 一張 map」很彆扭,得自己塞進一個大 case class。
- **TTL 只有粗粒度的 timeout**:沒有「每個狀態變數各自的 TTL」。
- **schema 演進痛苦**:狀態是被序列化的 case class,改欄位常常無法從舊 checkpoint 續跑。

Spark 4.0 的 **`transformWithState`(Arbitrary Stateful Processing v2)** 就是來解這些的,而且**PySpark 一等公民支援**。
""")

nb.md("""
## 3. Spark 4.0 新 API:`transformWithState`  `[Spark 4.0+]`

核心是你自己寫一個 **`StatefulProcessor`** 類別,實作它的生命週期方法;Spark 幫你在每個 grouping key 上呼叫。

### 生命週期方法(務必記住這四個)
- **`init(self, handle)`**:每個 partition 的 processor 啟動時呼叫一次。用傳進來的 `handle` **宣告/取得 state handles**
  (`getValueState` / `getListState` / `getMapState`),以及註冊 timer。把 state handle 存成 `self.xxx`。
- **`handleInputRows(self, key, rows, timerValues)`**:**核心**。對「這一批(micro-batch)裡屬於某個 grouping key 的所有輸入列」呼叫一次。
  `key` 是這組的 key(tuple);`rows` 是可疊代的 pandas DataFrame(pandas 介面);在這裡讀寫 state、決定輸出(用 `yield` 吐出 pandas DataFrame)。
- **`handleExpiredTimer(self, key, timerValues, expiredTimerInfo)`**:當你註冊的 timer 到期,Spark 叫醒你。
  典型用途:「session 過期了 → 在這裡把累積的 session 輸出並清狀態」。
- **`close(self)`**:收尾清理(關檔案、釋放資源)。

一句話理解資料流:**新資料進來 → `handleInputRows`(更新狀態、可能設 timer)→ 時間到 → `handleExpiredTimer`(輸出+清狀態)**。
""")

nb.md("""
### 多種 state 型別(比舊 API 靈活太多)
在 `init` 裡用 handle 取得,每種都是 per-key 獨立的:

| 型別 | 取得方式 | 像什麼 | 用途 |
|------|----------|--------|------|
| **ValueState** | `handle.getValueState(name, schema, ttl)` | 一個變數 | running count、目前狀態機的 state、上一個事件 |
| **ListState** | `handle.getListState(name, schema, ttl)` | 一個 list | 緩衝一段事件、暫存 session 內的所有 event |
| **MapState** | `handle.getMapState(name, keySchema, valueSchema, ttl)` | 一個 dict | 「看過哪些 event_id」去重、per-類別的子計數 |

- 常用方法:`exists()` / `get()` / `update(v)` / `clear()`(ListState 另有 `put` / `appendValue` / `appendList`;MapState 有 `getValue` / `containsKey` / `updateValue` / `keys` / `removeKey`)。
""")

nb.md("""
### Timer:事件時間 / 處理時間定時器
- 在 processor 裡用 `handle.registerTimer(expiryTimestampMs)` 註冊一個「未來某時刻叫醒我」的鬧鐘。
- `timeMode` 決定時間軸:
  - **`ProcessingTime`**:以真實牆上時鐘計時 → 「這個 key 30 分鐘沒新資料就叫醒」。
  - **`EventTime`**:以事件時間 + watermark 計時 → 更精準地判斷「session 已經結束」。需要 `withWatermark`。
  - **`None`**:不用 timer(純粹靠輸入列驅動)。
- 典型用途:**session 過期輸出**、**閒置 key 清理**、**延遲告警**。timer 到期 → `handleExpiredTimer` 被呼叫。
""")

nb.md("""
### TTL:狀態自動過期(避免 state 無限成長)
- 取得 state handle 時可以帶 **`ttlDurationMs`**:例如 `getValueState("cnt", schema, ttlDurationMs=3600_000)` → 這個狀態變數**一小時沒被更新就自動消失**。
- 這是 `transformWithState` 相對舊 API 的一大進步:**每個 state 變數各自獨立的 TTL**,而不是整個 key 一個粗粒度 timeout。
- **為什麼重要**:streaming 是長跑的作業,key 的數量會一直長(新 user、新 id…)。**沒有 TTL 或 watermark 清理,state store 會無限膨脹 → 最終 OOM / checkpoint 爆炸**。TTL 是這裡最重要的安全帶。
""")

nb.md("""
### State schema evolution(狀態結構演進)
- 你的 state 變數是**有 schema 的**(上表的 `schema` 參數),且會被寫進 checkpoint。
- 上線後想改狀態結構(加欄位、改型別),要考慮**能不能從舊 checkpoint 續跑**。`transformWithState` 對狀態 schema 演進的支援比舊 API 好(例如新增欄位這類相容變更較能接受)。
- **注意**:破壞性變更(刪欄位、改型別、改 state 變數名稱)通常**不相容** → 從舊 checkpoint 恢復會失敗。策略:要嘛只做相容的加法變更,要嘛**換一個新的 checkpoint 目錄**重新開始(代價是丟掉舊狀態)。
- 也因此,`transformWithState` 綁定的 Spark 版本要對得上:**用某版本寫出的 state,不保證能被其他版本讀**。
""")

nb.code("""
# [可執行] 先判斷本機 Spark 版本是否支援 transformWithState(Spark 4.0+)。
# 這樣後面「新 API」的 cell 你就知道能不能真的跑;跑不動也有等價的可跑示範(第 4 節)。
major = int(spark.version.split(".")[0])
print("Spark 版本:", spark.version, "→ major =", major)

supports_tws = major >= 4
print("支援 transformWithState(Arbitrary Stateful Processing v2)?", supports_tws)

# 進一步確認 PySpark 是否真的匯得到 StatefulProcessor(不同 minor/build 可能有差)
try:
    from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
    print("StatefulProcessor 可匯入 ✅  → 下面 [Spark 4.0+] 的範例可嘗試執行")
except Exception as e:
    print("StatefulProcessor 匯不到 ❌ →", type(e).__name__, e)
    print("→ 請把下面 [Spark 4.0+] 範例當觀念參考,改跑第 4 節的等價可跑示範")
""")

nb.md("""
### 完整範例:running count with TTL(`transformWithState`)`[Spark 4.0+]` `[需 checkpoint 目錄]`

下面用一個 `StatefulProcessor` 維護「每個 user 的累積事件數」,並給 state **1 小時 TTL**(user 閒置 1 小時後計數歸零)。
這是最能體現新 API 骨架的例子:`init` 宣告 `ValueState` + TTL、`handleInputRows` 累加並輸出。

> ℹ️ 標 `[Spark 4.0+]`:若上一個 cell 顯示不支援,**不要硬跑**,把它當觀念範例讀,然後跑第 4 節等價示範。
> API 細節(方法簽名、handle 方法名)可能隨 Spark 4.x minor 版本微調,以你本機 `help(StatefulProcessor)` 為準。
""")

nb.code("""
# [Spark 4.0+ / 可能需依版本調整 / 需 checkpoint 目錄]
# running count per user with 1-hour TTL —— transformWithState 的最小完整骨架
from typing import Iterator
import pandas as pd
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import StructType, StructField, StringType, LongType


class RunningCountWithTTL(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        # 宣告一個 per-key 的 ValueState 存 count,帶 1 小時 TTL(閒置自動過期,避免 state 無限成長)
        state_schema = StructType([StructField("count", LongType(), True)])
        self.count_state = handle.getValueState(
            "count", state_schema, ttlDurationMs=60 * 60 * 1000
        )

    def handleInputRows(self, key, rows, timerValues) -> Iterator[pd.DataFrame]:
        # key 是 grouping key 的 tuple;這一批屬於此 key 的輸入以 pandas DataFrame 疊代進來
        current = self.count_state.get()[0] if self.count_state.exists() else 0
        for pdf in rows:
            current += len(pdf)
        self.count_state.update((current,))          # 寫回狀態(會刷新 TTL)
        yield pd.DataFrame({"user_id": [str(key[0])], "count": [current]})

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo) -> Iterator[pd.DataFrame]:
        # 本例沒註冊 timer,不會被呼叫;放著示範完整生命週期
        yield pd.DataFrame(columns=["user_id", "count"])

    def close(self) -> None:
        pass


out_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("count", LongType(), True),
])

# 用 rate source 當輸入(每列造一個 user_id),示範接法
rate = spark.readStream.format("rate").option("rowsPerSecond", 20).load()
events = rate.select((F.col("value") % 5).cast("string").alias("user_id"))

# ⚠️ 重要:PySpark 的方法叫 transformWithStateInPandas(Scala 端才叫 transformWithState)。
# 這個 API 是 Spark 4.0+ 才有,且屬於較新的功能,不同 minor 版本 / 平台的 runtime 行為可能不同,
# 因此這裡用 try/except 包起來:能跑就跑,跑不動也不會中斷整份 notebook。
# 真的要精通它,建議在對得上版本的叢集(或 Databricks)上實作;下面「示範 B」提供了本機一定跑得動的等價版本。
import shutil as _sh; _sh.rmtree("/tmp/sn18_tws_ckpt", ignore_errors=True)  # 清舊 checkpoint,讓 cell 可重複執行
try:
    counts = events.groupBy("user_id").transformWithStateInPandas(
        statefulProcessor=RunningCountWithTTL(),
        outputStructType=out_schema,
        outputMode="Update",
        timeMode="None",          # 不用 timer;要用 session 過期就改 "ProcessingTime" / "EventTime"
    )
    q = (counts.writeStream
         .format("memory").queryName("tws_counts")
         .outputMode("update")
         .option("checkpointLocation", "/tmp/sn18_tws_ckpt")   # 有狀態 query 一定要 checkpoint
         .trigger(processingTime="2 seconds")
         .start())
    q.awaitTermination(12)        # 跑約 12 秒後
    q.stop()                      # ⚠️ 一定要 stop,否則背景 query 會一直跑
    spark.sql("SELECT * FROM tws_counts ORDER BY user_id").show()
    print("✅ transformWithStateInPandas 在你的環境跑起來了")
except Exception as e:
    print("ℹ️ 這個環境的 transformWithStateInPandas 無法直接執行(版本/平台差異):")
    print("   ", type(e).__name__, str(e).splitlines()[0][:140])
    print("   → 上面的 StatefulProcessor 骨架與觀念仍然正確;請看下面『示範 B』的 session_window 可跑版本。")
""")

nb.md("""
### 讀懂這個範例
- **方法名**:PySpark 用 `groupBy(...).transformWithStateInPandas(...)`;Scala/官方文件常寫作 `transformWithState`——同一個功能,名字不同,別搞混。
- `groupBy("user_id").transformWithStateInPandas(...)`:先分組,再把每個 key 交給你的 processor。
- `outputMode="Update"`:每批只吐出有變動的 key(配合上面 memory sink 的 `update`)。
- `timeMode="None"`:純靠輸入驅動;若要做 sessionization,改用 `EventTime` + 在 `handleInputRows` 裡 `registerTimer`,並在 `handleExpiredTimer` 輸出 session。
- **sessionization 版本的差異**:state 改存 `(start, last, count)`,每來一批就更新 `last` 並 `registerTimer(last + gap)`;timer 到期代表閒置超過 gap → 在 `handleExpiredTimer` 輸出這個 session 並 `clear()`。骨架一模一樣,只是多了 timer。
- 若這段在你本機跑不動(版本不符),**不用氣餒** —— 下一節用內建函式做出「真的會跑、真的會結束」的等價示範。
""")

nb.md("""
## 4. 等價可跑示範:用內建 `window` / `session_window` + watermark

這一節的目標:**讓你本機至少跑得動一個有狀態的 streaming query**,不依賴 Spark 4.0 新 API。
內建的 streaming 聚合本身就是「有狀態」的(state 存在 state store),只是邏輯固定。我們用它逼近上面的需求:
- **示範 A**:rate source + 滾動 `window` + watermark,做「每個 user 每 5 秒的事件計數」(對應 running count)。
- **示範 B**:file source(把 `events.jsonl` 切成小檔)+ **`session_window`**,做**真正的 gap-based sessionization**(對應 transformWithState 的 session 版本)。

兩者都用 **`trigger(availableNow=True)`** 或 `processingTime` + `awaitTermination(timeout)`,並且 `query.stop()` 收尾,**不會卡死**。
""")

nb.code("""
# 示範 A:rate source → withWatermark → window 計數(有狀態、可跑、會結束)
# rate source 每秒造 rowsPerSecond 列,欄位:timestamp, value。用 value % 5 假造 user_id。
import shutil
shutil.rmtree("/tmp/sn18_winA_ckpt", ignore_errors=True)   # 清舊 checkpoint,讓這個 cell 可重複執行
rate = (spark.readStream.format("rate")
        .option("rowsPerSecond", 50)
        .load())

windowed = (rate
    .withColumn("user_id", (F.col("value") % 5).cast("int"))
    .withWatermark("timestamp", "10 seconds")            # 沒 watermark → 狀態無法清、append 也出不來
    .groupBy(F.window("timestamp", "5 seconds"), "user_id")
    .agg(F.count("*").alias("cnt")))

qa = (windowed.writeStream
      .format("memory").queryName("win_counts")
      .outputMode("update")                              # update:每批輸出有變動的窗
      .option("checkpointLocation", "/tmp/sn18_winA_ckpt")
      .trigger(processingTime="2 seconds")
      .start())
qa.awaitTermination(14)      # 跑約 14 秒
qa.stop()                    # 收尾:一定要停
spark.sql("SELECT user_id, window.start AS w_start, cnt FROM win_counts ORDER BY w_start, user_id").show(30, truncate=False)
""")

nb.md("""
### 讀懂示範 A
- `window("timestamp", "5 seconds")`:固定 5 秒滾動窗;state store 幫你維護每個 (窗, user) 的 count。
- `withWatermark(..., "10 seconds")`:告訴 Spark「晚於 watermark 的資料丟棄」,**並讓過期的窗狀態被清掉** —— 這就是內建版本的「狀態清理」。
- `outputMode("update")`:每個 micro-batch 輸出這批有更新的窗。若用 `append`,窗要等 watermark 越過才輸出(更晚才看到結果)。
- 這裡的「狀態」是 Spark 內建的聚合中間值,你沒寫任何 processor —— 這正是內建聚合與 `transformWithState` 的分界。
""")

nb.code("""
# 示範 B:真正的 sessionization —— file source + session_window(gap-based,可變長度 session)
# 先把 events.jsonl 切成多個小檔,模擬「檔案陸續進來」的 streaming file source。
import shutil, os

SRC_DIR = "/tmp/sn18_events_src"
shutil.rmtree(SRC_DIR, ignore_errors=True)
shutil.rmtree("/tmp/sn18_sessB_ckpt", ignore_errors=True)   # 清舊 checkpoint,讓 cell 可重複執行
raw = spark.read.json("../data/events.jsonl")
# repartition 成 8 個檔;streaming file source 會一個 micro-batch 讀幾個檔
raw.select("event_id", "type", "ts", "user").repartition(8).write.mode("overwrite").json(SRC_DIR)
print("已寫出小檔到", SRC_DIR, "→", [f for f in os.listdir(SRC_DIR) if f.endswith(".json")][:3], "...")

# streaming file source 一定要給 schema(不能 inferSchema)
schema = T.StructType([
    T.StructField("event_id", T.LongType()),
    T.StructField("type", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("user", T.StructType([
        T.StructField("id", T.LongType()),
        T.StructField("device", T.StringType()),
    ])),
])

stream = (spark.readStream.schema(schema)
          .option("maxFilesPerTrigger", 2)      # 每個 micro-batch 只讀 2 個檔,模擬資料陸續進來
          .json(SRC_DIR))

sessions = (stream
    .withColumn("ts", F.to_timestamp("ts"))
    .withColumn("user_id", F.col("user.id"))
    .withWatermark("ts", "1 hour")                            # session_window 的 append 需要 watermark
    .groupBy(F.session_window("ts", "30 minutes"), "user_id") # 間隔 > 30 分鐘就切新 session(可變長度!)
    .agg(F.count("*").alias("events"),
         F.min("ts").alias("session_start"),
         F.max("ts").alias("session_end")))

qb = (sessions.writeStream
      .format("memory").queryName("sessions")
      .outputMode("append")                                  # session 結束(watermark 越過)才輸出
      .option("checkpointLocation", "/tmp/sn18_sessB_ckpt")
      .trigger(availableNow=True)                            # 把現有檔案全部處理完就自動停,不卡死
      .start())
qb.awaitTermination()      # availableNow 會自己結束
print("session query 已完成")
spark.sql('''SELECT user_id, events, session_start, session_end
             FROM sessions ORDER BY events DESC''').show(20, truncate=False)
""")

nb.md("""
### 讀懂示範 B
- **`session_window(ts, "30 minutes")`** 是內建函式(Spark 3.2+):同一個 user,相鄰事件間隔 ≤ 30 分鐘就併進同一個 session,超過就切新的 —— 這正是「依活動間隔切 session」,**用內建就能做到**,不必寫 `transformWithState`。
- `trigger(availableNow=True)`:把來源現有的檔案分成數個 micro-batch 全部處理完,**然後自動停止**;搭配 `awaitTermination()` 就是「跑完就結束」,絕不卡死。
- `outputMode("append")` + watermark:session 要等 watermark 越過它的結束時間才會被輸出(代表「確定不會再有更晚的事件併進來」)。因為資料是 2024 年 1 月的離線資料,watermark 會一路推進,絕大多數 session 都會輸出。
- **這就是給 `transformWithState` sessionization 的等價可跑版**:你已經在本機跑出一個有狀態、會 gap-based 切 session 的 streaming query 了。
""")

nb.md("""
## 5. State Data Source(Spark 4.0):把 streaming 狀態當 DataFrame 讀出來 `[Spark 4.0+]` `[需 checkpoint 目錄]`

有狀態 query 最難 debug 的就是「**state store 裡到底存了什麼**」。Spark 4.0 提供 **State Data Source**,
讓你用 batch DataFrame 直接讀某個 checkpoint 裡的狀態:

```python
spark.read.format("statestore").option("path", "<checkpointLocation>").load()
```

常用 options:
- **`path`**:checkpoint 目錄(就是你 query 設的 `checkpointLocation`)。
- **`stateVarName`**:`transformWithState` 有多個 state 變數(如 `count`、`session`)時,指定要讀哪一個。
- **`batchId`**:讀某個特定 micro-batch 版本的狀態(預設讀最新);state store 有版本,可回看歷史。
- **`joinSide`**(讀 stream-stream join 的狀態時用):`left` / `right`。

用途:確認 state 有沒有異常膨脹、某個 key 的狀態值對不對、TTL/watermark 有沒有真的把舊狀態清掉。
""")

nb.code("""
# [Spark 4.0+ / 需 checkpoint 目錄] 讀出示範 A 留下的 state store 內容
# 前提:上面示範 A(/tmp/sn18_winA_ckpt)已經跑過並產生了 checkpoint。
try:
    state_df = (spark.read.format("statestore")
                .option("path", "/tmp/sn18_winA_ckpt")
                .load())
    state_df.printSchema()
    # 通常會有 key / value 兩個 struct 欄位;把裡面的窗與計數攤平來看
    state_df.show(20, truncate=False)
    print("state 列數(≈ 目前存活的窗×user 狀態數):", state_df.count())
except Exception as e:
    print("讀 statestore 失敗(可能本機非 Spark 4.0,或 checkpoint 尚未產生):", type(e).__name__, e)
    print("→ 這是 [Spark 4.0+] 功能;程式碼保留供參考,在支援的環境再跑。")
    print("→ 若要讀 transformWithState 的特定變數,加 .option('stateVarName', 'count')")
""")

nb.md("""
## 6. 踩坑與最佳實務 ⚠️

> ⚠️ **狀態無限成長**:streaming 是長跑作業,key 只增不減(新 user、新 id…)。若不清理,state store 會一路膨脹到 **OOM / checkpoint 爆炸**。
> 兩條清理途徑,**至少要有一條**:內建聚合 → **`withWatermark`** 讓過期窗被清;`transformWithState` → 給 state **`ttlDurationMs`** 或用 **timer** 主動 `clear()`。

> ⚠️ **忘了設 watermark,append 模式的有狀態輸出永遠出不來**:window / session_window 在 `outputMode("append")` 下,
> 必須靠 watermark 判斷「這個窗確定結束了」才輸出。**沒設 watermark → 沒有東西被 append 出來**,你會以為 query 壞了。要嘛設 watermark,要嘛先用 `update` 模式觀察。

> ⚠️ **schema 演進不相容 → 無法從 checkpoint 續跑**:改了聚合的 key/輸出 schema,或改了 `transformWithState` 的 state schema(刪欄位、改型別、改 state 變數名),
> 從**舊 checkpoint** 恢復會直接報錯。安全做法:只做相容的加法變更,或**換新 checkpoint 目錄**重來(接受丟掉舊狀態)。

> ⚠️ **`transformWithState` 需要對應的 Spark 版本**:這是 Spark 4.0 才有的 API,且不同 minor 版本方法簽名可能微調。
> 部署前先確認叢集版本;用某版本寫出的 state,不保證能被其他版本讀。跨版本升級要測 checkpoint 相容性。

> ⚠️ **有狀態 query 一定要設 `checkpointLocation`**:沒 checkpoint,重啟就丟光狀態(而且有狀態 query 根本不讓你不設)。
> 且**每個 query 用獨立的 checkpoint 目錄**,不要共用。
""")

nb.md("""
## 7. 面試會問 🎤

- **什麼時候用 `transformWithState` 而不是內建聚合?**
  當狀態邏輯超出「固定聚合」:狀態機 / 事件序列偵測、複雜的跨事件推導、需要 per-變數 TTL、需要 timer 主動輸出。
  純計數/求和/固定或 gap session,內建 `groupBy` / `window` / `session_window` 就夠 —— **能用內建就別自己寫 processor**。

- **狀態怎麼清理,避免無限成長?**
  內建聚合靠 **watermark** 清過期窗;`transformWithState` 靠 **state 的 `ttlDurationMs`** 或 **timer + `clear()`**。
  兩者本質都是「給狀態一個過期機制」。沒有它,長跑作業必爆。

- **`mapGroupsWithState` 與 `transformWithState` 的差異?**
  舊 API(`map/flatMapGroupsWithState`):綁 JVM typed Dataset、**PySpark 不支援**、每 key 單一 state 物件、只有粗粒度 timeout、schema 演進差。
  新 API(`transformWithState`,Spark 4.0):**PySpark 一等公民**、多種 state 型別(Value/List/Map)、**每變數獨立 TTL**、event/processing time timer、較佳的 state schema evolution。

- **附加常問**:append 模式為何要 watermark?(答:靠它判斷窗結束才輸出)State Data Source 有什麼用?(答:把 state store 當 DataFrame 讀出來 debug、驗證清理有沒有生效)
""")

nb.divider("練習")

nb.exercise("""
**練習 1:跑起你的第一個有狀態 streaming query(必做)**

參考示範 A,用 rate source 做「每個 `user_id`(用 `value % 3`)每 **10 秒** window 的事件計數」。
要求:設 `withWatermark`、用 `outputMode("update")`、`trigger(processingTime="2 seconds")`、跑約 12 秒後 `query.stop()`,
最後 `spark.sql(...).show()` 看結果。

想一想:如果**拿掉 `withWatermark`**,`update` 模式還能看到結果嗎?`append` 模式呢?
""", starter="""rate = spark.readStream.format("rate").option("rowsPerSecond", 30).load()
# 你的作答:withWatermark → groupBy(window(...), user_id) → count → memory sink → stop
""")

nb.note("把「內建聚合 vs transformWithState 的分界」用你自己的話寫下來:什麼需求非得自訂 processor?什麼用內建就好?")

nb.exercise("""
**練習 2:gap-based sessionization(改示範 B)**

用示範 B 的 file source,把 session gap 改成 **10 分鐘**,並額外算出每個 session 的 `session_end - session_start` 持續秒數
(提示:`F.unix_timestamp("session_end") - F.unix_timestamp("session_start")`)。
比較 gap = 10 分鐘 vs 30 分鐘,session 數量與長度怎麼變?為什麼?
""", starter="""# 提示:沿用示範 B,改 session_window 的 gap,agg 多加一個 duration 欄位
""")

nb.note("記下 session_window 的行為:gap 越小 → session 越多越短。想想這對「使用者行為分析」的意義。")

nb.exercise("""
**練習 3(進階 / 觀念):設計一個去重 processor**

假設同一個 `event_id` 會跨 batch 重複出現,你要「只放行第一次看到的 event_id,並在 24 小時後忘掉它」。
**用文字描述**(不必真的跑)你會怎麼用 `transformWithState` 設計:
- 用哪種 state 型別記「看過哪些 id」?(提示:MapState / ValueState)
- TTL 設多久?為什麼需要 TTL?
- `handleInputRows` 的邏輯大概長怎樣?

若你本機是 Spark 4.0,挑戰把它實作出來(參考第 3 節骨架)。
""", starter="""# 用 Markdown 或註解寫下你的設計;Spark 4.0 環境可挑戰實作 StatefulProcessor
""")

nb.note("把三代 API 的差異(舊 mapGroupsWithState / 新 transformWithState / 內建聚合)整理成一張自己的決策表。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 何時要任意狀態 | 狀態機、事件序列、複雜去重、per-變數 TTL、timer 主動輸出;**能用內建就別自己寫** |
| 舊 API | `map/flatMapGroupsWithState`;綁 JVM typed Dataset、**PySpark 不支援**、粗粒度 timeout |
| 新 API | `transformWithState`(Spark 4.0,**PySpark 支援**);寫 `StatefulProcessor` 類別 |
| 生命週期 | `init`(宣告 state/timer)→ `handleInputRows`(每 key 每批)→ `handleExpiredTimer`(timer 到期)→ `close` |
| state 型別 | `ValueState`(變數)/ `ListState`(清單)/ `MapState`(字典),皆 per-key |
| timer | `registerTimer(ms)`;`timeMode` = `ProcessingTime` / `EventTime` / `None` |
| TTL | `getValueState(..., ttlDurationMs=...)`;**每變數獨立過期**,防 state 無限成長 |
| schema 演進 | 加欄位較相容;刪/改/改名多半不相容 → 換新 checkpoint |
| 內建等價 | `window` + `withWatermark`(固定窗計數);**`session_window(ts, gap)`**(gap-based session) |
| 讓 query 會結束 | `trigger(availableNow=True)` 或 `processingTime` + `awaitTermination(timeout)`;**務必 `query.stop()`** |
| State Data Source | `spark.read.format("statestore").option("path", ckpt)`;options:`stateVarName` / `batchId` / `joinSide` |
| 必備 | 有狀態 query 一定要 `checkpointLocation`;清狀態靠 **watermark 或 TTL/timer** |

## 📖 延伸閱讀
- Arbitrary Stateful Processing(Structured Streaming Programming Guide):https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#arbitrary-stateful-computation
- transformWithState(PySpark):https://spark.apache.org/docs/latest/api/python/reference/pyspark.ss/index.html
- State Data Source:https://spark.apache.org/docs/latest/structured-streaming-state-data-source.html
- 上一課:`17_structured_streaming_basics` —— micro-batch、watermark、output mode、checkpoint。
- 下一課:延續串流主題,把有狀態邏輯接到真實 source/sink(Kafka、Delta)。
""")

nb.save("../notebooks/18_stateful_processing.ipynb")
