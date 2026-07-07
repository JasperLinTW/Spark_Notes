from nbhelper import NB

nb = NB(title="第 25 課:監控與 History Server(event log / Prometheus / Grafana)")

nb.md("""
# 第 25 課:監控與 History Server 📈

上一課我們說「app 跑完 UI 就消失」。這一課解決兩個生產必答題:
**(1) app 結束後怎麼還能分析它?**(event log + History Server)
**(2) 線上長期跑的作業,要持續監控哪些關鍵指標、怎麼串到 Prometheus/Grafana?**
最後補上 streaming 專屬的監控(`lastProgress`)。

> ℹ️ History Server / Prometheus / Grafana 需要額外服務,多為觀念 + 指令。但
> **event log 的產生**與 **streaming 的 lastProgress** 都能在這台機器上真的跑,我們會動手做。
""")

nb.md("""
## 學習目標
- 開啟 event log,親眼看到它產生的檔案,理解它就是「事後重建 UI」的資料來源。
- 會啟動 Spark History Server 指向 event log dir,事後分析已結束的 app。
- 理解 Spark metrics 系統(Dropwizard)、sink 到 Prometheus 的方式(PrometheusServlet)。
- 說得出 Prometheus + Grafana 的監控架構,以及要盯哪些關鍵 metrics。
- 用 `StreamingQueryListener` / `lastProgress` 監控 streaming query(本機可跑)。
""")

nb.md("""
## 先修 / 前置
- 第 10 課(Spark UI 逐頁)、第 17 課(Structured Streaming 基礎)、第 14/23 課(記憶體/資源,監控要盯這些)。
- 本課 event log 與 streaming 段落可本機跑;History Server / Prometheus 為指令示範。
""")

nb.code("""
# 標準起手式(這一課多開 event log,好在跑完後看它產生的檔)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

EVENTLOG_DIR = "/tmp/spark-events"       # event log 落地位置(本機示範用)
os.makedirs(EVENTLOG_DIR, exist_ok=True)

spark = (SparkSession.builder.appName("SparkNotes-第25課")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.eventLog.enabled", "true")             # ★ 開啟 event log
         .config("spark.eventLog.dir", f"file://{EVENTLOG_DIR}")  # ★ 寫到哪
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
print("event log dir:", EVENTLOG_DIR)
""")

nb.md("""
## 1. Event Log:事後重建 UI 的原料

Spark 在跑的時候會發出一連串**事件**(job 開始、stage 完成、task metrics……)。
開啟 event log 後,這些事件會被**寫成一個檔案**。app 結束後,把這個檔餵給 History Server,
就能**完整重建當時的 Spark UI**。

關鍵參數:
- `spark.eventLog.enabled=true` — 開關。
- `spark.eventLog.dir=hdfs:///spark-logs`(或 `s3a://...`、本機 `file:///tmp/spark-events`)— 寫哪。
- `spark.eventLog.compress=true` — 壓縮(生產建議開,event log 可能很大)。

> 💡 生產上**一定要開 event log**,而且指向共享儲存(HDFS/S3),否則「昨晚掛掉的 job」事後無從查起。
""")

nb.md("""
### event log 的取捨與注意事項
- **會佔空間**:大型 job 的 event log 可能數百 MB~GB。開 `spark.eventLog.compress=true` 壓縮;
  設定 History Server 的清理策略(`spark.history.fs.cleaner.enabled`)定期刪舊的。
- **不影響正確性、輕微影響效能**:寫 event 是非同步的,額外開銷很小,生產普遍接受。
- **rolling event log**:超長作業(如 streaming)可開 `spark.eventLog.rolling.enabled` 分段輪替,
  避免單一檔案無限膨脹。
""")

nb.code("""
# 【本機可跑】跑一個有 shuffle 的 job,製造一些事件,然後看 event log 檔真的生出來了
df = (spark.range(0, 2_000_000)
      .withColumn("bucket", F.col("id") % 50)
      .groupBy("bucket").count()
      .orderBy("bucket"))
df.count()   # action,觸發計算 → 產生 job/stage/task 事件

# event log 通常在 app 結束(spark.stop())後才會 flush 完整;此時已可看到 inprogress 檔
import glob
files = glob.glob(f"{EVENTLOG_DIR}/*")
print("event log 目錄內容:")
for f in files:
    print(f"  {f}  ({os.path.getsize(f)} bytes)")
print("\\n檔名通常長得像 app-<applicationId>(還在跑時會有 .inprogress 後綴)")
""")

nb.code("""
# 【本機可跑】停掉 session 讓 event log 完整落地,再看一次(.inprogress 後綴會消失)
spark.stop()
import glob, os
files = sorted(glob.glob("/tmp/spark-events/*"))
print("停止後的 event log 檔:")
for f in files:
    print(f"  {os.path.basename(f)}  ({os.path.getsize(f)} bytes)")
print("\\n這個檔就是餵給 History Server 的原料。")
""")

nb.md("""
## 2. Spark History Server:讓已結束的 app 復活

History Server 是一個獨立服務,**讀 event log dir**,把每個 app 的 UI 重建出來給你瀏覽。

```bash
# > ℹ️ [不需執行 或 本機可試] 啟動 History Server
# 指向剛剛的 event log 目錄
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:///tmp/spark-events"
$SPARK_HOME/sbin/start-history-server.sh
# 然後瀏覽器開 http://localhost:18080 —— 會看到剛剛跑過的 app,點進去就是完整的 Spark UI

# 停止
$SPARK_HOME/sbin/stop-history-server.sh
```

- 預設埠 **18080**(和 live UI 的 4040 不同)。
- 生產上 `spark.history.fs.logDirectory` 指向 HDFS/S3 的共享 event log 目錄,
  所有作業的歷史都能在一個地方查。
- 用途:app **早就結束**了仍能分析 —— 「哪個 stage 慢、哪個 task OOM、shuffle 多大」全都還在。

> 💡 如果你本機有裝 Spark(第 00 課),上面的指令可以真的試:先跑完上面的 cell 產生 event log,
> 再啟動 History Server,就能在 18080 看到這份 app。
""")

nb.md("""
### live UI(4040)vs History Server(18080)

| | Live Spark UI | History Server |
|--|---------------|----------------|
| 埠 | 4040(被占用往上 4041…) | 18080 |
| 何時可看 | **app 執行中** | app **結束後**(讀 event log) |
| 資料來源 | driver 記憶體中的即時狀態 | event log 檔 |
| K8s 存取 | `kubectl port-forward <driver-pod> 4040` | 部署成常駐服務,大家共用 |
| 用途 | 即時盯進度、當下排障 | 事後回溯、比較歷史 run |

> 💡 兩者的**畫面幾乎一樣**(同一套 UI),差別只在「即時 vs 重建」。所以第 10 課學的看 UI 技巧,
> 在 History Server 上完全通用。
""")

nb.md("""
## 3. Metrics 系統(Dropwizard):持續量測

Spark UI / History Server 是「看單一 app」;要**長期、跨 app 監控**,靠的是 Spark 內建的
**Dropwizard metrics** 系統。它把各元件(driver、executor、JVM、streaming……)的指標
輸出到你指定的 **sink**。

- 設定檔:`$SPARK_HOME/conf/metrics.properties`(或用 `spark.metrics.conf.*` 以 conf 方式設)。
- sink 種類:Console、CSV、JMX、Graphite,以及最常用的 **PrometheusServlet**(雲原生首選,暴露 HTTP endpoint 給 Prometheus scrape)。
- source:JVM source(GC、heap)、executor source、DAGScheduler、streaming source……

### 送到 Prometheus:PrometheusServlet
Spark 3.0+ 內建 `PrometheusServlet`,把 metrics 以 Prometheus 格式**暴露在一個 HTTP endpoint**,
讓 Prometheus 直接來 scrape。

```properties
# > ℹ️ [不需執行] metrics.properties 範例:開啟 PrometheusServlet
*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet
*.sink.prometheusServlet.path=/metrics/prometheus
# driver / executor 的 JVM source 也打開
*.source.jvm.class=org.apache.spark.metrics.source.JvmSource
```
```bash
# > ℹ️ [不需執行] 也可用 conf 直接送
--conf spark.ui.prometheus.enabled=true
--conf spark.metrics.conf.*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet
```
""")

nb.md("""
## 4. Prometheus + Grafana 整合

```
Spark driver/executor
   │  暴露 /metrics/prometheus(PrometheusServlet)
   ▼
Prometheus ── 定時 scrape、存成時間序列 ──►  Grafana(畫 dashboard、告警)
```

### 架構要點
- **Prometheus** 定時去 scrape 每個 Spark 元件的 metrics endpoint(K8s 上常用 ServiceMonitor 自動發現)。
- **Grafana** 從 Prometheus 查資料、畫圖、設 alert(有現成的 Spark dashboard 樣板可匯入)。

```yaml
# > ℹ️ [不需執行] Prometheus scrape 設定(概念示意)
scrape_configs:
  - job_name: 'spark'
    metrics_path: /metrics/prometheus
    static_configs:
      - targets: ['spark-driver:4040']
```

### 要 scrape / 常看的關鍵 metrics

| 類別 | 關鍵指標 | 為什麼重要 |
|------|----------|-----------|
| Executor 記憶體 | JVM heap used、storage/execution memory | 逼近上限 → OOM 前兆 |
| **GC** | GC time / GC 次數 | GC 佔比高 → executor 記憶體不足或核心太多 |
| Task | task 失敗率、重試數、平均時長 | 失敗率升高 → 節點壞/資料問題 |
| Shuffle | shuffle read/write bytes、spill | 大量 spill → 記憶體不足;shuffle 爆量 → 該優化 |
| Streaming | input rate、processing rate、batch duration、狀態大小 | 見下節 |
| 資源 | executor 數(dynamic allocation)、CPU 使用率 | 成本與利用率 |

> 💡 告警設哪裡:**batch duration 逼近 trigger interval**(streaming 快追不上)、
> **task 失敗率突增**、**GC time 佔比過高**、**executor 記憶體接近上限**。
""")

nb.md("""
### 三層監控,別只看一層

生產監控要分層,每層回答不同問題,缺一不可:

```
① 基礎設施層  節點/pod 的 CPU、記憶體、磁碟、網路(K8s metrics、node exporter)
                └─ 回答:機器本身健康嗎?
② Spark 應用層  executor 記憶體/GC、task 失敗率、shuffle/spill(PrometheusServlet)
                └─ 回答:Spark 作業跑得健康嗎?
③ 業務/資料層  處理筆數、延遲、資料品質、SLA 達成率(自訂 metrics / StreamingQueryListener)
                └─ 回答:結果對不對、有沒有準時?
```

> ⚠️ 只看 ① 常會漏掉「機器很閒但 job 卡在傾斜」;只看 ③ 又不知道為什麼慢。三層一起看才定位得快。
""")

nb.md("""
## 5. Streaming 監控:StreamingQueryListener 與 lastProgress

Structured Streaming 每個 micro-batch 都會產生一份**進度報告**,是監控串流健康的核心:
- `query.lastProgress` — 最近一個 batch 的進度(dict)。
- `query.recentProgress` — 最近數個 batch。
- `StreamingQueryListener` — 註冊回呼,每個 batch 完成自動觸發(可推到監控系統)。

關鍵欄位:
- `inputRowsPerSecond` / `processedRowsPerSecond` — **進來的速度 vs 處理的速度**。前者持續 > 後者 → 追不上、會累積延遲。
- `batchDuration` — 每批處理時間;逼近 trigger interval 就危險。
- `numInputRows` — 這批處理了幾列。
- `stateOperators` — 有狀態運算的**狀態大小**(狀態無限膨脹是 streaming 頭號穩定性問題,連第 18 課)。
""")

nb.code("""
# 【本機可跑】用 rate source 跑一個小 streaming query,讀它的 lastProgress
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time, json

spark = (SparkSession.builder.appName("SparkNotes-第25課-streaming")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# rate source:每秒自動產生 rowsPerSecond 列,內建 timestamp/value,拿來練監控最省事
stream = (spark.readStream.format("rate").option("rowsPerSecond", 50).load())
agg = stream.withColumn("bucket", F.col("value") % 5).groupBy("bucket").count()

query = (agg.writeStream.format("memory").queryName("q_monitor")
         .outputMode("complete").start())

time.sleep(6)   # 讓它跑幾個 micro-batch
print("=== query.lastProgress(最近一批的進度)===")
print(json.dumps(query.lastProgress, indent=2, default=str)[:1200])
""")

nb.code("""
# 【本機可跑】從 lastProgress 抽出最該盯的幾個健康指標
p = query.lastProgress
if p:
    print("batchId           :", p.get("batchId"))
    print("numInputRows      :", p.get("numInputRows"))
    print("inputRowsPerSecond:", p.get("inputRowsPerSecond"))
    print("processedRowsPerSecond:", p.get("processedRowsPerSecond"))
    print("batchDuration(ms) :", p.get("batchDuration"))
    print("→ 若 inputRowsPerSecond 長期 > processedRowsPerSecond,代表處理追不上,延遲會累積")

query.stop()
""")

nb.code("""
# 【本機可跑】用 StreamingQueryListener:每個 batch 完成時自動被呼叫(生產上在這裡把指標推去監控系統)
from pyspark.sql.streaming import StreamingQueryListener

class MyListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        print("query 開始:", event.name)
    def onQueryProgress(self, event):
        p = event.progress
        print(f"  [batch {p.batchId}] rows={p.numInputRows} "
              f"proc/s={p.processedRowsPerSecond}")
    def onQueryTerminated(self, event):
        print("query 結束:", event.id)

listener = MyListener()
spark.streams.addListener(listener)

s2 = spark.readStream.format("rate").option("rowsPerSecond", 20).load()
q2 = s2.writeStream.format("memory").queryName("q_listener").start()
time.sleep(5)
q2.stop()
spark.streams.removeListener(listener)
print("→ 生產上把 onQueryProgress 裡的指標推到 Prometheus/StatsD/log,就能持續監控串流健康")
""")

nb.md("""
## 監控盲點清單(這些最容易漏)
- **只在 job 掛了才看**:健康時就該建立 baseline(正常的 batch duration、記憶體水位),才知道「異常」長怎樣。
- **沒監控狀態大小**:streaming 的狀態無限膨脹是隱形殺手,某天突然 OOM —— 要持續盯 `stateOperators`。
- **只看平均、不看分佈**:平均 task 時間正常,但 P99 爆高 = 傾斜/straggler。要看分位數。
- **告警沒有可行動性**:告警一響卻不知道要做什麼 → 告警疲勞。每條告警都要對應一個 runbook 動作。
- **event log 沒開或本機碟**:等到要事後分析才發現沒開,悔不當初。
""")

nb.md("""
## 面試點速記
- **「app 結束後如何分析?」** → 開 `spark.eventLog.enabled`,event log 寫到共享儲存;用 **History Server**(18080)
  讀 event log **重建完整 UI**。
- **「要監控哪些關鍵 metrics?」** → executor 記憶體 / GC 佔比 / task 失敗率 / shuffle 量與 spill;
  streaming 另看 **input vs processing rate、batch duration、狀態大小**。
- **「怎麼串監控?」** → Dropwizard metrics → PrometheusServlet 暴露 endpoint → Prometheus scrape → Grafana 畫圖告警。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:產生並檢視 event log**

改變 `spark.eventLog.dir` 到另一個目錄,重跑一個 job,確認新目錄產生了 event log 檔。
(進階,若本機有裝 Spark)啟動 History Server 指向該目錄,在瀏覽器 18080 找到你的 app。
""", starter="""# 提示:重建 SparkSession,改 spark.eventLog.dir,跑個 job,再 glob 看檔案
""")

nb.exercise("""
**練習 2:讀 streaming 進度**

用 rate source 起一個 streaming query,每 2 秒印一次 `lastProgress` 的
`inputRowsPerSecond` 與 `processedRowsPerSecond`,連印 3 次,判斷它追不追得上。
""", starter="""# 提示:readStream.format("rate")... start(),迴圈 time.sleep(2) + 讀 query.lastProgress
""")

nb.exercise("""
**練習 3:設計告警**

假設你負責一個 7x24 的 streaming 作業。列出你會在 Grafana 設哪 3~4 條告警規則
(指標 + 觸發條件 + 為什麼)。
""", starter="""# 告警 1:指標 / 條件 / 理由
# 告警 2:
# 告警 3:
""")

nb.note("記下:event log 的兩個關鍵 conf、History Server 埠(18080)vs live UI(4040);以及 streaming 監控最該盯的三個數字(input rate / processing rate / batch duration)。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| event log | `spark.eventLog.enabled=true` + `spark.eventLog.dir`(生產指向 HDFS/S3);事後分析原料 |
| History Server | `start-history-server.sh`,`spark.history.fs.logDirectory`,埠 **18080**;重建已結束 app 的 UI |
| live UI vs History | 4040 = 跑的時候;18080 = 跑完之後 |
| metrics 系統 | Dropwizard;`metrics.properties` / `spark.metrics.conf.*`;source(JVM/executor)+ sink |
| Prometheus | `PrometheusServlet` 暴露 `/metrics/prometheus`;`spark.ui.prometheus.enabled=true` |
| Grafana | 從 Prometheus 查、畫 dashboard、設告警 |
| 關鍵 metrics | heap/GC、task 失敗率、shuffle/spill;streaming: input/processing rate、batch duration、狀態大小 |
| streaming 監控 | `query.lastProgress` / `recentProgress` / `StreamingQueryListener` |

## 📖 延伸閱讀
- Monitoring and Instrumentation:https://spark.apache.org/docs/latest/monitoring.html
- Structured Streaming Programming Guide(Monitoring 段):https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#monitoring-streaming-queries
- 下一課:`26_cost_and_stability` —— speculative execution、spot 容錯、external shuffle service、成本與穩定性。
""")

nb.save("../notebooks/25_monitoring_history_server.ipynb")
