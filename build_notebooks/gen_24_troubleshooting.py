from nbhelper import NB

nb = NB(title="第 24 課:疑難排解方法論(排障是專業分水嶺)")

nb.md("""
# 第 24 課:疑難排解方法論 🔍

會寫 Spark 的人很多,**出事能快速定位並修好**的人少 —— 這就是專業分水嶺。
這一課不是背錯誤訊息,而是給你一套**可重複的排障流程**,加上一張「常見錯誤 → 根因 → 確認 → 修復」大表,
再教你用 Spark 4.0 的**結構化 JSON logging** 與 **Error Class Framework** 更有效率地查問題。
""")

nb.md("""
## 學習目標
- 內化一套排障流程:**症狀 → 定位 → 假設 → 驗證 → 修復**。
- 知道 driver / executor log 在 client / cluster / K8s 各跑在哪、怎麼撈、看什麼關鍵字。
- 會用 Spark 4.0 結構化 JSON logging + `jq` 過濾查詢。
- 認識 Spark 4.0 Error Class / SQLSTATE,能依 error class 查文件。
- 對 8 類常見錯誤(OOM、FetchFailed、stage 反覆失敗、序列化、慢查詢、container killed、傾斜、small files)
  能說出症狀、根因、如何確認、如何修。
- 能本機重現一個 Task not serializable 與一個慢查詢,並示範定位方法。
""")

nb.md("""
## 先修 / 前置
- 第 10 課(Spark UI)、第 13 課(資料傾斜)、第 14 課(記憶體 / OOM)、第 22 課(部署模式,決定 log 在哪)。
- 本課有兩個**本機可跑**的重現示範(序列化錯誤、慢查詢);其餘(叢集 log、jq、K8s)為觀念 + 指令。
""")

nb.md("""
## 1. 排障方法論:一套可重複的流程

遇到問題**別急著改 config**。照這個流程走,80% 的問題會自己浮出來:

```
① 症狀   到底發生什麼?(報錯訊息全文 / job 卡住 / 變慢 / 結果不對)
    │
② 定位   去哪看?—— Spark UI(哪個 stage/task 失敗、慢在哪)
    │        + driver/executor log(exception 全文與 stack trace)
    │        + explain() / SQL 計畫(邏輯是不是就錯了)
    ▼
③ 假設   形成一個「可被否證」的假設:例如「是 executor 記憶體不足 → OOM」
    │
④ 驗證   用最小代價確認假設:看 UI 的 GC/spill、看 log 關鍵字、縮小資料重現
    │
⑤ 修復   針對根因改(不是亂調),改完**回到 ① 確認症狀消失**且沒引入新問題
```

> 💡 心法:**先讀完整錯誤訊息與 stack trace 的第一個 "Caused by"**。很多人只看最外層 exception
> 就開始猜,真正的根因往往在最底層那個 `Caused by`。
""")

nb.md("""
### 定位三大工具,分別回答什麼問題

| 工具 | 回答的問題 | 怎麼用 |
|------|-----------|--------|
| **Spark UI**(4040 / History Server) | 哪個 stage/task 失敗或慢?資料是否傾斜?有沒有 spill/GC? | 看 Stages 的 task 時間分佈、Shuffle Read/Write、SQL 分頁的最貴節點 |
| **Log**(driver/executor) | **確切的 exception 與 stack trace** | 撈 log grep 關鍵字(見下節) |
| **`explain()` / SQL 計畫** | 邏輯層面對不對?join 策略?有沒有多餘 shuffle? | 執行前先看計畫,見第 06/12 課 |
""")

nb.md("""
## 2. driver / executor log:在哪、怎麼撈、看什麼

**log 的位置完全取決於部署模式(第 22 課)**:

| 場景 | driver log | executor log |
|------|-----------|--------------|
| **local / client mode** | 直接印在你的終端 | 同終端(混在一起) |
| **YARN cluster** | `yarn logs -applicationId <appId>`(app 結束後,需開 log aggregation) | 同上,或 YARN UI 進 container |
| **K8s cluster** | `kubectl logs <driver-pod> -n <ns>` | `kubectl logs <executor-pod>`;pod 已消失則靠 log 收集系統 |
| **事後** | Spark **History Server**(第 25 課)重建 UI;log 靠 ELK/Loki 等集中式 | 同左 |

```bash
# > ℹ️ [不需執行] 常用撈 log 指令
yarn logs -applicationId application_1720000000000_0042 | less        # YARN
kubectl logs daily-etl-driver -n spark-jobs --tail=500                # K8s driver
kubectl logs daily-etl-driver -n spark-jobs | grep -i "error\\|exception\\|caused by"
```

### log 裡優先 grep 的關鍵字
`Exception`、`Caused by`、`ERROR`、`OutOfMemoryError`、`FetchFailed`、`Lost task`、
`ExecutorLostFailure`、`Container killed`、`killed by YARN`、`OOMKilled`、`Task not serializable`。
""")

nb.md("""
## 3. Spark 4.0 結構化 JSON Logging

Spark 4.0 起,log 可輸出成**結構化 JSON**(每行一個 JSON 物件),而不是純文字。
好處:log 進 ELK/Loki/CloudWatch 後**可以用欄位查詢**,不用寫脆弱的正則去 parse 文字。

### 啟用方式
Spark 4.0 預設的 `log4j2.properties` 已內建 JSON layout 的選項;把 log4j2 設定切到 JSON template,
或用內建設定即可。概念上 log event 會帶結構化欄位。

```json
// > ℹ️ [不需執行] 結構化 JSON log 的一行(示意)
{
  "ts": "2026-07-03T02:14:57.123Z",
  "level": "ERROR",
  "logger": "org.apache.spark.executor.Executor",
  "msg": "Exception in task 3.0 in stage 5.0 (TID 812)",
  "context": { "task_id": "812", "stage_id": "5", "executor_id": "7" },
  "exception": { "class": "java.lang.OutOfMemoryError", "msg": "Java heap space" }
}
```

### 用 jq 查詢(這就是 JSON log 的殺手鐧)
```bash
# > ℹ️ [不需執行] 假設 log 檔每行一個 JSON 物件
# 只看 ERROR 等級
jq 'select(.level=="ERROR")' app.jsonl

# 找所有 OOM,並只印時間與 executor
jq 'select(.exception.class // "" | test("OutOfMemory")) | {ts, exec: .context.executor_id}' app.jsonl

# 統計每個 executor 的錯誤數(揪出壞掉的節點)
jq -r 'select(.level=="ERROR") | .context.executor_id' app.jsonl | sort | uniq -c | sort -rn

# 追某個 stage 的所有事件
jq 'select(.context.stage_id=="5")' app.jsonl
```

> 💡 相對純文字 log:JSON log **可依欄位精準過濾與聚合**(哪個 executor 錯最多、哪個 stage 出事),
> 不必跟多行 stack trace 的換行搏鬥,排障效率大幅提升。
""")

nb.md("""
## 4. Spark 4.0 Error Class Framework

Spark 4.0 把錯誤系統化了:每個錯誤有**穩定的 error class 名稱**(如 `DIVIDE_BY_ZERO`、
`UNRESOLVED_COLUMN`、`CANNOT_CAST_DATATYPE`)與 **SQLSTATE** 代碼,訊息也標準化、帶參數。

好處:
- **可用 error class 名稱直接查官方文件**,不必 google 一整串英文訊息。
- 程式可以**依 error class 做分支處理**,而不是字串比對脆弱的訊息。
- 訊息更結構化、跨版本穩定。

```
// 典型 Spark 4.0 錯誤長相(訊息開頭就有 error class 與 SQLSTATE)
[DIVIDE_BY_ZERO] SQLSTATE: 22012
Division by zero. Use `try_divide` to tolerate divisor being 0 ...
```

排障做法:看到 `[XXX_ERROR_CLASS]`,直接去官方 **Error Conditions** 頁面查這個 class,
會有明確的成因與建議修法。
""")

nb.code("""
# 【本機可跑】看一個真實的 Spark 4.0 error class(ANSI mode 預設開啟,除以 0 會報 DIVIDE_BY_ZERO)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.appName("SparkNotes-第24課")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

try:
    # Spark 4.x 預設 ANSI mode:整數除以 0 會丟出帶 error class 的例外
    spark.range(1).select((F.lit(1) / F.lit(0)).alias("x")).collect()
except Exception as e:
    msg = str(e)
    print("錯誤訊息開頭:")
    print(msg[:400])
    print("\\n→ 注意訊息裡的 [ERROR_CLASS] 與 SQLSTATE,可直接拿去查官方 Error Conditions 文件")
""")

nb.md("""
## 5. 常見錯誤系統性整理(大表)

先看全表,再逐項展開。**排障時對照症狀往下查**。

| # | 錯誤 | 典型症狀 | 主要根因 | 如何確認 | 如何修 |
|---|------|----------|----------|----------|--------|
| 1 | **OutOfMemoryError** | `java.lang.OutOfMemoryError: Java heap space`;task 反覆失敗 | driver:`collect()`/broadcast 太大;executor:單分區太大/資料傾斜 | 分辨 driver 還是 executor;看 UI 的 spill/GC | driver 記憶體↑或別 collect;executor 減少每分區資料/加記憶體/處理傾斜 |
| 2 | **FetchFailedException** | shuffle read 階段 `FetchFailed`;stage 重跑 | executor 掛/網路/磁碟滿/shuffle service 不穩 | 看是哪個 executor 失聯;看磁碟與 overhead | 修 OOM(常是連鎖)、加磁碟、開/穩定 ESS、減 shuffle 量 |
| 3 | **stage 反覆失敗/重試** | 同一 stage retry 多次後 job 掛 | 上游 OOM/FetchFailed 連鎖;非確定性資料 | 看 UI stage 的 attempt 數與失敗原因 | 找**最初**的失敗根因(通常是 1 或 2),別只看重試 |
| 4 | **Task not serializable / Kryo** | `Task not serializable` / 序列化例外 | closure 引用了不可序列化物件(SparkSession、連線、大物件) | 看 stack trace 指出的類別 | 把物件移進 executor 端建立;broadcast;用可序列化型別 |
| 5 | **慢查詢** | job 能跑完但很慢 | shuffle 過多、傾斜、小檔、join 策略差、沒 pushdown | UI SQL 分頁找最貴節點;explain() | 見對應課(11/12/13/16);減 shuffle、broadcast、修傾斜 |
| 6 | **Container killed(YARN/K8s)** | `Container killed by YARN for exceeding memory` / `OOMKilled` | **memoryOverhead 太小**(堆外爆) | 看容器記憶體 vs 用量;PySpark 尤甚 | 調大 `memoryOverhead` / `pyspark.memory`;減每分區資料 |
| 7 | **資料傾斜** | 少數 task 超久、其他早完;某 task OOM | 某 key 資料量遠大於其他(連第 13 課) | UI stage 的 task 時間/資料量分佈極不均 | salting、AQE skew join、broadcast 小表 |
| 8 | **small files / 太多 task** | task 數爆多、每個超小;讀取慢 | 來源一堆小檔;分區過細 | UI task 數 vs 資料量;檔案數量 | coalesce/repartition、compaction、maxPartitionBytes(連第 16 課) |
""")

nb.md("""
### 展開 1 & 6:OOM 與 Container killed(最常混淆)

- **heap OOM**(`OutOfMemoryError: Java heap space`):是 **JVM heap 內**不夠。
  - driver 端:多半是 `collect()`/`toPandas()` 一大包、或 broadcast 的表太大。→ 別 collect、調大 driver 記憶體、改用 write 落地。
  - executor 端:單一分區資料太大(常因傾斜)、cache 太多。→ 增加分區數、修傾斜、調 executor 記憶體。
- **Container killed / OOMKilled**:**不是 heap**,是**整個容器**超過向叢集要的總記憶體 —— 爆的是**堆外**
  (Python 行程、netty shuffle buffer)。heap dump 看起來還沒滿也會被殺。→ 調大 **`memoryOverhead`**。

> ⚠️ 面試常問「executor 明明 heap 沒滿為什麼被 kill?」答案就是 **overhead(堆外)不足**,連第 23 課。
""")

nb.md("""
### 展開 2 & 3:FetchFailed 與 stage 反覆重試通常是「連鎖反應」

一個 executor 因 OOM 掛掉 → 它寫的 shuffle 檔讀不到 → 下游 `FetchFailedException` → Spark 判定
shuffle 資料遺失 → **重跑整個上游 stage** → 再次 OOM → …… 惡性循環。

排障要點:**不要只看最後的 FetchFailed**,往上翻 log 找**第一個**失敗(通常是某個 executor 的 OOM
或 container killed)。修掉源頭,連鎖就停。External Shuffle Service(第 26 課)能讓 executor 掛了
shuffle 資料仍在,打斷這個循環。
""")

nb.md("""
### 展開 4:Task not serializable(Kryo / pickling)

Spark 要把你的函式(closure)序列化後送到 executor 執行。如果 closure 裡**抓到了不可序列化的東西**
(SparkSession/SparkContext、DB 連線、大型不可 pickle 物件),就會炸。

- **修法**:
  - 需要的連線/物件**在 executor 端(函式內部或 `mapPartitions` 裡)才建立**,不要從 driver 帶過去。
  - 大的唯讀資料用 **broadcast**。
  - 別在 UDF/closure 裡引用 `spark`。
""")

nb.code("""
# 【本機可跑】重現「序列化 / 引用 SparkContext」錯誤,並示範如何從錯誤訊息定位
rdd = spark.sparkContext.parallelize(range(5))

print("=== 錯誤示範:closure 裡引用了 spark(SparkSession 不可送到 executor)===")
try:
    # 在 executor 端的 lambda 裡引用 driver 的 spark → 觸發序列化/引用錯誤
    bad = rdd.map(lambda x: spark.range(x).count()).collect()
except Exception as e:
    print(type(e).__name__)
    print(str(e).splitlines()[0][:200])
    print("→ 訊息會指出你在 transformation 裡引用了 SparkContext/SparkSession,這就是定位點")

print("\\n=== 正確做法:executor 端只做純運算,不碰 spark ===")
good = rdd.map(lambda x: x * x).collect()      # 只用可序列化的純函式
print("結果:", good)
""")

nb.md("""
### 展開 5:慢查詢定位(從 UI SQL 找最貴節點)

流程:
1. 打開 **Spark UI → SQL / DataFrame** 分頁,點進這個查詢。
2. 看計畫圖,找 **duration / rows / spill 最大的節點**(通常是某個 `Exchange`(shuffle)、`SortMergeJoin`、
   或掃描大表的節點)。節點上會標 metrics。
3. 對照 **Stages** 分頁:哪個 stage 最久?task 時間是否**極不均**(→ 傾斜)?有沒有 **spill to disk**(→ 記憶體不足)?
4. 用 `explain("formatted")` 對照,確認 join 策略、有沒有 predicate pushdown / column pruning。
""")

nb.code("""
# 【本機可跑】製造一個「相對慢」的查詢,並示範用 explain 定位最貴節點
import time

big = spark.range(0, 5_000_000).withColumn("k", (F.col("id") % 1000))
# 一個含 shuffle 的聚合 + 排序:計畫裡會有 Exchange(shuffle),那通常就是最貴的地方
q = (big.groupBy("k").agg(F.count("*").alias("c"), F.sum("id").alias("s"))
        .orderBy(F.col("c").desc()))

print("=== explain(formatted):找 Exchange / Sort / Aggregate 等最貴節點 ===")
q.explain("formatted")

t0 = time.time()
q.count()                                   # action 觸發實際計算
print(f"\\n耗時 {time.time()-t0:.2f}s。現在去 UI 的 SQL 分頁,看哪個節點的 rows/duration 最大。")
print("UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 6. 事後分析:event log + History Server

app 跑完 UI(4040)就消失了,但只要開了 **event log**(`spark.eventLog.enabled=true`),
就能用 **Spark History Server** 事後重建整個 UI 來分析 —— 這是下一課(第 25 課)的主題,
也是生產排障的必備:「昨晚那個掛掉的 job,現在還能不能查?」答案就靠 event log。
""")

nb.md("""
### 排障心法:二分縮小 + 最小重現

當問題複雜到不知從何下手,用這兩招:
- **二分縮小(bisect)**:把 pipeline 從中間切開,分段 `.count()` / `.write` 落地,確認**問題出在哪一段**。
  一段一段往前推,很快能鎖定「就是這個 join / 這個 UDF」出事。
- **最小重現(minimal repro)**:用 `limit()` 或抽樣把資料縮到最小、砍掉無關的欄與步驟,
  直到「還能重現」的最小程式。這時根因往往已經一目了然,修完也好驗證。

> 💡 這兩招對「結果不對」(邏輯 bug)特別有效 —— 邏輯錯誤不會有 exception,只能靠縮小範圍逼出來。
""")

nb.md("""
### 一個完整範例:把方法論走一遍

**症狀**:生產 job 昨晚失敗,排程器只顯示「Spark application failed」。

1. **定位**:去 History Server(第 25 課)開這個 app 的 UI → Jobs 分頁看到某 job 失敗 →
   點進 Stages,發現 stage 8 有大量 `FetchFailed`,且 attempt 重試了 4 次。
2. **往上找根因**:FetchFailed 是**結果**不是**原因**。翻 executor log,發現 stage 8 之前,
   executor 5 曾 `Container killed ... OOMKilled`。
3. **假設**:executor 5 因堆外記憶體不足被 kill → 它的 shuffle 檔遺失 → 下游 FetchFailed → 連鎖重試耗盡。
4. **驗證**:確認是 PySpark 作業、`memoryOverhead` 只給了預設值(384MB),而該 stage 有大量 Python UDF。
5. **修復**:調大 `spark.executor.memoryOverhead` 到 2g,重跑成功。回頭確認 FetchFailed 消失。

> 這個案例濃縮了本課精華:**症狀在下游、根因在上游;OOMKilled 是堆外;先找第一個失敗,不要被重試迷惑。**
""")

nb.divider("練習")

nb.exercise("""
**練習 1:分辨 OOM 類型**

你在 K8s 上看到 executor pod 狀態 `OOMKilled`,但 driver log 裡沒有 `OutOfMemoryError: Java heap space`。
(a) 這比較可能是 heap OOM 還是堆外?(b) 你會先調哪個參數?(c) 若是 PySpark 作業,為什麼特別容易中?
""", starter="# (a)(b)(c)\n")

nb.exercise("""
**練習 2:寫排查步驟(附症狀)**

症狀:一個每天跑的 ETL 今天變超慢,UI 的某個 stage 有 200 個 task,其中 199 個 30 秒內完成,
剩 1 個跑了 20 分鐘還沒完,且該 task 的 shuffle read 資料量是其他的 100 倍。
請寫出你的**排查步驟**與**最可能的根因與修法**。
""", starter="""# 排查步驟:
# 1.
# 2.
# 根因假設:
# 修法:
""")

nb.exercise("""
**練習 3:重現並定位序列化錯誤**

改寫上面的序列化示範:故意在 `mapPartitions` 裡「正確地」建立一個(假的)連線物件,
說明為什麼這樣就不會觸發序列化錯誤。(不需真的連線,用一個 print 代表建立即可。)
""", starter="""def process(iterator):
    conn = "假裝這裡建立了 DB 連線(在 executor 端)"
    for x in iterator:
        yield x * 2
# rdd.mapPartitions(process).collect()
""")

nb.note("把「症狀→定位→假設→驗證→修復」流程和那張常見錯誤大表用自己的話濃縮成一頁;每次線上排障後回來補一筆真實案例。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 排障流程 | 症狀 → 定位(UI/log/explain)→ 假設 → 驗證 → 修復 → 回頭確認 |
| 讀 log 心法 | 先看**最底層的 `Caused by`**;grep `Exception/Caused by/OOM/FetchFailed/killed` |
| log 位置 | client=終端;YARN cluster=`yarn logs`;K8s=`kubectl logs <pod>`;事後=History Server |
| JSON logging | Spark 4.0 結構化 log,用 `jq` 依欄位過濾/聚合(哪個 executor/stage 出錯) |
| Error Class | Spark 4.0 錯誤有 `[ERROR_CLASS]`+SQLSTATE,直接查官方 Error Conditions |
| heap OOM vs Container killed | heap=JVM 內不夠;killed/OOMKilled=堆外(overhead)不夠 |
| FetchFailed | 常是 executor OOM 的**連鎖**;找最初根因;ESS 可打斷循環 |
| Task not serializable | closure 引用了 spark/連線;移進 executor 端或 broadcast |
| 慢查詢 | UI SQL 分頁找最貴節點;看 task 是否傾斜、有無 spill |

## 📖 延伸閱讀
- Spark Error Conditions(error class 清單):https://spark.apache.org/docs/latest/sql-error-conditions.html
- Structured Logging(SPARK-47240 相關,見 Configuration 的 logging 段落):https://spark.apache.org/docs/latest/configuration.html#configuring-logging
- Monitoring and Instrumentation:https://spark.apache.org/docs/latest/monitoring.html
- 下一課:`25_monitoring_history_server` —— event log、History Server、Prometheus/Grafana 監控。
""")

nb.save("../notebooks/24_troubleshooting.ipynb")
