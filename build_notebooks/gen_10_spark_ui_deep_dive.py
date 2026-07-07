from nbhelper import NB

nb = NB(title="第 10 課:Spark UI 逐頁精讀")

nb.md("""
# 第 10 課:Spark UI 逐頁精讀 🔬

歡迎來到**階段 3:效能調校**——整個課程最重要的一段。而效能調校的第一件事,
不是背一堆 config,而是**學會看 Spark UI**。Spark UI 是你排障的「儀表板 + 病歷」:
慢在哪個 stage、哪個 task 是拖油瓶(straggler)、shuffle 搬了多少、GC 燒了多久、
你以為設好的參數到底有沒有生效——全都寫在上面。

精通 Spark 的人,和一般人的差別,往往就是**「開 UI 看一眼就知道問題在哪」**。
這一課我們把 UI 的每一個分頁「你會看到什麼 → 代表什麼 → 怎麼判讀」講透,
最後用一個真的會傾斜(skew)的查詢,帶你一步步在 UI 裡把問題抓出來。
""")

nb.md("""
## 學習目標
- 知道怎麼開 Spark UI、多 app 同時跑時 port 怎麼遞增、app 結束後怎麼靠 **History Server** 回看。
- 看懂 **Jobs / Stages / SQL / Storage / Executors / Environment** 每個分頁的關鍵欄位。
- 會用 Stages 分頁的 **Event Timeline** 和 **Summary Metrics** 判斷**資料傾斜**與 **straggler**。
- 會用 **max/median 比值**量化傾斜、用 **GC time 佔比**判斷記憶體壓力。
- 會在 SQL 分頁讀**實體計畫圖**、找 **Exchange**、確認 **AQE** 有沒有生效。
- 建立一張「**症狀 → 可能原因 → 去哪個分頁確認**」的排障判讀清單。
""")

nb.md("""
## 先修 / 前置
- 先讀 **第 00 課**(建好環境、知道 UI 在 `http://localhost:4040`)、**第 01 課**(partition、shuffle、narrow/wide)、
  **第 02 課**(Driver/Executor、Job→Stage→Task 怎麼切)。
- 需要的資料檔(從 `notebooks/` 出發的相對路徑):
  - `../data/skewed_orders.csv` — `order_id, cust_key, amount`,其中 `cust_key='HOT'` 佔約 **70%**(共 30 萬列)→ 製造傾斜。
  - `../data/customers.csv` — `cust_key, segment`(5001 列)→ 當 join 的維度表。
- **強烈建議**:一邊跑這份 notebook,一邊開著瀏覽器的 `http://localhost:4040`。這一課的重點在「對照著看」。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第10課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")   # 單機資料小,shuffle 分區設 8
    .config("spark.sql.adaptive.enabled", "true")  # AQE 開著(稍後會示範關掉它才「看得見」傾斜)
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、開啟 Spark UI:port、多 app、History Server")

nb.md("""
## UI 從哪來?為什麼只在「跑的時候」才有?

每個 `SparkSession`(嚴格說是 SparkContext)一啟動,Driver 就會**開一個內嵌的 Web Server**,
預設在 **`http://localhost:4040`**。它是 live 的:即時反映目前這個 app 的 job / stage / executor 狀態。

**關鍵事實(常被忽略,排障時很重要):**
- **UI 只在 app 存活期間存在**。你 `spark.stop()` 或程式跑完退出,4040 就**消失**了——那些 job 記錄也跟著不見。
- 要「事後」回看已結束的 app,得靠 **History Server**(下面說明)。
- 多個 Spark app **同時**跑時,port 會**遞增**:第一個佔 4040,第二個 4041,第三個 4042……
  所以你「以為在看 A,其實看到 B」是很常見的烏龍——**永遠以程式印出來的 `uiWebUrl` 為準**。
""")

nb.code("""
# 永遠用這行確認「這個 session 的 UI 到底在哪個 port」
print("這個 app 的 UI 網址:", spark.sparkContext.uiWebUrl)
print("app 名稱:", spark.sparkContext.appName)
print("app id  :", spark.sparkContext.applicationId)
# 如果你另外又開了一個 notebook / 一個 spark-submit,它會跑到 4041、4042...
# 現在就打開上面這個網址,先大致認識頂部那排分頁。
""")

nb.md("""
## History Server(觀念;本機教學不強制跑)

> ℹ️ 本節為觀念 / 指令示範,標記 **[不需執行]** 的部分是給你在真實環境跑的。

Live UI 會消失,那正式環境怎麼「事後驗屍」?答案是 **Spark History Server**:
app 執行時把事件寫進 **event log**(一份 JSON log),History Server 再讀這些 log,
用**和 live UI 幾乎一樣的介面**重現已結束的 app。

**啟用方式(概念)——在你的 app 加這兩個 config:**
```python
# [不需執行] 真實環境才需要;本機單機教學可略
# .config("spark.eventLog.enabled", "true")
# .config("spark.eventLog.dir", "file:/tmp/spark-events")
```
**啟動 History Server(shell 指令):**
```bash
# [不需執行]
mkdir -p /tmp/spark-events
$SPARK_HOME/sbin/start-history-server.sh   # 預設在 http://localhost:18080
```
- Live UI:**4040**(app 還活著時)。
- History Server:**18080**(讀 event log,回看**已結束**的 app)。
- 排障心法:**現場能看就看 4040;要對比歷史、或 app 已結束,就靠 History Server。**
""")

nb.divider("二、Jobs 分頁:action 觸發、DAG、時間軸")

nb.md("""
## Jobs 分頁:一切的起點

**你會看到什麼:** 一張 job 清單,每個 job 有 Job Id、描述、送出時間、Duration、以及
「Stages: 成功/總數」「Tasks: 成功/總數」的進度。點進單一 job 還有 **DAG Visualization** 和 **Event Timeline**。

**代表什麼:**
- **一個 action 觸發一個 job**。`count()`、`show()`、`collect()`、`write.*()`、`toPandas()` 都是 action;
  `select`、`filter`、`join`、`groupBy` 這些 **transformation 是 lazy 的**,不會自己觸發 job。
- 一個 job 內部被 **shuffle 邊界**切成多個 **stage**;stage 再由許多 **task** 組成(一個 partition → 一個 task)。
- **DAG Visualization** 畫出這個 job 的 stage 依賴圖;藍框就是 stage,stage 之間的連線代表 shuffle。

**怎麼判讀:**
- job 數比你想的多?→ 你可能不小心觸發了多次 action(例如 debug 時到處 `count()` / `show()`)。
- 某個 job 特別久?→ 點進去看它是哪個 stage 慢(進 Stages 分頁細看)。
- 想知道「這行程式對應哪個 job」?→ 看 job 的 **Description**,通常會帶上觸發它的那行 SQL/action。
""")

nb.code("""
# 跑一個會觸發「兩個 action」的例子,等一下去 Jobs 分頁數 job 數
df = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")

print("action 1 -> count():", df.count())          # 觸發 job 1
print("action 2 -> 下面的 show() 會觸發 job 2")
df.groupBy("segment").count().orderBy("segment").show()   # groupBy 有 shuffle,這個 job 會有多個 stage

# transformation 不觸發 job:下面這行「不會」在 Jobs 分頁出現任何東西
lazy = df.filter(F.col("segment") == "A").select("cust_key")
print("上面這行是 lazy 的,還沒有觸發 job(Jobs 分頁不會新增)。呼叫 action 才會。")
""")

nb.md("""
> 💡 現在去 **Jobs 分頁**:應該至少看到 2 個 job(`count` 一個、`show` 一個)。
> 點進 `show` 那個 job 看 **DAG**:你會看到它被切成**兩個 stage**(中間隔著一次 shuffle,因為有 `groupBy`)。
> 這就把第 01 課的「wide transformation → shuffle → 切 stage」在 UI 上眼見為憑了。
""")

nb.divider("三、Stages 分頁:排障的心臟 ❤️")

nb.md("""
## Stages 分頁:90% 的效能問題在這裡現形

**你會看到什麼:** 所有 stage 的清單(Stage Id、描述、Duration、Tasks 進度、
**Input / Output / Shuffle Read / Shuffle Write** 的資料量)。點進單一 stage 才是精華:
**Event Timeline**、**Summary Metrics**、以及每個 **Task** 的明細表。

**代表什麼:** stage 的邊界就是 **shuffle**。一個 stage 內所有 task 做的是同一種 narrow 運算的 pipeline,
彼此獨立、可完全平行;跨 stage 就得經過 shuffle(寫磁碟 → 網路 → 讀回)。
""")

nb.md("""
### 3-1. Event Timeline:一眼看出傾斜與 straggler

點進一個 stage,上方的 **Event Timeline** 把每個 task 畫成一條橫條(依 executor 分列),
顏色代表 task 生命週期的各階段(排程延遲、反序列化、**運算**、**shuffle read/write**、結果序列化)。

**怎麼判讀:**
- **理想**:所有橫條長度**差不多**、幾乎同時開始與結束 → 負載平均,平行度發揮到位。
- **傾斜(skew)的長相**:大多數橫條很短,**其中一兩根特別長**,像「一根獨秀」拖到最後——
  這根長條就是 **straggler(拖油瓶 task)**。整個 stage 的 Duration 會被這根 task 決定
  (stage 要等**最後一個** task 完成才算結束)。
- 橫條裡**橘/黃色的 shuffle 區段**很粗 → 這個 task 搬了超多資料(通常就是熱點 key 落在它身上)。
- 如果每根橫條前面都有一段「排程延遲 / GC」的顏色很長 → 問題不在資料量,而在資源 / GC。
""")

nb.md("""
### 3-2. Summary Metrics:用分位數量化傾斜

Stage 頁面的 **Summary Metrics for ... Tasks** 是一張表,對每個指標給出
**Min / 25th percentile / Median / 75th percentile / Max**。要看的指標:
`Duration`、`Shuffle Read Size / Records`、`Shuffle Write Size`、`GC Time`、`Spill (memory/disk)`。

**判讀心法(記起來,面試會問):**
- **看 Max 相對於 Median 的比值**,而不是看平均。
  - `Max Duration / Median Duration` 若 **> 2~3 倍**,就代表任務**分佈不均**,很可能是**資料傾斜**。
  - 例:median = 2s、max = 40s → 比值 20 倍,幾乎可以斷定嚴重傾斜。
- 同理看 `Shuffle Read` 的 Max vs Median:某個 task 讀進來的資料量遠大於中位數 → 熱點 key 全湧向它。
- **為什麼不能看平均?** 傾斜時大部分 task 很快、少數超慢,平均會被稀釋得「看起來還好」,
  但你的 wall-clock 時間是被那根 Max 決定的。**平均會騙你,分位數不會。**
""")

nb.md("""
### 3-3. Task 表:抓 straggler、看 locality、看 spill

Stage 頁面最下方是**每個 task 一列**的明細表。排障時把它按 **Duration 由大到小排序**,第一列往往就是兇手。

**每欄怎麼讀:**
- **Duration**:排序後看最長的幾個 task——它們是 straggler。
- **Locality Level**:`PROCESS_LOCAL`(最好,資料就在同一 JVM)> `NODE_LOCAL` > `RACK_LOCAL` > `ANY`(最差,要跨網路搬)。
  一堆 `ANY` 代表資料在地性差,task 在等資料透過網路搬過來。
- **Shuffle Read Size / Records**:哪個 task 吃進特別多資料 → 傾斜的直接證據。
- **Spill (Memory) / Spill (Disk)**:**只要非 0,就代表這個 task 的資料塞不進記憶體、溢寫到磁碟了**。
  spill 是效能殺手(多了磁碟 IO),常見於單一 partition 太大(又是傾斜)或聚合狀態太肥。
- **GC Time**:單一 task 花在垃圾回收的時間;若佔 Duration 比例很高 → 記憶體壓力大(見 Executors 分頁)。
""")

nb.divider("四、SQL / DataFrame 分頁:讀懂實體計畫圖")

nb.md("""
## SQL / DataFrame 分頁:DataFrame 使用者最該看的一頁

只要你用 DataFrame / Spark SQL(不是 RDD),每個查詢都會在這裡留下一張**實體計畫圖**。

**你會看到什麼:** 一個由節點串起來的流程圖,由下往上讀(資料由下往上流)。常見節點:
- **Scan csv / Scan parquet**:讀檔。點開看 **number of files read**、**size of files read**、
  **rows output**、以及 pushdown 過的 filter。
- **Filter / Project**:narrow 運算,不切 stage。
- **Exchange**:**就是 shuffle**(第 01 課數 `Exchange` 的那個)。每個 Exchange = 一次跨網路重分配。
- **HashAggregate / SortMergeJoin / BroadcastHashJoin**:聚合與 join 的實作方式。
- 每個節點下面都有 **number of output rows** 和花費時間,滑鼠移上去看細節。

**怎麼判讀:**
- **數 Exchange**:Exchange 越多,shuffle 越多,通常越慢。想辦法減少(第 11、12 課)。
- **看 join 型態**:大表 join 小表卻出現 `SortMergeJoin`(而非 `BroadcastHashJoin`)→ 小表沒被 broadcast,
  白白多一次 shuffle(第 12 課會教怎麼修)。
- **看 AQE 有沒有生效**:AQE 開啟時,計畫圖上會出現 **`AdaptiveSparkPlan isFinalPlan=true`**,
  而且可能看到 `AQEShuffleRead`、`coalesced` 之類的字樣,代表執行期真的依實際資料量調整過計畫。
- **scan 的檔案數 / 大小**:檔案數爆炸(幾千個小檔)→ small files problem(第 15 課);大小和你預期差很多 → schema / 分區沒選對。
""")

nb.code("""
# 跑一個查詢並印出實體計畫;然後去 SQL 分頁看它畫成圖的樣子
orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
cust   = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")

q = (orders.join(cust, "cust_key")
           .groupBy("segment")
           .agg(F.sum("amount").alias("total"), F.count("*").alias("cnt"))
           .orderBy(F.desc("total")))

# explain(True) 印出 邏輯計畫 -> 最佳化後 -> 實體計畫;實體計畫裡數 Exchange
q.explain(True)

# mode="formatted" 更清爽,節點分段列出,對照 UI 的 SQL 圖更好懂
print("\\n==================== formatted 實體計畫 ====================")
q.explain(mode="formatted")
""")

nb.code("""
# 觸發 action,讓這個查詢真的出現在 SQL 分頁(才有 rows/time 可看)
q.show(truncate=False)
print("去 UI 的 SQL / DataFrame 分頁,點最上面那筆查詢,看它的計畫圖:")
print("  - 數一數有幾個 Exchange(= 幾次 shuffle)")
print("  - 找 join 的節點是 SortMergeJoin 還是 BroadcastHashJoin")
print("  - 看最上面有沒有 'AdaptiveSparkPlan isFinalPlan=true'(AQE 生效的證據)")
print("UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("五、Storage 分頁:cache 到底存了什麼")

nb.md("""
## Storage 分頁:確認 cache 有沒有生效、佔多少記憶體

**你會看到什麼:** 目前被 **cache / persist** 的 RDD / DataFrame 清單,每筆顯示
**Storage Level**(如 `Memory Deserialized 1x Replicated`)、**Cached Partitions**、
**Fraction Cached**(快取了幾成)、**Size in Memory**、**Size on Disk**。

**代表什麼 & 怎麼判讀:**
- **只有在你 `cache()`/`persist()` 且真的觸發過一次 action 之後**,這頁才會有東西(cache 也是 lazy 的!)。
- **Fraction Cached < 100%** → 記憶體不夠,只快取了一部分,另一部分每次還是要重算/讀磁碟 → cache 效益打折。
- **Size in Memory** 出乎意料地大 → 你 cache 的資料比想像中肥(可能該先 select 需要的欄再 cache)。
- 看得到 **Storage Level** 就能確認你用的是 `MEMORY_ONLY`、`MEMORY_AND_DISK`(預設)還是別的。
""")

nb.code("""
# 示範 Storage 分頁:cache 一份資料,並用 action 讓它真的被物化
from pyspark import StorageLevel

cached = orders.select("cust_key", "amount")   # 只留需要的欄再 cache(好習慣)
cached.cache()                                  # 或 .persist(StorageLevel.MEMORY_AND_DISK)

print("cache 之前 isCached? ->", cached.is_cached)
print("count() 觸發物化:", cached.count())      # 這一步才真的把資料放進 storage

import time
print("現在去 UI 的 Storage 分頁,應該看到一筆 cache;看它的 Storage Level 與 Size in Memory。")
print("UI:", spark.sparkContext.uiWebUrl, "-> 8 秒後繼續")
time.sleep(8)
""")

nb.md("""
> 💡 對照觀察:再跑一次用到 `cached` 的查詢,去 **SQL 分頁**看它的 scan 節點會變成
> **`InMemoryTableScan`**(直接讀快取,不再讀 CSV)——這就是 cache 有生效的另一個證據。
> 用完記得 `cached.unpersist()` 把記憶體還回去(Storage 分頁那筆會消失)。
""")

nb.divider("六、Executors 分頁:資源、GC、spill 的總覽")

nb.md("""
## Executors 分頁:誰在做事、誰在燒 GC

**你會看到什麼:** 每個 executor(單機 `local[*]` 只會有一個 `driver` 兼 executor)一列,欄位包含:
**RDD Blocks、Storage Memory、Disk Used、Cores、Active/Failed/Complete Tasks、
Task Time (GC Time)、Input、Shuffle Read/Write**。

**怎麼判讀(這頁是判斷「叢集層級」健康度的地方):**
- **Task Time (GC Time)**:UI 直接把 GC 時間標在 task time 旁邊。**GC 佔比 > 10~15% 就要警覺**;
  GC 佔比高 = JVM 一直在回收記憶體 = **記憶體壓力大**(物件太多 / 單一 partition 太大 / cache 太多)。
- **各 executor 的 Task 數 / Shuffle 量差很多** → 資料分佈不均(在真實多 executor 叢集上,這是傾斜的另一個視角)。
- **Failed Tasks** 不為 0 → 有 task 失敗重試(OOM、fetch failure…),點進去追原因。
- **Shuffle Read/Write** 很大 → 這個 app shuffle 很兇,回頭去 Stages / SQL 分頁找可以消掉的 Exchange。
- **Storage Memory** 快滿 → cache 太多或執行記憶體被擠壓,可能開始 spill。
""")

nb.code("""
# 從程式端也能拉到 executor / 記憶體資訊(排障時可自動化檢查)
sc = spark.sparkContext
print("預設平行度 (defaultParallelism):", sc.defaultParallelism)

# StatusTracker:程式化查活躍 stage(PySpark 端 API)
tracker = sc.statusTracker()
print("活躍中的 stage id:", tracker.getActiveStageIds())

# executor 數量:透過 JVM 橋接拿(getExecutorMemoryStatus 含 driver);
# 註:getExecutorInfos() 只有 Scala 端有,PySpark 的 StatusTracker 沒有,別直接呼叫。
n_exec = sc._jsc.sc().getExecutorMemoryStatus().size()
print("目前 executor 數(含 driver):", n_exec)   # 單機 local 模式通常為 1

# 單機下 GC / 記憶體最直觀還是看 Executors 分頁;這裡示範 UI 才是主力
print("詳細 GC / Shuffle / Memory 請對照 UI 的 Executors 分頁:", sc.uiWebUrl)
""")

nb.divider("七、Environment 分頁:確認參數真的生效了")

nb.md("""
## Environment 分頁:排障最容易被忽略、卻最常打臉的一頁

**你會看到什麼:** 這個 app **實際生效**的所有設定:Spark Properties(你設的 config)、
System Properties、Runtime Information(Java 版本等)、Classpath。

**為什麼重要(血淚教訓):** 排效能問題時,超過一半的「怪事」其實是——**你以為設了某個參數,但它根本沒生效**。
常見原因:設定時機太晚(session 已建立)、參數名打錯、被叢集端的設定覆蓋、或設在錯的層級。
**Environment 分頁是唯一的真相來源(source of truth)**:上面寫的才是真的在跑的值。

**怎麼判讀:** 排障 SOP 的第一步,永遠是「去 Environment 分頁確認我想調的那個參數,現在的值是多少」。
""")

nb.code("""
# 程式端也能查「現在真正生效的值」——和 Environment 分頁互相印證
for k in [
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.adaptive.coalescePartitions.enabled",
]:
    try:
        print(f"{k:45s} = {spark.conf.get(k)}")
    except Exception as e:
        print(f"{k:45s} = <未設定/取不到> ({type(e).__name__})")

# 教訓示範:session 建好之後才改「靜態」參數,常常「設了也沒用」
spark.conf.set("spark.sql.shuffle.partitions", "16")   # runtime 可改的參數(SQL 相關多屬此類)
print("\\n改成 16 後 spark.sql.shuffle.partitions =", spark.conf.get("spark.sql.shuffle.partitions"))
print("→ 去 Environment 分頁對照:眼見為憑,不要用『我記得我設了』來排障。")
""")

nb.divider("八、實作:用傾斜的 join 把問題抓出來")

nb.md("""
## 動手做:製造一個會傾斜的查詢,再去 UI 抓兇手

`skewed_orders.csv` 裡 `cust_key='HOT'` 佔了約 **70%**(30 萬列裡有 ~21 萬列)。
我們對它做 `groupBy("cust_key")` 聚合——所有 `'HOT'` 的列在 shuffle 時會被送到**同一個** partition,
於是**某一個 task 要處理 21 萬列,其他 task 只處理零星幾列**。這就是資料傾斜的教科書場景。

> ⚠️ **重點技巧**:Spark 4.x 的 **AQE 有自動處理 skew join 的能力**(`spark.sql.adaptive.skewJoin.enabled`)。
> 如果開著,它可能會把大 partition 自動拆小,你反而**在 UI 看不到傾斜**(這是好事,但不利於學習)。
> 所以下面我們**故意先把 skewJoin 關掉**,讓你**親眼看見**傾斜的長相;看完再打開對比,體會 AQE 的價值。
""")

nb.code("""
import time

# 先確認資料真的傾斜:數一數各 cust_key 的列數
orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
print("總列數:", orders.count())
print("各 key 列數(前幾名):")
orders.groupBy("cust_key").count().orderBy(F.desc("count")).show(5, truncate=False)
# 你會看到 'HOT' 遙遙領先,佔約 7 成
""")

nb.code("""
# 故意關掉 AQE 的 skew join 自動修復,讓傾斜「現形」(這是為了教學觀察)
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")
# 也把自動 broadcast 關掉,強迫走 shuffle join(否則小表被 broadcast 就沒 shuffle 可看)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
print("skewJoin.enabled =", spark.conf.get("spark.sql.adaptive.skewJoin.enabled"))
print("autoBroadcastJoinThreshold =", spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))
""")

nb.code("""
# 跑一個「含 shuffle + skew」的查詢:orders join customers,再 groupBy 聚合
cust = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")

skewed = (orders
          .join(cust, "cust_key")                     # shuffle join(已關 broadcast)
          .groupBy("cust_key")                        # 再一次 shuffle;'HOT' 全擠到同一 partition
          .agg(F.sum("amount").alias("total"),
               F.count("*").alias("cnt"),
               F.avg("amount").alias("avg_amt")))

# 用 write 觸發 action(真的跑完整個 shuffle),寫到 /tmp
skewed.write.mode("overwrite").parquet("/tmp/skew_result")
print("查詢跑完了!現在是去 UI 的黃金時間。")
print("UI:", spark.sparkContext.uiWebUrl, "-> 20 秒後繼續,先別關這個 cell")
time.sleep(20)
""")

nb.md("""
### 跟著做:在 UI 裡一步步抓出傾斜(照順序點)

1. **Jobs 分頁** → 找到剛剛那個寫檔的 job,看它的 Duration,點進去看 DAG(有幾個 stage、哪個 stage 最久)。
2. **Stages 分頁** → 點進**最久的那個 stage**(通常是做 `groupBy` 聚合、shuffle read 那一個):
   - 看 **Event Timeline**:是不是**大多數 task 超短、只有一根超長**?那根長條就是處理 `'HOT'` 的 straggler。
   - 看 **Summary Metrics** 的 **Duration** 那列:比較 **Max vs Median**。
     `Max / Median` 若明顯 **> 2~3 倍**(這個資料通常會到好幾倍甚至更多)→ **確診傾斜**。
   - 看 **Shuffle Read Size/Records** 的 Max vs Median:那根 straggler 讀進來的資料量遠大於中位數。
   - 把最下面的 **Task 表**按 Duration 排序:第一名 task 的 Shuffle Read Records 應該接近 21 萬(全部的 `'HOT'`)。
   - 順便看那個 task 有沒有 **Spill (Memory/Disk)** 非 0——大 partition 常伴隨 spill。
3. **SQL 分頁** → 點這個查詢,確認有 **Exchange**(shuffle),join 是 `SortMergeJoin`(因為關了 broadcast)。
4. **Executors 分頁** → 看 **GC Time** 佔比;處理 21 萬列的那段期間 GC 可能明顯升高(記憶體壓力)。

> 這一整套「Jobs → Stages(Timeline + Summary + Task 表)→ SQL → Executors」的動線,
> 就是你以後面對任何「為什麼這麼慢」時的**標準排障路徑**。多練幾次變成肌肉記憶。
""")

nb.code("""
# 對比:把 AQE 的 skew join 打開,再跑一次,感受差異
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))  # 恢復 10MB 門檻
print("已重新開啟 skewJoin 與 broadcast。")

skewed2 = (orders.join(cust, "cust_key")
                 .groupBy("cust_key")
                 .agg(F.sum("amount").alias("total"), F.count("*").alias("cnt")))
skewed2.write.mode("overwrite").parquet("/tmp/skew_result_aqe")

print("再去看 SQL 分頁最新這筆查詢:計畫裡可能出現 AQEShuffleRead / 被 coalesce 或拆分的痕跡。")
print("Stages 分頁裡,原本那根 straggler 可能被 AQE 拆成多個較均勻的 task。")
print("UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("九、排障判讀清單(症狀 → 原因 → 去哪確認)")

nb.md("""
## 📌 UI 判讀速查表(貼在手邊)

| 你看到的症狀 | 可能原因 | 去哪個分頁 / 看什麼 |
|--------------|----------|---------------------|
| 某 stage 裡一根 task 特別長,其他都很短 | **資料傾斜**(熱點 key) | Stages → Event Timeline;Task 表按 Duration 排序 |
| `Max Duration / Median` > 2~3 倍 | 任務分佈不均(多半是傾斜) | Stages → Summary Metrics 的 Duration 分位數 |
| 某 task 的 Shuffle Read 遠大於中位數 | 熱點 key 全湧向該 task | Stages → Task 表 / Summary Metrics 的 Shuffle Read |
| Task 表出現 Spill (Memory/Disk) 非 0 | partition 太大 / 記憶體不足 → 溢寫磁碟 | Stages → Task 表的 Spill 欄 |
| GC Time 佔 task time 比例高(>10~15%) | 記憶體壓力大(物件多 / partition 太肥 / cache 太多) | Executors → Task Time (GC Time) |
| 查詢很慢,計畫裡一堆 Exchange | shuffle 過多 | SQL 分頁 → 數 Exchange 節點 |
| 大表 join 小表卻是 SortMergeJoin | 小表沒被 broadcast → 多一次 shuffle | SQL 分頁 → join 節點型態(第 12 課修) |
| scan 讀了成千上萬個檔 | small files problem | SQL 分頁 → Scan 節點的 number of files read |
| 「我設的參數好像沒用」 | 參數沒生效 / 打錯 / 被覆蓋 | **Environment 分頁**(唯一真相) |
| cache 了卻沒變快 | 只快取了一部分 / 沒真正物化 | Storage → Fraction Cached;SQL 看有無 InMemoryTableScan |
| 一堆 task 的 Locality 是 ANY | 資料在地性差,在等網路搬資料 | Stages → Task 表的 Locality Level |
""")

nb.divider("十、踩坑與面試點")

nb.md("""
## ⚠️ 常見踩坑

> ⚠️ **UI 只在 app 活著時存在**。程式跑完 / `spark.stop()` 之後,4040 就消失,那些 job 記錄也不見了。
> 想事後回看,必須事先開 **event log** 並用 **History Server**(18080)。別等出事了才後悔沒開 log。

> ⚠️ **多 session 搶 port**。同時跑多個 app 時 port 會遞增(4040→4041→4042…)。
> 你「以為在看的 UI」很可能是別的 app 的。**永遠以程式印出的 `spark.sparkContext.uiWebUrl` 為準**。

> ⚠️ **把 median 當平均、只看平均值**。傾斜時大部分 task 很快、少數超慢,平均被稀釋得「看起來還好」,
> 但真正決定 wall-clock 的是那根 **Max**。判斷傾斜請看 **Max/Median 比值**,不要只看平均或總時間。

> ⚠️ **cache 是 lazy 的**。只呼叫 `.cache()` 不會有任何事發生,要**觸發一次 action** 才真的存進 Storage 分頁。
> 看到 Storage 分頁空的別急著說「cache 壞了」——你可能還沒物化它。

> ⚠️ **AQE 會「幫你藏起」傾斜**。開著 skewJoin 時 UI 可能看不到明顯 straggler(因為被自動修了)。
> 學習觀察傾斜時可暫時關掉;但正式環境請把 AQE 開著(它是好朋友,第 13 課深入)。
""")

nb.md("""
## 🎯 面試會問

**Q1:你怎麼從 Spark UI 判斷有資料傾斜?**
> 進該 job 最久的 stage,看兩個地方:(1) **Event Timeline** 是否「大多數 task 很短、少數特別長」;
> (2) **Summary Metrics** 裡 **Duration / Shuffle Read 的 Max 對 Median 比值**是否 > 2~3 倍。
> 再到 Task 表按 Duration 排序,確認最慢的 task 是不是讀進了遠超中位數的資料量(熱點 key)。
> 關鍵是**看分位數而不是平均**,因為平均會被大量快 task 稀釋、掩蓋掉那根決定總時間的 straggler。

**Q2:Executors 分頁的 GC Time 太高代表什麼?**
> 代表 **JVM 花太多時間做垃圾回收 = 記憶體壓力大**。常見成因:
> (a) **單一 partition 太大**(常常又是傾斜),塞不下就一直 GC、甚至 spill;
> (b) **產生太多短命物件**(例如複雜 UDF、大量字串運算);
> (c) **cache / 廣播的資料太多**,擠壓了執行記憶體。
> GC 佔 task time 比例(經驗值 >10~15%)偏高時,要往「減少每個 task 的資料量」方向處理:
> 提高 partition 數、修傾斜(salting / AQE)、少 cache 不必要的欄、或加記憶體。

**Q3:一個 action 一定只對應一個 job 嗎?stage 怎麼切?**
> 一個 action 觸發一個 job(某些像 `read` 帶推斷 schema 的動作會多觸發);job 內部**以 shuffle(Exchange)為界**切成多個 stage,
> 每個 stage 的 task 數 = 該階段的 partition 數。這在 UI 的 Jobs → DAG 和 Stages 分頁都看得到。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:量化傾斜(用分位數)**

用 `../data/skewed_orders.csv` 做 `groupBy("cust_key").agg(F.sum("amount"))`,觸發 action(例如 `write.parquet` 或 `count`)。
到 Spark UI 的 **Stages 分頁**,找到做聚合的那個 stage,填出下表(從 Summary Metrics 讀):

| 指標 | Median | Max | Max/Median |
|------|--------|-----|-----------|
| Duration |   |   |   |
| Shuffle Read Records |   |   |   |

然後回答:這個比值告訴你什麼?哪一個 task 是 straggler、它處理了大約幾列?
""", starter="""orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
# 你的查詢 + 觸發 action;再去 UI 的 Stages 分頁讀 Summary Metrics
""")

nb.note("把你在 Stages 分頁讀到的 Max/Median 比值、以及你怎麼「一眼」認出傾斜的方法,用自己的話寫下來。")

nb.exercise("""
**練習 2:確認 cache 有沒有生效(Storage + SQL 兩頁對照)**

1. 對 `customers.csv` 讀進來後 `.cache()`,再 `.count()` 一次物化它。
2. 去 **Storage 分頁**:記下它的 **Storage Level**、**Fraction Cached**、**Size in Memory**。
3. 再對這個 cached DataFrame 跑一次 `groupBy("segment").count().show()`,去 **SQL 分頁**看它的 scan 節點——
   是不是變成了 **InMemoryTableScan**(而不是 Scan csv)?這代表什麼?
4. 最後 `.unpersist()`,回 Storage 分頁確認那筆消失了。
""", starter="""cust = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")
# 你的作答:cache -> count -> 看 Storage -> 再查一次看 SQL -> unpersist
""")

nb.note("寫下:cache 生效在 UI 上有哪兩個證據(Storage 分頁 + SQL 分頁各一)?")

nb.exercise("""
**練習 3:確認參數真的生效(Environment 分頁)**

把 `spark.sql.shuffle.partitions` 用 `spark.conf.set(...)` 改成一個好認的值(例如 `13`),
跑一個會 shuffle 的查詢(如 `groupBy`)。到 **Environment 分頁**確認這個值,再到剛跑的 **Stages 分頁**確認
shuffle 後的 stage 是不是真的變成 **13 個 task**。兩邊對上了,才叫「參數真的生效」。
""", starter="""spark.conf.set("spark.sql.shuffle.partitions", "13")
# 你的作答:跑一個 groupBy 查詢並觸發 action,然後去 Environment 與 Stages 分頁對照
""")

nb.note("寫下你這次「以為設了 vs 實際生效」的檢查心得——這是排障最省時間的一步。")

nb.md("""
## 📋 本課小抄

| 分頁 | 一句話用途 | 排障時最該看的 |
|------|-----------|----------------|
| **Jobs** | 每個 action → 一個 job | 哪個 job 久;DAG 有幾個 stage |
| **Stages** | shuffle 切出的 stage(排障心臟) | Event Timeline(straggler)、Summary Metrics(Max/Median)、Task 表(spill/locality) |
| **SQL/DataFrame** | 查詢的實體計畫圖 | 數 Exchange、join 型態、AQE 有無生效、scan 檔案數 |
| **Storage** | cache 佔用 | Fraction Cached、Storage Level、Size in Memory |
| **Executors** | 資源總覽 | GC Time 佔比、各 executor 負載是否均勻、Failed Tasks |
| **Environment** | 生效的 config(唯一真相) | 你調的參數現在到底是多少 |

| 判讀技巧 | 重點 |
|----------|------|
| 判斷傾斜 | 看 **Max/Median** 比值(>2~3 倍警覺),**不要看平均** |
| straggler | Event Timeline「一根獨秀」;Task 表按 Duration 排序找第一名 |
| 記憶體壓力 | Executors 的 **GC Time 佔比** 高(>10~15%);Task 表出現 **Spill** |
| shuffle 多不多 | SQL 分頁數 **Exchange**;Executors 的 Shuffle Read/Write |
| 開 UI | `spark.sparkContext.uiWebUrl`;多 app port 遞增 4040→4041→… |
| 事後回看 | 開 **event log** + **History Server(18080)**;live UI(4040)會隨 app 消失 |
| 確認參數 | **Environment 分頁** + `spark.conf.get(...)` 互相印證 |

## 📖 延伸閱讀
- Spark Web UI 官方指南:https://spark.apache.org/docs/latest/web-ui.html
- Monitoring and Instrumentation(含 History Server、REST API):https://spark.apache.org/docs/latest/monitoring.html
- 下一課:`11_partitioning_shuffle` —— 既然會看 shuffle 了,接著學怎麼**減少**它(partition、coalesce、repartition 的取捨)。
""")

nb.save("../notebooks/10_spark_ui_deep_dive.ipynb")
