from nbhelper import NB

nb = NB(title="第 02 課:Spark 執行架構與運算模型")

nb.md("""
# 第 02 課:Spark 執行架構與運算模型 🏗️

上一課我們建立了「資料被切片、分散平行處理」的心智模型。這一課要把**引擎內部**攤開來看:
一段 PySpark 程式送出去之後,到底是**誰**在做事、**怎麼**被拆解成可平行的工作單位。

精通 Spark 的人腦中都有一張圖:**Driver / Executor / Cluster Manager 怎麼分工**、
**一個 action 如何變成 Job → Stage → Task**、**為什麼 transformation 都不會馬上跑**。
搞懂這一課,你之後看 Spark UI 才不會像在看天書。
""")

nb.md("""
## 學習目標
- 說得出 **Driver / Executor / Cluster Manager** 各自的角色與溝通方式。
- 理解 **Job → Stage → Task** 的關係:action 觸發 job、shuffle 切 stage、partition 決定 task 數。
- 親手證明 **lazy evaluation**:transformation 只建 DAG,action 才真的算。
- 分辨 **transformation vs action**,並記住常見分類。
- 理解 **DAG 與 lineage** 如何支撐容錯(遺失 partition 靠 lineage 重算)。
- 會用 `df.explain()` 對照 Spark UI 的 DAG 視覺化。
""")

nb.md("""
## 先修 / 前置
- 已完成 **第 00 課**(環境、SparkSession、Spark UI 位置)。
- 已完成 **第 01 課**(partition、shuffle、narrow vs wide、Exchange = shuffle)。
- 本課用 `../data/transactions.csv`(20 萬列)做一個含 shuffle 的實際查詢。
- 全程用本機 `local[*]`,但觀念與真實叢集完全一致。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("SparkNotes-第02課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")   # shuffle 後的 partition 數 → 決定該 stage 的 task 數
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、Driver / Executor / Cluster Manager 的分工")

nb.md("""
## 1. 三個主角

Spark 應用程式跑起來時,有三種角色在合作:

```
                    ┌─────────────────────────────────────────┐
                    │            你的機器 / gateway              │
                    │   ┌───────────────────────────────────┐   │
                    │   │  Driver（駕駛）                     │   │
                    │   │  - 執行 main()、持有 SparkSession    │   │
                    │   │  - Catalyst 建立 & 優化執行計畫       │   │
                    │   │  - 把 job 切成 stage / task 並排程    │   │
                    │   │  - 收集 action 的結果、跑 Spark UI    │   │
                    │   └───────────────┬───────────────────┘   │
                    └───────────────────┼───────────────────────┘
                                        │ 1) 向 Cluster Manager 要資源
                                        ▼
                    ┌───────────────────────────────────────────┐
                    │  Cluster Manager（資源管理者）               │
                    │  Standalone / YARN / Kubernetes / local     │
                    │  - 分配 executor（多少台、多少 core、多少記憶體）│
                    └───────────────────┬───────────────────────┘
                                        │ 2) 啟動 executor 行程
                    ┌───────────────────┼───────────────────────┐
                    ▼                   ▼                        ▼
          ┌──────────────┐   ┌──────────────┐        ┌──────────────┐
          │ Executor 1   │   │ Executor 2   │  ...   │ Executor N   │
          │ (JVM 行程)    │   │ (JVM 行程)    │        │ (JVM 行程)    │
          │ - 跑 task     │   │ - 跑 task     │        │ - 跑 task     │
          │ - 存 cache    │   │ - 存 cache    │        │ - 存 cache    │
          │ - 回報進度/結果│   │              │        │              │
          └──────────────┘   └──────────────┘        └──────────────┘
                    ▲ 3) task 執行結果 / 心跳回報給 Driver
                    └───────────────────────────────────────────
```

### Driver 做什麼(大腦)
- 執行你的 `main()`,持有唯一的 `SparkSession`。
- 用 **Catalyst** 把 DataFrame 運算編譯成**邏輯計畫 → 優化 → 物理計畫**。
- 把每個 job **切成 stage、再切成 task**,交給排程器分派。
- **收集** action 的結果(例如 `collect()`、`count()` 的回傳值)。
- 提供 **Spark UI**(預設 4040 埠)。

> Driver 是**單點**。Driver 掛了,整個 application 就結束。所以 Driver 的記憶體與穩定性很關鍵(等一下的 `collect()` 踩坑就在這)。

### Executor 做什麼(手腳)
- 是獨立的 **JVM 行程**,實際**執行 task**(對某個 partition 做運算)。
- 用自己的記憶體**存 cache / 存 shuffle 中間資料**。
- 定期把**進度與心跳**回報給 Driver。
- 一個 executor 有多個 **core(slot)**,一個 core 同時跑一個 task。

### Cluster Manager 做什麼(資源調度)
- 決定**給這個 application 幾個 executor、每個多少資源**。
- 負責啟動 / 監控 / 回收 executor 行程。
- Driver 只跟它「要資源」,不管底層是哪一種。
""")

nb.code("""
# 在 local 模式下,Driver 與 Executor 其實在同一個 JVM;但 API 一樣看得到「資源」資訊
sc = spark.sparkContext
print("Master:", sc.master)                      # local[*] → 本機所有核心模擬 executor slot
print("應用程式 ID:", sc.applicationId)
print("預設平行度(≈ 可用 core 數):", sc.defaultParallelism)
print("Driver 端 Python 版本:", sc.pythonVer)
""")

nb.md("""
### 上面的輸出代表什麼
- `master = local[*]`:代表沒有真的 Cluster Manager,Driver 與 Executor 擠在**同一個 JVM**,用本機所有核心當作 slot。
- `defaultParallelism`:約等於可用 core 數,是很多運算「預設要切幾片」的依據。
- 換到真實叢集,只是把 `master` 改成 `yarn` / `k8s://...` / `spark://host:7077`,**上面那張分工圖完全不變** —— 這就是為什麼本機學到的東西可以直接搬到 production。
""")

nb.md("""
## 2. Cluster Manager 種類(觀念,本課用 local)

| 種類 | 說明 | 典型場景 |
|------|------|----------|
| **local[*]** | 單機、同一 JVM 模擬,不需叢集 | 學習、開發、單元測試(本課程用這個) |
| **Standalone** | Spark 內建的簡易叢集管理器 | 小型自建叢集、實驗環境 |
| **YARN** | Hadoop 生態的資源管理器 | 傳統 Hadoop 叢集、地端資料平台 |
| **Kubernetes** | 以容器方式跑 executor(Spark 3.1+ 正式支援) | 雲原生、彈性擴縮、現代部署首選 |
| **Mesos** | 已淘汰(deprecated) | 不建議新專案採用 |

> ℹ️ 部署模式(client vs cluster)、資源計算公式、K8s/YARN 細節會在**第 5 階段(22–23 課)**深入。
> 這裡你只要記住:**不論哪一種 Cluster Manager,Driver/Executor 的分工都一樣。**
""")

nb.divider("二、Lazy Evaluation:transformation 不會馬上跑")

nb.md("""
## 3. 惰性求值(Lazy Evaluation)

Spark 的核心設計:**transformation 只是「記下你想做什麼」,建立一張 DAG,並不會真的計算**。
直到你呼叫一個 **action**,Spark 才會把整條 DAG 送去執行。

**為什麼要 lazy?** 因為這樣 Catalyst 才能**看到整條 pipeline**再一次優化:
合併 filter、只讀需要的欄、把運算重排、砍掉沒用到的分支……。如果每個步驟都馬上執行,就沒有全局優化的機會。

下面我們用「時間」來證明它:定義一長串 transformation **幾乎瞬間完成**(因為沒真的算),
一加上 action 才會花時間。
""")

nb.code("""
import time

df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

# --- 只定義 transformation:select / filter / withColumn / groupBy 都是 lazy ---
t0 = time.time()
pipeline = (df
            .filter(F.col("amount") > 100)
            .withColumn("amt_with_tax", F.col("amount") * 1.05)
            .groupBy("category")
            .agg(F.avg("amt_with_tax").alias("avg_amt"),
                 F.count("*").alias("n")))
t1 = time.time()
print(f"定義一整串 transformation 花了:{t1 - t0:.4f} 秒  ← 幾乎是 0,因為根本還沒算")
print("pipeline 的型別:", type(pipeline).__name__, "(只是一個描述,不是結果)")
""")

nb.code("""
# --- 加上 action 才真的觸發計算 ---
t2 = time.time()
result = pipeline.collect()          # collect() 是 action → 現在整條 DAG 才被執行
t3 = time.time()
print(f"呼叫 action(collect)花了:{t3 - t2:.4f} 秒  ← 這才是真的在算")
for row in result:
    print(f"  {row['category']:<12} avg={row['avg_amt']:.2f}  n={row['n']}")
""")

nb.md("""
### 看懂上面的輸出
- 定義 transformation 的時間 ≈ 0:因為 Spark 只是在 Driver 端**累積 DAG**,沒有動到任何資料。
- 呼叫 action 的時間明顯 > 0:此刻 Driver 才把計畫切成 stage/task 送到 executor 執行。
- 這就是「**寫了一堆卻沒動靜,一 `show()`/`count()` 才開始跑**」的原因。排障時要意識到:**慢的是 action,不是你寫 transformation 那幾行。**
""")

nb.divider("三、Transformation vs Action 分類表")

nb.md("""
## 4. Transformation vs Action

判斷準則:
- **Transformation**:回傳**另一個 DataFrame/RDD**,是 lazy 的,不觸發計算。又分:
  - **Narrow**(無 shuffle):`select`、`filter`…
  - **Wide**(有 shuffle,會切 stage):`groupBy`、`join`…
- **Action**:回傳**非 DataFrame 的結果**(數字、list、寫檔的副作用),會**觸發整條 DAG 執行**。

| Transformation(lazy,回傳 DataFrame) | Action(eager,觸發 job) |
|------|------|
| `select` / `selectExpr` | `show(n)` |
| `filter` / `where` | `count()` |
| `withColumn` / `withColumnRenamed` | `collect()` |
| `drop` | `take(n)` / `head(n)` / `first()` |
| `distinct`(wide) | `foreach` / `foreachPartition` |
| `groupBy` + `agg`(wide) | `reduce`(RDD) |
| `join`(wide) | `toPandas()` |
| `orderBy` / `sort`(wide) | `write.save(...)`(寫檔) |
| `repartition`(wide) / `coalesce` | `save` / `saveAsTable` |
| `union` / `unionByName` | `describe().show()`(內含 action) |
| `sample` | `foreachBatch`(streaming) |
| `limit` | `isEmpty()` |
| `withColumns`(多欄) | `printSchema()` ← 例外:讀 schema 不需掃資料 |

> ⚠️ 小陷阱:`printSchema()` / `explain()` 看起來像 action,但它們只用**已知的 schema/計畫**,**不掃資料、不觸發 job**。真正觸發 job 的是要「拿到資料」的操作。
""")

nb.code("""
# 觀察哪些觸發 job:去 Spark UI 的 Jobs 分頁,數 job 數量在每個 action 後如何增加
df2 = spark.range(0, 100_000).withColumn("m", F.col("id") % 7)

df2.printSchema()             # 不觸發 job(只印 schema)
transformed = df2.filter("m = 0").select("id")   # 全是 transformation → 不觸發 job

print(">>> 上面到目前為止,Jobs 分頁應該還沒有新增 job")
print("count() 結果:", transformed.count())      # ← 這一行才觸發 1 個 job
print(">>> 去 UI 看:剛剛才多出 job。再回來執行下一個 cell")
""")

nb.divider("四、Job → Stage → Task:一個 action 被拆成什麼")

nb.md("""
## 5. Job / Stage / Task 的關係

一個 action 觸發後,Spark 這樣拆解:

```
一個 action
   └── 觸發 1 個 Job（有時多個,見下方面試點）
         └── Job 被「shuffle 邊界」切成多個 Stage
               │  （每遇到一個 wide transformation = 一次 shuffle = 一個新 stage）
               └── 每個 Stage 依 partition 數切成多個 Task
                     （task 數 = 該 stage 的 partition 數;task 是最小執行單位,一個 core 跑一個 task）
```

三句話記牢:
1. **Action 觸發 Job**。
2. **Shuffle(wide transformation)切 Stage**。→ n 個 shuffle ⇒ n+1 個 stage。
3. **Partition 數決定 Task 數**。→ 讀檔階段的 task 數 ≈ 輸入分片數;shuffle 後階段的 task 數 = `spark.sql.shuffle.partitions`。
""")

nb.code("""
# 跑一個「含 shuffle」的查詢:讀 CSV → groupBy(shuffle)→ orderBy(又一次 shuffle)
# 這會產生多個 stage,正好拿去 UI 對照

query = (spark.read.option("header", True).option("inferSchema", True)
         .csv("../data/transactions.csv")
         .groupBy("category")                       # wide → shuffle #1(切 stage)
         .agg(F.sum("amount").alias("total"),
              F.count("*").alias("n"))
         .orderBy(F.col("total").desc()))           # wide → shuffle #2(再切 stage)

query.show()
print("這個查詢被觸發後,去 UI 的 Jobs / Stages 分頁對照:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
### 帶你去 Spark UI 對照(重要習慣)

跑完上面那個 cell,打開 **http://localhost:4040**(或上面印出的網址):

1. **Jobs 分頁**:`show()` 觸發了 job。點進去。
2. **Stages 分頁 / job 的 DAG 圖**:你會看到多個 stage,中間用 **`Exchange`(shuffle)** 連接。
   - Stage 0:讀 CSV + 部分聚合(map 端 partial aggregation)。
   - Stage 1:shuffle 後完成聚合(task 數 = `spark.sql.shuffle.partitions` = 8)。
   - Stage 2:為了 `orderBy` 再做一次 shuffle 排序。
   - (開了 AQE 時,stage 編號與數量可能因合併/優化而略有出入,這很正常。)
3. **點任一 stage**:看到它被切成很多 **task**,每個 task 處理一個 partition,有各自的耗時、讀寫量。

> 💡 對照口訣:**Jobs 數 ← 你按了幾個 action;Stages 數 ← 有幾個 shuffle 邊界;Tasks 數 ← partition 數。**
""")

nb.code("""
# 用程式「看見」task 數:shuffle 後的 partition 數 = 該 stage 的 task 數
grouped = (spark.read.option("header", True).option("inferSchema", True)
           .csv("../data/transactions.csv")
           .groupBy("category").count())

print("讀進來的原始 partition 數(≈ 讀檔階段 task 數):",
      spark.read.option("header", True).option("inferSchema", True)
           .csv("../data/transactions.csv").rdd.getNumPartitions())
print("groupBy 之後的 partition 數(= 聚合 stage 的 task 數):",
      grouped.rdd.getNumPartitions(), " ← 對應 spark.sql.shuffle.partitions=8")
""")

nb.divider("五、DAG、Lineage 與容錯")

nb.md("""
## 6. DAG 與 Lineage:容錯怎麼來的

Spark 把整條運算記成一張 **DAG(有向無環圖)**;這張圖同時也是 **lineage(血緣)** ——
「每個 partition 是**從哪些上游 partition、用什麼運算**算出來的」的完整紀錄。

**容錯機制**:如果某個 executor 掛掉、某個 partition 的資料遺失,Driver **不需要重跑整個 job**,
只要順著 lineage,**把那個遺失的 partition 重算一次**即可(narrow 依賴只要重算對應的少數上游;
wide 依賴才可能要重讀 shuffle 資料)。這就是「彈性(Resilient)」的來源。

- 對照:傳統 MapReduce 靠「每步落地到 HDFS」來容錯 → 慢;Spark 靠 **lineage 重算 + 記憶體** → 快。
- 這也解釋了為什麼 **cache/persist 之後仍建議保留 lineage**(第 15 課):快取遺失時還能靠 lineage 重建。
""")

nb.code("""
# lineage 就藏在 explain() 裡:由下往上讀,就是「這個結果是怎麼一步步算出來的」
lineage_demo = (spark.range(0, 1000)
                .filter("id % 2 = 0")            # narrow
                .withColumn("sq", F.col("id") * F.col("id"))  # narrow
                .groupBy(F.col("id") % 5).count())            # wide(shuffle → 切 stage)

print("=== explain():計畫由下往上讀,就是 lineage;找 'Exchange' 就是 stage 邊界 ===")
lineage_demo.explain()
""")

nb.md("""
### 用 explain() 對照 UI 的 DAG 圖
- `explain()` 印出的**物理計畫**,和 Spark UI **SQL/DataFrame 分頁**畫出來的 DAG 圖是**同一件事的兩種呈現**。
- 計畫裡由下往上:`Scan/Range`(讀資料)→ `Filter`/`Project`(narrow)→ **`Exchange`**(shuffle,= 圖上兩個 stage 之間的連線)→ `HashAggregate`(聚合)。
- 建議習慣:**先 `explain()` 心裡有底,再打開 UI 的 SQL 圖對照**,兩邊互相印證,很快就能「看計畫就知道會切幾個 stage、有幾次 shuffle」。
""")

nb.code("""
# explain 的進階模式:'formatted' 更清楚地分節列出每個運算子(第 06 課會深入 Catalyst)
lineage_demo.explain("formatted")
""")

nb.divider("六、踩坑與面試點")

nb.md("""
## 7. 踩坑:collect() 造成 Driver OOM

還記得嗎:**action 的結果會回到 Driver**。`collect()` 會把**所有 partition 的資料**全部拉回 Driver 的記憶體。
資料一大,Driver 直接 **OutOfMemoryError**,整個 application 陪葬(因為 Driver 是單點)。

> ⚠️ **不要對大 DataFrame 用 `collect()` / `toPandas()`**。
> - 只想看幾筆 → 用 `show(20)` 或 `take(20)`(只拉少量回來)。
> - 想算彙總 → 用 `agg` / `count` 這種「結果很小」的 action。
> - 真的要落地大量資料 → 用 `write`(由 executor **平行寫檔**,不經過 Driver)。
""")

nb.code("""
# 安全 vs 危險的對照(這裡資料不大所以都能跑,重點是理解「資料流去哪」)
big = spark.range(0, 5_000_000)

# ✅ 安全:show/take 只把少量結果帶回 Driver
big.show(5)
print("take(3):", big.take(3))

# ✅ 安全:聚合結果很小
print("count:", big.count())

# ⚠️ 危險示範(這裡量還撐得住,真實情境資料一大就會 Driver OOM):
# collected = big.collect()   # 把 500 萬列全部搬回 Driver —— 正式環境請避免!
print("big.collect() 會把全部資料拉回 Driver,大表時就是 OOM 主因,已註解不執行")
""")

nb.md("""
## 8. 踩坑:在 Driver 端迴圈觸發大量小 job

新手常寫這種 code:在 Python `for` 迴圈裡對每個值各跑一次查詢。
每一圈都是一個 **action → 一個 job**,結果送出**成百上千個小 job**,Driver 排程開銷爆炸、整體超慢。

> ⚠️ 這是**反模式**。Spark 擅長「**一次對整批資料**做運算」,不是「逐筆 / 逐值迴圈」。
> 解法:用 `groupBy` / `join` / `when` 等**向量化**的 DataFrame 運算,一個 job 搞定。
""")

nb.code("""
import time
df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
cats = [r["category"] for r in df.select("category").distinct().collect()]

# ❌ 反模式:對每個 category 各跑一次 count() → 每次都是一個 job
t0 = time.time()
bad = {}
for c in cats:
    bad[c] = df.filter(F.col("category") == c).count()   # 迴圈裡每圈一個 action = 一個 job
t1 = time.time()
print(f"反模式(每類一個 job,共 {len(cats)} 個 job)耗時:{t1 - t0:.3f} 秒")

# ✅ 正解:一個 groupBy 一次算完 → 一個 job
t2 = time.time()
good = {r["category"]: r["cnt"]
        for r in df.groupBy("category").agg(F.count("*").alias("cnt")).collect()}
t3 = time.time()
print(f"正解(單一 groupBy,一個 job)耗時:{t3 - t2:.3f} 秒  ← 通常快很多")
print("兩者結果一致嗎?", bad == good)
""")

nb.md("""
## 9. 面試常問

> **Q1:一個 action 一定只觸發一個 job 嗎?**
> 不一定。**通常一個 action → 一個 job**,但有例外:
> - `show()` 若第一批 partition 湊不滿要顯示的筆數,可能**再啟動一個 job**多讀一些。
> - 讀 CSV 且 `inferSchema=True` 時,**推斷 schema 本身會先跑一個 job**掃描資料(所以還沒動手就多了 job)。
> - 有些操作(如某些 `pivot`、`Word2Vec` 訓練)內部會跑多個 job。
> 所以正確講法是:**action 觸發「至少一個」job。**

> **Q2:`count()` 和 `show()` 為什麼表現不同?**
> - `count()`:要算**全部**筆數 → 必須掃過**所有** partition → 讀全表。
> - `show(20)`:只要**前 20 筆** → Spark 有 **limit 下推**,通常只讀少數 partition 就停(可能只跑一小部分 task)。
> 所以在大表上 `show()` 常常比 `count()` 快得多 —— 因為它「淺嚐即止」。

> **Q3:Stage 是怎麼切出來的?**
> 依 **shuffle 邊界(wide dependency)** 切。每一次 shuffle 就是一個 stage 邊界;
> n 次 shuffle ⇒ n+1 個 stage。narrow transformation 會被**合併(pipeline)**進同一個 stage 連續執行。
""")

nb.code("""
# 驗證面試點 Q2:比較 count 與 show 各觸發什麼(去 UI Jobs 分頁看 task 數差異)
big = spark.range(0, 10_000_000)
print("=== 先看 show(5):應該只需少量 task(limit 下推) ===")
big.show(5)
print("=== 再看 count():要掃全部 partition,task 數 = 全部 partition 數 ===")
print("count =", big.count())
print("去 UI 對照這兩個 job 的 task 數量差異:", spark.sparkContext.uiWebUrl)
""")

nb.divider("練習")

nb.exercise("""
**練習 1:數 job、stage、task**

對 `../data/transactions.csv` 寫一個查詢:「依 `user_id` 分組算每人總消費 `sum(amount)`,取消費前 10 名」。
1. 用 `.explain()` 看它有幾個 `Exchange`?據此推算會切成幾個 stage。
2. 實際跑(用 `.show()`),到 Spark UI 對照:幾個 job?幾個 stage?每個 stage 幾個 task?
3. 想一想:`orderBy(...).limit(10)` 為什麼還是需要 shuffle?
""", starter="""df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
# 你的查詢:groupBy user_id → sum(amount) → orderBy desc → limit 10
# 記得先 .explain(),再 .show(),再去 UI 對照
""")

nb.exercise("""
**練習 2:證明 lazy evaluation**

自己設計一段「很長的 transformation 鏈」(至少 5 個步驟,包含 filter / withColumn / groupBy),
用 `time` 量測「只定義」與「加上 action」各花多久,並用一句話解釋差異。
""", starter="""import time
# t0 = time.time()  ... 只定義 transformation ... t1 = time.time()
# t2 = time.time()  ... 加上 .count() 或 .collect() ... t3 = time.time()
""")

nb.exercise("""
**練習 3:count vs show 的行為差異**

用 `spark.range(0, 20_000_000)`,分別跑 `count()` 與 `show(5)`,到 UI 觀察兩者的 job/task 數。
用你自己的話解釋:為什麼 `show()` 通常比 `count()` 少讀很多資料?
""", starter="big = spark.range(0, 20_000_000)\n# 你的觀察\n")

nb.note("把「Driver/Executor/Cluster Manager 分工」「action→job、shuffle→stage、partition→task」「collect 為何危險」用你自己的話寫下來。畫一張你自己版本的架構圖會記得更牢。")

nb.md("""
## 📋 本課小抄

| 概念 | 重點 |
|------|------|
| Driver | 建計畫、切 stage/task、排程、**收集結果**、跑 UI;**單點**,會 OOM |
| Executor | JVM 行程,**跑 task**、存 cache、回報 Driver;有多個 core(slot) |
| Cluster Manager | 分配 executor 資源;local/Standalone/YARN/K8s |
| Lazy evaluation | transformation 只建 DAG,**action 才觸發** |
| Job | 由 **action** 觸發(至少一個) |
| Stage | 由 **shuffle(wide)邊界** 切;n 次 shuffle → n+1 stage |
| Task | 最小執行單位;**task 數 = partition 數**;一 core 一 task |
| DAG / lineage | 記錄計算來源 → 遺失 partition 靠 **重算** 容錯 |
| 找 shuffle/stage | `explain()` 數 `Exchange`;UI SQL 分頁看 DAG 圖 |
| `collect()` | 全資料回 Driver → 大表 **OOM**;改用 `show`/`take`/`write` |
| `count` vs `show` | count 掃全表;show 有 limit 下推,只讀少量 |
| Driver 端迴圈 | 反模式(大量小 job)→ 改用 groupBy/join 向量化 |

## 📖 延伸閱讀
- Cluster Mode Overview:https://spark.apache.org/docs/latest/cluster-overview.html
- RDD Programming Guide(job/stage/task 觀念根源):https://spark.apache.org/docs/latest/rdd-programming-guide.html
- Web UI 說明:https://spark.apache.org/docs/latest/web-ui.html
- 下一課:`03_dataframe_basics` —— 把 DataFrame / Spark SQL 的核心操作練紮實。
""")

nb.save("../notebooks/02_spark_architecture.ipynb")
