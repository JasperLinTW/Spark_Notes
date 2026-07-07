from nbhelper import NB

nb = NB(title="第 14 課:記憶體管理與 OOM 排障")

nb.md("""
# 第 14 課:記憶體管理與 OOM 排障 🧠💥

`java.lang.OutOfMemoryError`、`Container killed by YARN`、`ExecutorLostFailure` ——
這些是 Spark 工程師最常在半夜被叫醒處理的錯誤。要治它們,不能靠「把 `spark.executor.memory` 調大」這種土法煉鋼,
而是要**看懂 Spark 的記憶體到底分成哪幾塊、誰在搶、OOM 發生在 driver 還是 executor**。

這一課我們把 Spark 4.x 的**統一記憶體模型(Unified Memory Management)**拆開來看,
系統性整理 OOM 的成因與對策,並教你用 Spark UI 的 Executors 分頁「看見」記憶體與 GC。
""")

nb.md("""
## 學習目標
- 畫得出 executor 記憶體的分區圖:**reserved / user memory / unified region(execution + storage)**。
- 說清楚 **execution memory** 與 **storage memory** 的用途,以及兩者如何**動態借用與驅逐(eviction)**。
- 分辨 **on-heap vs off-heap**,理解 `spark.executor.memory` 與 `spark.executor.memoryOverhead` 各管什麼(PySpark 尤其吃 overhead)。
- 系統性辨認 **7 大 OOM 成因**的症狀與對策。
- 分辨 OOM 發生在 **driver 還是 executor**,並知道怎麼判斷。
- 用 Spark UI 的 **Executors 分頁**觀察記憶體用量與 **GC 時間**。
""")

nb.md("""
## 先修 / 前置
- 第 01 課(partition / shuffle / narrow vs wide)、第 02 課(Driver / Executor 架構)。
- 建議搭配第 10 課(讀 Spark UI)一起看。
- 本課大量引導你去 **Spark UI(http://localhost:4040)** 的 Executors 分頁對照觀察。
- 資料:`../data/transactions.csv`、`../data/skewed_orders.csv`。

> ℹ️ 單機 `local[*]` 下 driver 與 executor 在**同一個 JVM**,所以本課多數記憶體參數是「觀念示範」,
> 數字規模比真實叢集小很多。凡是「真實叢集才看得到」的行為,我都會明確標註。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第14課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    # 本課會讀取這些記憶體參數當作教學(單機下數字偏小,觀念為主)
    .config("spark.memory.fraction", "0.6")
    .config("spark.memory.storageFraction", "0.5")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、統一記憶體模型:executor 的記憶體切成哪幾塊")

nb.md("""
## 1. Executor JVM heap 的分區圖

當你設定 `spark.executor.memory = 4g`,這 4GB 的 **JVM heap** 並不是全部拿來放你的資料。
Spark 4.x 用 **Unified Memory Manager** 把它切成幾塊:

```
┌────────────────────────────────────────────────────────────────┐
│  Executor JVM Heap  (= spark.executor.memory,例如 4GB)         │
│                                                                  │
│  ┌──────────────┐                                                │
│  │ Reserved      │  固定保留 300MB(RESERVED_SYSTEM_MEMORY)     │
│  │ Memory 300MB  │  給 Spark 內部物件,使用者碰不到              │
│  └──────────────┘                                                │
│  ┌────────────────────────────────────────────────────────┐    │
│  │ Unified Region  = (heap - 300MB) × spark.memory.fraction │    │
│  │                    (預設 fraction = 0.6)                 │    │
│  │  ┌──────────────────────┬──────────────────────────┐    │    │
│  │  │ Storage Memory        │ Execution Memory          │   │    │
│  │  │ (cache / broadcast)   │ (shuffle/sort/agg/join)   │   │    │
│  │  │  ← 兩者共用這塊,可互相借用/驅逐 →             │      │    │
│  │  │  storageFraction=0.5 只是「storage 的保底線」    │      │    │
│  │  └──────────────────────┴──────────────────────────┘    │    │
│  └────────────────────────────────────────────────────────┘    │
│  ┌────────────────────────────────────────────────────────┐    │
│  │ User Memory  = (heap - 300MB) × (1 - memory.fraction)    │    │
│  │  你的 UDF 物件、自建資料結構、RDD 轉換中的中間物件      │      │
│  └────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

三個關鍵旋鈕:
- **`spark.memory.fraction`(預設 0.6)**:unified region 佔「heap − 300MB」的比例。剩下的 0.4 是 **user memory**。
- **`spark.memory.storageFraction`(預設 0.5)**:unified region 內,storage 的**保底比例**(不是上限!)。
- **Reserved 300MB**:寫死的保留區,所以你的 executor 記憶體**不能設太小**(小於約 450MB 會直接報錯)。
""")

nb.code("""
# 讀出目前 session 的記憶體相關設定,對照上面的圖
def show_conf(key, default="(未設定, 用引擎預設)"):
    print(f"{key:38s} = {spark.conf.get(key, default)}")

for k in ["spark.executor.memory",
          "spark.driver.memory",
          "spark.memory.fraction",
          "spark.memory.storageFraction",
          "spark.memory.offHeap.enabled",
          "spark.memory.offHeap.size"]:
    show_conf(k)

# 手算 unified region 大小(以 4GB heap 為例),幫你把公式記起來
heap_mb = 4096
reserved = 300
usable = heap_mb - reserved
unified = usable * 0.6
print()
print(f"假設 heap = {heap_mb}MB")
print(f"  reserved         = {reserved}MB")
print(f"  unified region   = (｛heap｝-300) × 0.6 = {unified:.0f}MB  ← execution+storage 共用")
print(f"    storage 保底線 = unified × 0.5      = {unified*0.5:.0f}MB")
print(f"  user memory      = (｛heap｝-300) × 0.4 = {usable*0.4:.0f}MB")
""")

nb.md("""
## 2. Execution memory vs Storage memory:誰用什麼

| | Execution Memory | Storage Memory |
|---|---|---|
| **用途** | shuffle、sort、aggregate、join(build hash table)的中間緩衝 | `cache()`/`persist()` 的資料塊、broadcast 變數 |
| **生命週期** | 短命,task 執行中用完就還 | 長命,想留多久留多久(直到 unpersist / 被驅逐) |
| **被搶時** | **不可被驅逐**(spill 到磁碟,但不會被強制吐出) | **可被驅逐**(evict 掉 cache 塊,大不了重算或讀 disk 副本) |

這是理解「借用」的關鍵:**execution 比 storage 強勢。**
""")

nb.md("""
## 3. 動態借用與驅逐(borrowing & eviction)—— 統一記憶體的精髓

早期 Spark(1.x)是**靜態切分**:execution 和 storage 各佔固定一塊,一邊不夠、另一邊閒著也不能借,浪費。
Spark 1.6 後改成 **Unified**:兩者共用 unified region,規則是:

1. **storage 可以借 execution 的閒置空間**,反之亦然。
2. 當 **execution 需要記憶體、但空間被 storage 借走了** → Spark 會**驅逐(evict)** storage 借去的部分,
   把 cache 塊吐出(若是 `MEMORY_AND_DISK` 就落磁碟,否則丟掉重算)。→ **execution 永遠可以搶回自己該有的。**
3. 反過來,當 **storage 需要空間、但被 execution 借走** → storage **不能驅逐 execution**,只能等它自己用完釋放。
   (因為 execution 的中間資料若被搶走,整個 task 就失敗了。)
4. `storageFraction`(0.5)是 storage 的**保底**:低於這條線的 storage 不會被 execution 搶走。

> 💡 一句話:**execution 是老大,storage 是房客。房客可以借空房,但老大要用時房客得搬走。**

這解釋了一個常見現象:「我 cache 了一張表,跑了個大 join 之後,去 UI 一看 cache 竟然只剩一部分」——
就是 execution 把 storage 借去的空間**驅逐**回來了。
""")

nb.code("""
# 示範:cache 一份資料佔用 storage memory,再去 UI 的 Storage 分頁看它
# (真正的驅逐要在資料量逼近記憶體上限時才看得到,單機小資料多半塞得下)
df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
df.cache()
print("cache 後觸發物化:", df.count(), "筆")
print("去 UI 的 Storage 分頁,你會看到這個 RDD 的 'Size in Memory'、'Fraction Cached'")
print("UI:", spark.sparkContext.uiWebUrl)
# 用完先放掉,避免佔著 storage memory 影響後面示範
df.unpersist()
""")

nb.divider("二、on-heap vs off-heap、executor.memory vs memoryOverhead")

nb.md("""
## 4. on-heap vs off-heap

前面畫的圖都是 **on-heap**(JVM 堆內,受 GC 管理)。Spark 的 Tungsten 引擎也能用 **off-heap**:

- **on-heap**:物件在 JVM heap 上,由 **GC** 回收。好處是簡單;壞處是**大量資料時 GC 壓力大、暫停時間長**。
- **off-heap**:Spark 用 `sun.misc.Unsafe` 直接管理 JVM 堆外的原生記憶體,**不受 GC 管**。
  好處是減少 GC、記憶體佈局更緊湊;壞處是要另外規劃大小,且**不算在 `spark.executor.memory` 裡**。

開啟方式:
```
spark.memory.offHeap.enabled = true
spark.memory.offHeap.size    = 2g   # 這塊要「額外」規劃,不在 executor.memory 內
```
啟用後,execution/storage 可以用 on-heap + off-heap 兩塊合計的空間。

> 一般教學/中小資料**不需要**動 off-heap。當你發現 **GC 時間佔比很高、暫停明顯**,才會考慮它(或先減少 cache、調大 heap)。
""")

nb.md("""
## 5. `spark.executor.memory` vs `spark.executor.memoryOverhead` —— PySpark 的頭號地雷 ⚠️

一個 executor 在叢集(YARN/K8s)上向資源管理器申請的**總記憶體**是:

```
executor 容器總記憶體 = spark.executor.memory                （JVM heap,前面那張圖)
                       + spark.executor.memoryOverhead        （堆外 overhead)
                       + (spark.memory.offHeap.size 若有開)
                       + spark.executor.pyspark.memory        （PySpark 專屬,選用)
```

**`memoryOverhead`** 給的是「JVM heap 以外」的東西:
- **Python 工作行程**(PySpark 的 UDF、`toPandas`、Pandas UDF 都跑在 JVM 旁的 Python 行程,吃的是 overhead!)
- netty 網路緩衝(shuffle 傳輸)、記憶體對映檔、執行緒堆疊、JVM 自身的 metaspace 等。

預設值約 `max(384MB, executor.memory × 0.10)`。**PySpark heavy 的工作常常不夠**,於是:

> ⚠️ **經典症狀**:`Container killed by YARN for exceeding memory limits. X GB of Y GB physical memory used.`
> 或 K8s 上 executor pod 被 `OOMKilled`。**注意:這不是 JVM 的 `OutOfMemoryError`!**
> 是**容器**因為「JVM heap + Python + overhead」總和超過容器上限,被 **YARN/K8s 從外面 kill 掉**。
> 這時調 `spark.executor.memory` 沒用,要調的是 **`spark.executor.memoryOverhead`**(或 `spark.executor.pyspark.memory`)。
""")

nb.code("""
# 示範:估算容器總記憶體(叢集情境的算法;單機 local 下 driver=executor 同一 JVM,僅供理解公式)
def gb(x):  # 把 "4g"/"512m"/"384" 這類值轉成 MB
    x = str(x).lower().strip()
    if x.endswith("g"): return float(x[:-1]) * 1024
    if x.endswith("m"): return float(x[:-1])
    return float(x) / 1024 / 1024  # 純數字視為 bytes

exec_mem = "4g"
overhead = "384m"   # 預設會是 max(384m, 4g*0.1)=410m,這裡示意
print("假設叢集上單一 executor:")
print(f"  executor.memory   = {exec_mem}   → JVM heap")
print(f"  memoryOverhead    = {overhead}    → Python/netty/JVM 外")
print(f"  容器需向 YARN/K8s 申請 ≈ {gb(exec_mem)+gb(overhead):.0f}MB")
print()
print("👉 若跑重量級 PySpark UDF / toPandas,overhead 常要拉到 executor.memory 的 15~25%")
""")

nb.divider("三、OOM 七大成因:症狀、原因、對策")

nb.md("""
## 6. OOM 系統性排障表

OOM 不是一種病,是「記憶體不夠」這個症狀底下的**七種病因**。先分清楚**在 driver 還是 executor**,再對症下藥。

| # | 成因 | 典型症狀 / 訊息 | 發生在 | 對策 |
|---|------|----------------|--------|------|
| 1 | **資料傾斜**,單一 task 拿到超大 partition | 某個 stage 大部分 task 秒完、卡在 1~2 個 task 後 OOM;UI 看到某 task 的 input/shuffle read 特別大 | executor | salting、`spark.sql.adaptive.skewJoin.enabled`(第 12 課)、拆 hot key |
| 2 | **collect / toPandas** 把全部資料拉回 driver | `driver` 端 `OutOfMemoryError: Java heap space`;或 `toPandas` 卡住吃光 driver | **driver** | 別把大結果拉回;用 `limit`/`take`/寫檔;`toPandas` 前先聚合 |
| 3 | **broadcast 太大** | `broadcast` 的表其實不小,driver 收集後廣播到每個 executor,兩端都可能爆 | driver + executor | 調低 `autoBroadcastJoinThreshold`;確認小表真的小;改 SMJ |
| 4 | **過寬的 groupBy / 巨量 distinct** | 聚合 key 基數極高,hash 表塞不下 execution memory,大量 spill 甚至 OOM | executor | 先過濾/降基數;approx_count_distinct;調大 heap;增加 partition |
| 5 | **cache 過多擠壓 execution** | cache 一堆 df 佔滿 storage,大 shuffle/join 時 execution 搶不回足夠空間 → spill/慢/OOM | executor | 只 cache 會重用的;及時 `unpersist`;用 `MEMORY_AND_DISK` |
| 6 | **memoryOverhead 不足**(PySpark/容器) | `Container killed by YARN ... exceeding memory limits` / pod `OOMKilled`(非 JVM OOM) | executor(容器層) | 調大 `spark.executor.memoryOverhead` / `pyspark.memory` |
| 7 | **partition 過大** | 讀進來的單一 partition 幾百 MB~GB,一個 task 吃不下 | executor | 調 `spark.sql.files.maxPartitionBytes`;讀後 `repartition`;第 16 課 |

> 💡 排障口訣:**先看是 driver 還是 executor 爆 → 再看 UI 找是哪個 stage / 哪個 task → 再對照上表。**
""")

nb.md("""
## 7. Driver OOM vs Executor OOM:怎麼判斷?(面試最愛問)

**判斷方法一:看 stack trace 的來源**
- 訊息出現在 **driver 端 log**(你的 notebook / spark-submit console 直接噴)、且發生在 `collect()`/`toPandas()`/
  `.show(很大)`/`broadcast` 收集階段 → **driver OOM**。
- 訊息在 **executor log**、或 UI 的 **Failed Tasks** 裡、`ExecutorLostFailure`、`Container killed` → **executor OOM**。

**判斷方法二:看操作語意**
- 「把資料**帶回一個地方**」的操作 → driver:`collect`、`toPandas`、`take(很大)`、`collectAsList`、大 broadcast 的收集。
- 「**分散在各 task** 算」的操作 → executor:shuffle、join build side、groupBy 聚合、cache。

| | Driver OOM | Executor OOM |
|---|---|---|
| 誰的記憶體 | `spark.driver.memory` | `spark.executor.memory` (+overhead) |
| 常見觸發 | collect / toPandas / 大 broadcast / 太多 job metadata | shuffle / skew / 大 groupBy / cache 過多 / partition 過大 |
| 怎麼救 | 別拉回全量資料;調大 driver 記憶體只是暫時 | 減少單 task 資料量、調 partition/overhead/heap |
""")

nb.divider("四、用 Spark UI 看記憶體與 GC")

nb.md("""
## 8. Executors 分頁怎麼讀

跑作業時開 **http://localhost:4040 → Executors 分頁**,重點看這幾欄:

- **Storage Memory**:`已用 / 總可用`(這裡的「總可用」就是 unified region 那塊)。cache 太多時這格會滿。
- **Task Time (GC Time)**:括號裡是 **GC 花的時間**。**GC time 佔 Task Time 比例高(> 10~15%)= 記憶體壓力大**的警訊。
- **Input / Shuffle Read / Shuffle Write**:哪個 executor 吃了異常多的資料(配合找傾斜)。
- **Failed Tasks**:executor OOM / lost 會累積在這。
- **Peak JVM Memory / Peak Execution / Peak Storage**(4.x 展開 executor 可看):尖峰用量,最能反映「差點爆掉」。

> **GC 時間過高代表什麼?** JVM 花大把時間在回收記憶體(尤其 Full GC),而不是算你的資料。
> 症狀是「CPU 很忙但進度很慢」。成因通常是:heap 太小、cache 太多、或大量小物件(常見於 RDD/UDF)。
> 對策:減少 cache、調大 heap、考慮 off-heap、減少 shuffle 中間物件。
""")

nb.code("""
# 跑一個「稍微吃記憶體」的聚合,然後去 Executors 分頁看 GC Time 與 Storage Memory
# (單機資料小,主要是讓你熟悉「跑完就去看 UI」的動作)
big = (spark.range(0, 5_000_000)
       .withColumn("k", (F.col("id") * 2654435761 % 200000))   # 製造 20 萬個 group key(較高基數)
       .groupBy("k").agg(F.count("*").alias("c"), F.sum("id").alias("s")))
print("distinct group 數(約):", big.count())
print("→ 去 UI 的 SQL 分頁看這個 HashAggregate;去 Executors 分頁看 Task Time (GC Time)")
print("UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("五、實作:重現「吃爆記憶體」的操作並改寫")

nb.md("""
## 9. 實作:driver 端的地雷 —— 一次拉回太多資料

下面是**新手最常見的 driver OOM 寫法**。單機小資料不會真的爆,但請把「規模放大 100 倍」的畫面想像出來:
在真實叢集上,`collect()` 一張上千萬列的表,driver 幾乎必爆。
""")

nb.code("""
# ❌ 反面教材:把整張表 collect 回 driver(真實叢集上資料一大就是 driver OOM)
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

rows = txn.collect()                 # 全部資料塞進 driver 的記憶體!
print("collect 回來的列數:", len(rows))
print("⚠️ 想像這是 5000 萬列:driver 的 spark.driver.memory 直接被撐爆 → Driver OOM")
""")

nb.code("""
# ✅ 正確做法:能在叢集裡算完的,就別拉回 driver
# 1) 只要看樣子 → 用 show / take / limit,不要 collect 全量
txn.show(5)
print("take(3):", txn.take(3))

# 2) 真的要匯出 → 直接寫檔,讓 executor 平行寫,driver 不經手資料
txn.write.mode("overwrite").parquet("/tmp/txn_out")

# 3) 一定要進 Pandas → 先在 Spark 端聚合到「小」,再 toPandas
small = txn.groupBy("category").agg(F.sum("amount").alias("total")).orderBy("total")
pdf = small.toPandas()               # 只剩幾列,driver 輕鬆
print(pdf)
""")

nb.md("""
## 10. 實作:executor 端 —— 極端 groupBy / 高基數聚合

高基數的 `groupBy`(或大量 `distinct`)會在 executor 建很大的 hash 表,吃 execution memory。
單機下 Spark 會 **spill 到磁碟**撐住(去 UI 的 SQL 分頁可看到 spill 指標),真實叢集資料更大時就可能 OOM。
""")

nb.code("""
# 製造高基數 key 的聚合,觀察 spill(UI 的 SQL node 會顯示 'spill size')
skew = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

# 用 txn_id(幾乎唯一)當 group key = 極高基數,逼近「每列一組」的最壞情況
wide_agg = skew.groupBy("txn_id").agg(F.sum("amount").alias("s"))
print("group 數(≈ 總列數,基數超高):", wide_agg.count())
print("→ 去 UI SQL 分頁看 HashAggregate 的 spill;真實叢集資料更大時這就是 executor OOM 的來源")

# ✅ 對策示範:若業務上只需近似 distinct,用 approx_count_distinct 省記憶體
print("精確 distinct user:", skew.select(F.countDistinct('user_id')).first()[0])
print("近似 distinct user:", skew.select(F.approx_count_distinct('user_id')).first()[0])
""")

nb.code("""
# 收尾:釋放可能還被 cache 的資源(養成好習慣)
for (rdd_id, ) in []:  # 佔位;實務上對每個 cache 過的 df 呼叫 unpersist()
    pass
spark.catalog.clearCache()   # 清掉所有 cache(相當於對每個 df unpersist)
print("已清空所有 cache")
""")

nb.divider("踩坑 / 最佳實務 + 面試點")

nb.md("""
## ⚠️ 踩坑清單
> ⚠️ **把 `spark.executor.memory` 一路加大就想解決所有 OOM。** 常常沒用,甚至更慢(GC 掃更大的 heap)。
> 先分清 driver/executor、看 UI 找根因(傾斜?collect?cache?),對症下藥。

> ⚠️ **PySpark 被 `Container killed`,卻去調 executor.memory。** 那是**容器層**被 kill(Python/overhead 超標),
> 要調 **`spark.executor.memoryOverhead`**(或 `spark.executor.pyspark.memory`),不是 heap。

> ⚠️ **cache 一堆表卻不 `unpersist`。** storage 佔滿後 execution 被壓縮,大 shuffle 反而更容易 OOM/spill。
> 只 cache 會重用的、用完就放。

> ⚠️ **executor 記憶體設太小(< ~450MB)** 直接啟動失敗,因為光 reserved 就 300MB。

> ⚠️ **`toPandas()` 沒開 Arrow 又拉大量資料。** driver 記憶體翻倍(Java 物件 + Python 物件),更容易爆。
> 先聚合到小,再 `toPandas`;並確認 `spark.sql.execution.arrow.pyspark.enabled=true`。

## 🎤 面試會問
- **「OOM 發生在 driver 還是 executor,你怎麼判斷?」** → 看 stack trace 來源 + 操作語意(拉回一處=driver,分散算=executor)。見第 7 節表。
- **「`memoryOverhead` 是什麼?為什麼 PySpark 特別要注意?」** → JVM heap 以外的記憶體(Python 行程、netty、metaspace)。
  PySpark 的 UDF/toPandas 跑在 Python 行程,吃 overhead;不足時容器被 YARN/K8s kill(非 JVM OOM)。
- **「execution 和 storage memory 誰能驅逐誰?」** → execution 可驅逐 storage(borrow 回來);storage 不能驅逐 execution。storageFraction 是 storage 保底。
- **「`spark.memory.fraction` 調高會怎樣?」** → unified region 變大(execution+storage 更寬),但 user memory 變小(UDF/自建物件空間變少),可能反而讓 UDF 重的工作 OOM。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:算出你自己的記憶體分區**

假設 `spark.executor.memory = 8g`、`spark.memory.fraction = 0.6`、`spark.memory.storageFraction = 0.5`。
寫程式算出:reserved、unified region、storage 保底、user memory 各是多少 MB?
(用第 1 節的公式:reserved 固定 300MB,其餘按比例。)
""", starter="""heap_mb = 8 * 1024
reserved = 300
# 你的計算
""")

nb.exercise("""
**練習 2:製造並觀察 GC 壓力**

跑一個高基數 `groupBy`(例如對 `spark.range(20_000_000)` 依 `id % 5_000_000` 分組計數),
跑的同時去 UI 的 Executors 分頁看 **Task Time (GC Time)**。
GC time 佔比大概多少?再把 range 縮小 10 倍重跑,比較 GC 佔比的變化。
""", starter="""# 提示:big = spark.range(20_000_000).withColumn(...).groupBy(...).count()
# 跑 big.count() 後立刻去 UI Executors 分頁
""")

nb.exercise("""
**練習 3:driver vs executor 判斷**

對下面兩段操作,各判斷「若資料放大 1000 倍,OOM 會發生在 driver 還是 executor?為什麼?」
(a) `df.groupBy("category").count().collect()`
(b) `df.orderBy("amount").limit(10).show()`
把你的判斷寫在筆記區。
""", starter="""df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
# 分別執行、想清楚資料流向誰
""")

nb.note("把「driver OOM vs executor OOM 判斷法」「memoryOverhead 是什麼」用你自己的話寫下來 —— 面試會問。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| Heap 分區 | reserved 300MB + unified region(memory.fraction=0.6)+ user memory(0.4) |
| Unified region | execution + storage 共用;storageFraction=0.5 是 storage **保底** |
| 借用/驅逐 | execution 可驅逐 storage;storage 不能驅逐 execution |
| on/off-heap | off-heap 不受 GC 管、不算在 executor.memory 內;GC 高才考慮 |
| 容器總記憶體 | executor.memory(heap) + memoryOverhead + offHeap + pyspark.memory |
| memoryOverhead | JVM 外(Python/netty/metaspace);PySpark 常要調大;不足→容器被 kill |
| Driver OOM | collect / toPandas / 大 broadcast → 調 `spark.driver.memory`、別拉全量 |
| Executor OOM | skew / 大 groupBy / cache 過多 / partition 過大 → 調 partition/heap/overhead |
| UI 觀察 | Executors 分頁:Storage Memory、**Task Time (GC Time)**、Failed Tasks |
| GC 時間高 | 記憶體壓力大 → 減 cache、調大 heap、考慮 off-heap |

## 📖 延伸閱讀
- Tuning - Memory Management:https://spark.apache.org/docs/latest/tuning.html#memory-management-overview
- Configuration(memory 參數):https://spark.apache.org/docs/latest/configuration.html#memory-management
- 下一課:`15_cache_persist_checkpoint` —— 既然 cache 會佔 storage memory,那到底該怎麼正確地 cache。
""")

nb.save("../notebooks/14_memory_management_oom.ipynb")
