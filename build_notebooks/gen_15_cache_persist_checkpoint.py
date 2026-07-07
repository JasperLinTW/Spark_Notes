from nbhelper import NB

nb = NB(title="第 15 課:cache / persist / checkpoint")

nb.md("""
# 第 15 課:cache / persist / checkpoint 💾

Spark 的 DataFrame 是**惰性(lazy)**的,而且底層記著一整條 **lineage(血緣:從哪讀進來、做了哪些轉換)**。
好處是容錯(某個 partition 掉了可以照 lineage 重算);壞處是——**同一份計算被用兩次,預設會被算兩次**。

這一課教你三個「把中間結果留下來」的工具,以及**它們的差別與該用哪個**:
- `cache()` / `persist()`:把結果暫存在記憶體/磁碟,**保留 lineage**。
- `checkpoint()`:把結果寫到可靠儲存,**切斷 lineage**。
- 直接**寫出 Parquet** 再讀回:最踏實的「物化」手段。
""")

nb.md("""
## 學習目標
- 用程式**證明**「不 cache 會重算」:對同一個 df 做兩個 action,去 UI 看 scan 被跑了兩次。
- 說得出 `cache()` 與 `persist(StorageLevel)` 的關係,以及各 StorageLevel(`MEMORY_ONLY`、`MEMORY_AND_DISK`、`DISK_ONLY`、`_SER`、`_2`)的取捨。
- 知道 cache 也是 **lazy**(要 action 才真正物化),以及 `unpersist()` 何時該叫。
- 在 UI 的 **Storage 分頁**看 cache 的佔用與命中。
- 分清 **cache vs checkpoint vs 寫 Parquet** 的差異,並用決策表選對工具。
- 說得出**何時「不要」cache**。
""")

nb.md("""
## 先修 / 前置
- 第 01 課(lineage / narrow-wide / shuffle)、第 14 課(storage memory、execution 會驅逐 storage)。
- 資料:`../data/transactions.csv`、`../data/users.csv`。
- 本課大量對照 **Spark UI(http://localhost:4040)** 的 **Jobs / SQL / Storage** 三個分頁。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

spark = (
    SparkSession.builder
    .appName("SparkNotes-第15課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、為什麼要 cache:證明「不 cache 會重算」")

nb.md("""
## 1. lineage 與重算問題

一個 DataFrame 記著「怎麼從來源算出自己」。當你對它下 **action**(`count`/`show`/`write`…),
Spark 才真的從**來源**一路算下來。問題是:**如果同一個 df 被下了兩次 action,這條路就被走兩次。**

想像一段「讀 CSV → 清洗 → 一堆轉換」的昂貴 df,如果你先 `count()` 再 `write()`,那個昂貴的清洗會跑**兩遍**。
`cache()` 的意義就是:第一次算完把結果**留在記憶體**,第二次直接拿,不用重走 lineage。
""")

nb.code("""
# 建一個「刻意有點貴」的 df:讀 CSV + 幾個轉換
base = (spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
        .withColumn("amount2", F.col("amount") * 1.05)
        .filter(F.col("amount") > 0)
        .withColumn("cat_upper", F.upper(F.col("category"))))

# 不 cache,連下兩個 action
print("=== 未 cache:兩個 action ===")
print("action 1 - count:", base.count())
print("action 2 - 不同聚合:", base.groupBy("cat_upper").count().count(), "組")
print()
print("👉 去 UI 的 Jobs 分頁:你會看到「兩個 job」,而且各自都有一個從 CSV 讀取(Scan csv)的 stage。")
print("   代表那份 CSV 被『掃了兩次』—— lineage 被重走。UI:", spark.sparkContext.uiWebUrl)
""")

nb.code("""
# 現在 cache 同一個 df,再連下兩個 action,對照差別
cached = (spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
          .withColumn("amount2", F.col("amount") * 1.05)
          .filter(F.col("amount") > 0)
          .withColumn("cat_upper", F.upper(F.col("category"))))

cached.cache()                 # 標記為「要暫存」——注意:此刻還沒真的存(lazy!)
print("action 1 - count:", cached.count())      # 這次觸發物化:算完並存進記憶體
print("action 2 - groupBy:", cached.groupBy("cat_upper").count().count(), "組")  # 直接吃 cache
print()
print("👉 去 UI:第二個 job 的 stage 會標成 skipped(綠色/略過),因為它直接用 InMemoryTableScan,")
print("   不再重讀 CSV。這就是 cache 的價值。")
""")

nb.md("""
### 你在 UI 會看到什麼
- **Jobs 分頁**:cache 後第二個 action 的 stage 多半顯示 **skipped**(因為結果已在記憶體)。
- **SQL / DataFrame 分頁**:cache 後的查詢計畫節點會出現 **`InMemoryTableScan`**(讀 cache),而不是重新 `Scan csv`。
- **Storage 分頁**:出現一筆 cached 資料,顯示 `Size in Memory`、`Fraction Cached`(快取比例)。
""")

nb.divider("二、cache() vs persist(StorageLevel)")

nb.md("""
## 2. `cache()` 只是 `persist()` 的預設版

```python
df.cache()                       # 等同 df.persist(StorageLevel.MEMORY_AND_DISK)  ← DataFrame 的預設
df.persist(StorageLevel.XXX)     # 明確指定儲存層級
```

> 📌 **重要**:**DataFrame** 的 `cache()` 預設是 **`MEMORY_AND_DISK`**(記憶體放不下就落磁碟),
> 這和舊 RDD 的 `cache()` 預設 `MEMORY_ONLY` **不同**。這是常見誤解,面試也愛考。

### StorageLevel 各選項的取捨

| StorageLevel | 記憶體 | 磁碟 | 序列化 | 副本 | 何時用 |
|---|---|---|---|---|---|
| `MEMORY_ONLY` | ✅ | ✖ | 否(存物件) | 1 | 資料一定塞得下、要最快;塞不下的部分會直接**丟掉重算** |
| **`MEMORY_AND_DISK`** | ✅ | ✅ | 否 | 1 | **DataFrame 預設**;塞不下的 partition 落磁碟,不重算 |
| `DISK_ONLY` | ✖ | ✅ | 是 | 1 | 重算成本極高、但記憶體很緊;比重算快、比記憶體慢 |
| `*_SER`(如 `MEMORY_ONLY_SER`) | ✅ | 視情況 | **是** | 1 | 用序列化省空間(CPU 換記憶體);**PySpark 的 DataFrame 內部已是二進位,主要對 RDD/JVM 有感** |
| `*_2`(如 `MEMORY_AND_DISK_2`) | | | | **2** | 存兩份副本,容錯強(某 executor 掛了副本還在),但**耗雙倍空間** |
| `OFF_HEAP` | off-heap | | 是 | 1 | 減 GC 壓力(需開 `spark.memory.offHeap`) |

> 經驗法則:**九成情況用預設 `MEMORY_AND_DISK`(= `cache()`)就好。** 記憶體很緊又重算超貴才考慮 `DISK_ONLY`;
> 要高容錯才用 `_2`。
""")

nb.code("""
# 示範用 persist 指定不同層級(先把上一個 cache 放掉,避免佔記憶體)
cached.unpersist()

df = (spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
      .filter(F.col("amount") > 0))

# 明確指定 DISK_ONLY(觀念示範:記憶體很緊時的選擇)
df.persist(StorageLevel.DISK_ONLY)
print("以 DISK_ONLY 物化:", df.count(), "筆")
print("StorageLevel:", df.storageLevel)   # 印出目前的層級
print("→ 去 UI Storage 分頁:這筆的 'Size in Memory' 會是 0,'Size on Disk' 有值")
df.unpersist()
""")

nb.md("""
## 3. cache 是 lazy 的;unpersist 要記得叫

- **cache/persist 是 lazy**:呼叫當下**只是打標記**,要等到**第一個 action** 才真的把資料算出來存起來。
  所以「`df.cache()` 之後馬上很快」是錯覺,第一個 action 仍要付完整計算成本(還要多付寫入 cache 的成本)。
- **`unpersist()`**:手動把 cache 從記憶體/磁碟移除。**不叫也會**在 df 沒有引用時被 GC / LRU 逐出,
  但**主動 unpersist 是好習慣**——尤其在迴圈、長流程裡,避免 storage 被舊 cache 佔滿(回顧第 14 課:storage 太滿會壓縮 execution)。
- `unpersist(blocking=True)` 會等到真的清完才返回(通常不需要)。
""")

nb.code("""
# 證明 cache 是 lazy:cache 後「還沒 action」時,Storage 分頁是空的
demo = spark.range(0, 2_000_000).withColumn("x", F.col("id") % 7)
demo.cache()
print("已呼叫 cache(),但還沒有 action —— 去 UI Storage 分頁看:此刻應該『沒有』任何 cached 資料")
input_hint = "（在 notebook 裡你可以先執行到這裡,去看 UI,再往下)"
print(input_hint)
""")

nb.code("""
# 現在下一個 action,cache 才真的物化
print("count 觸發物化:", demo.count())
print("→ 現在再看 UI Storage 分頁,才會出現這筆 cached 資料")
demo.unpersist()      # 用完釋放
print("已 unpersist,Storage 分頁該筆消失")
""")

nb.divider("三、checkpoint:切斷 lineage")

nb.md("""
## 4. checkpoint 是什麼、和 cache 差在哪

`checkpoint()` 把 df **實際寫到可靠儲存**(HDFS / S3 / DFS 等 `setCheckpointDir` 指定的位置),
然後**把 lineage 砍掉**——之後這個 df 的來源就「只是那份 checkpoint 檔」,不再記得原本那長長一串轉換。

| | cache / persist | checkpoint |
|---|---|---|
| 存哪 | executor 記憶體 / 本地磁碟 | **可靠儲存**(HDFS/S3…),`localCheckpoint` 才是本地 |
| lineage | **保留**(cache 只是加速,血緣還在,可容錯重算) | **切斷**(來源變成 checkpoint 檔) |
| 容錯 | executor 掛了 → 照 lineage 重算 | checkpoint 檔在可靠儲存,executor 掛了也還在 |
| 生命週期 | session 內;`unpersist` 或程式結束就沒 | **可靠 checkpoint 檔留在磁碟**,需自行清理 |
| 主要目的 | **加速**重用 | **縮短過長的 lineage / 穩定迭代** |

### 什麼時候用 checkpoint?
1. **lineage 太長**:迭代演算法(GraphX、ML、`for` 迴圈裡不斷 transform 同一個 df)會讓 lineage 越滾越長,
   計畫變巨大、萬一要重算成本爆炸,甚至 driver 因為 DAG 太大而卡住。checkpoint 定期「打斷」它。
2. **Structured Streaming**:狀態與進度靠 checkpoint 保存(那是另一種 checkpoint 機制,第 4 階段細講)。
3. **想要一個「不會被重算」的穩定基準點**:cache 可能被驅逐後重算,checkpoint 落到可靠儲存不會。
""")

nb.code("""
# reliable checkpoint 示範:先設 checkpoint 目錄(真實叢集會設成 HDFS/S3 路徑)
spark.sparkContext.setCheckpointDir("/tmp/spark_ckpt")

long_lineage = spark.range(0, 100000)
# 故意疊很多層轉換,模擬「越來越長的 lineage」
for i in range(15):
    long_lineage = long_lineage.withColumn(f"c{i}", F.col("id") + i)

print("=== checkpoint 前的計畫(lineage 很長)===")
long_lineage.explain()          # 你會看到一長串轉換

ckpt = long_lineage.checkpoint()  # eager=True(預設):此刻立即寫檔並切斷 lineage
print("\\n=== checkpoint 後的計畫(來源變成一個 checkpoint 檔,乾淨很多)===")
ckpt.explain()
print("行數:", ckpt.count())
""")

nb.md("""
## 5. `localCheckpoint()` 的差異

- **`checkpoint()`(reliable)**:寫到 `setCheckpointDir` 指定的**可靠儲存**。慢一點,但 executor 掛了資料還在。
- **`localCheckpoint()`**:寫到 **executor 的本地磁碟**(用的是 cache 那套儲存),**快**,但**不可靠**——
  該 executor 掛了,這份 checkpoint 就沒了(而且 lineage 已切斷,無法重算 → 作業失敗)。
- 取捨:迭代演算法要「快速截斷 lineage」且能接受重跑 → `localCheckpoint`;要**安全**的截斷 → reliable `checkpoint`。
- 兩者都有 `eager` 參數(預設 `True`,呼叫當下就物化;`False` 則等下一個 action)。
""")

nb.code("""
# localCheckpoint:快、不寫可靠儲存(不需 setCheckpointDir)
lc = spark.range(0, 50000)
for i in range(10):
    lc = lc.withColumn(f"d{i}", F.col("id") * (i + 1))
lc = lc.localCheckpoint()      # 寫 executor 本地磁碟,切斷 lineage
print("localCheckpoint 後行數:", lc.count())
lc.explain()                   # 一樣看到 lineage 被截斷
""")

nb.divider("四、cache vs checkpoint vs 寫 Parquet:決策表")

nb.md("""
## 6. 三種「留住中間結果」手段的取捨

| 手段 | 存哪 | lineage | 適用 | 缺點 |
|---|---|---|---|---|
| **cache / persist** | 記憶體(+本地磁碟) | 保留 | 同一 session 內、同一份 df **被多次重用** | 佔 storage memory;可能被驅逐後重算;跨 session 不留 |
| **checkpoint** | 可靠儲存(HDFS/S3) | **切斷** | **lineage 過長**、迭代演算法、要穩定基準點 | 寫可靠儲存較慢;檔案要自己清 |
| **寫出 Parquet 再讀回** | 可靠儲存(明確路徑) | 切斷(重讀是新來源) | 中間結果**跨 job / 跨 session 重用**、想要可查詢的落地資料、要壓縮/分區 | 要自己管路徑與清理;多一次讀寫 IO |

> 決策口訣:
> - **同一次跑、重用同一個 df** → `cache()`。
> - **lineage 長到讓計畫爆炸 / 迭代演算法** → `checkpoint()`。
> - **要跨作業、跨團隊重用、還想之後能直接查** → **寫 Parquet**(或 Delta/Iceberg)。
""")

nb.code("""
# 「寫 Parquet 當中間結果」示範:落地後,後續讀回是全新、乾淨的來源
staged = (spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
          .filter(F.col("amount") > 0)
          .groupBy("category").agg(F.sum("amount").alias("total"), F.count("*").alias("cnt")))

staged.write.mode("overwrite").parquet("/tmp/txn_category_stage")   # 落地
reloaded = spark.read.parquet("/tmp/txn_category_stage")             # 之後(甚至別的 notebook)直接讀
reloaded.show()
print("→ reloaded 的 lineage 只是『讀這個 parquet』,和原始 CSV 的清洗過程完全脫鉤")
""")

nb.divider("五、何時「不要」cache")

nb.md("""
## 7. cache 不是免費的,這些情況別 cache

1. **只用一次的 df**:cache 反而多付「寫入 cache」的成本卻沒賺到重用。→ 只 cache **被用 ≥ 2 次**的。
2. **資料太大**:塞不進 storage memory,`MEMORY_ONLY` 會邊 cache 邊丟(白做工),`MEMORY_AND_DISK` 則
   把 execution 需要的空間吃掉(回顧第 14 課:storage 太滿 → execution 被壓 → 大 shuffle 更容易 spill/OOM)。
3. **後面還會再做一次大 shuffle/寬轉換**:cache 住的可能不是你真正重用的那個點,不如 cache 在**分歧點的正上方**。
4. **cache 了卻立刻又轉換**:`df.cache(); df2 = df.filter(...)` —— 你重用的是 `df2` 不是 `df`,cache `df` 未必命中。

> 💡 正確心法:**在「一個 df 之後分岔成多條使用路徑」的那個節點 cache**,而且該節點資料已經被過濾/聚合到夠小。
""")

nb.divider("踩坑 / 最佳實務 + 面試點")

nb.md("""
## ⚠️ 踩坑清單
> ⚠️ **以為 `cache()` 是 eager。** 它是 **lazy**;呼叫後第一個 action 才物化,且那次 action 會**變慢**(要多寫 cache)。

> ⚠️ **cache 了卻沒用到。** 例如 cache 了 `df` 但後續都用它衍生的 `df2`;或 cache 後查詢條件變了導致沒命中 `InMemoryTableScan`。
> 驗證方法:`explain()` 看有沒有 `InMemoryTableScan`;UI Storage 分頁看 `Fraction Cached` 是否 100%。

> ⚠️ **忘了 `unpersist()`。** 長流程/迴圈裡舊 cache 一直佔 storage,壓縮 execution。用完就放。

> ⚠️ **RDD 與 DataFrame 的 `cache()` 預設層級不同**:RDD 是 `MEMORY_ONLY`,DataFrame 是 `MEMORY_AND_DISK`。

> ⚠️ **checkpoint 沒設目錄就呼叫 reliable `checkpoint()`** 會報錯(要先 `setCheckpointDir`);`localCheckpoint()` 則不用。

> ⚠️ **checkpoint 檔不會自動清。** reliable checkpoint 留在儲存上,長期跑要自己清理磁碟。

## 🎤 面試會問
- **「cache 和 checkpoint 差在哪?」** → cache 保留 lineage(只是加速、可能被驅逐重算);checkpoint 切斷 lineage、寫可靠儲存、穩定不重算。
- **「DataFrame 的 `cache()` 預設是哪個 StorageLevel?」** → `MEMORY_AND_DISK`(不是 `MEMORY_ONLY`)。
- **「cache 是 eager 還 lazy?」** → lazy,第一個 action 才物化。
- **「什麼時候該 checkpoint 而不是 cache?」** → lineage 過長(迭代演算法)、需要跨故障穩定的基準點。
- **「`localCheckpoint` 和 `checkpoint` 差別?」** → local 寫 executor 本地磁碟(快、不可靠);reliable 寫 HDFS/S3(慢、可靠)。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:親眼看到「重算」與「省下重算」**

用 `../data/transactions.csv` 建一個含 3~4 個轉換的 df。
(a) 不 cache,連做 `count()` 和 `groupBy("category").count().show()` 兩個 action,去 UI Jobs 分頁數「有幾個 Scan csv 的 stage」。
(b) 加 `cache()` 再重跑一次,對照 Jobs 分頁的 skipped stage 與 SQL 分頁的 `InMemoryTableScan`。
把兩次的 job 數 / 是否重讀 CSV 記下來。
""", starter="""df = (spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
      .filter("amount > 0"))
# (a) 先不 cache 跑兩個 action;(b) 再 df.cache() 重跑
""")

nb.exercise("""
**練習 2:StorageLevel 比較**

對同一個 df 分別用 `persist(StorageLevel.MEMORY_ONLY)`、`persist(StorageLevel.DISK_ONLY)`,
各觸發一次 action,去 UI Storage 分頁對照 `Size in Memory` 與 `Size on Disk`。
(記得每次換層級前要先 `unpersist()`,否則會報「已 cache」的錯。)
""", starter="""from pyspark import StorageLevel
df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
# 你的實驗
""")

nb.exercise("""
**練習 3:checkpoint 截斷 lineage**

用 `for` 迴圈對 `spark.range(...)` 疊 20 層 `withColumn`,`explain()` 看計畫多長;
接著 `setCheckpointDir` + `checkpoint()`,再 `explain()`,對照 lineage 是否被截斷。
""", starter="""spark.sparkContext.setCheckpointDir("/tmp/ex_ckpt")
df = spark.range(100000)
# 疊 20 層 withColumn，前後各 explain 一次
""")

nb.note("用你自己的話寫下:cache vs checkpoint vs 寫 Parquet 各在什麼情境用?你踩過哪些 cache 沒命中的坑?")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 為何 cache | 同一 df 被多次 action 會照 lineage **重算**;cache 存結果避免重算 |
| cache() = | `persist(MEMORY_AND_DISK)`(DataFrame 預設) |
| lazy | cache/persist 都 lazy,第一個 action 才物化 |
| unpersist | 用完釋放;長流程/迴圈務必叫,避免壓縮 execution |
| StorageLevel | 九成用預設;記憶體緊+重算貴→DISK_ONLY;要容錯→ _2 |
| UI 驗證 | SQL 看 `InMemoryTableScan`;Storage 看 `Fraction Cached` |
| checkpoint | 寫可靠儲存 + **切斷 lineage**;要先 `setCheckpointDir` |
| localCheckpoint | 寫 executor 本地磁碟,快但不可靠 |
| 選工具 | 重用同 df→cache;lineage 過長/迭代→checkpoint;跨作業重用→寫 Parquet |
| 別 cache | 只用一次、資料太大、cache 錯節點 |

## 📖 延伸閱讀
- RDD Programming Guide - RDD Persistence:https://spark.apache.org/docs/latest/rdd-programming-guide.html#rdd-persistence
- DataFrame.persist / StorageLevel API:https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.persist.html
- 下一課:`16_file_layout_problems` —— cache/checkpoint 是「跑的時候」的優化;檔案佈局是「資料躺在磁碟上」的優化。
""")

nb.save("../notebooks/15_cache_persist_checkpoint.ipynb")
