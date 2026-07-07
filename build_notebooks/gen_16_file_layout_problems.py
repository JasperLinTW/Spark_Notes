from nbhelper import NB

nb = NB(title="第 16 課:檔案佈局問題(small files / 分區 / pushdown)")

nb.md("""
# 第 16 課:檔案佈局問題 🗂️

前兩課調的是「跑起來」的記憶體;這一課調的是**資料躺在磁碟上的樣子**。
很多效能災難不在你的程式碼,而在**資料被切成什麼檔、怎麼分目錄、格式選什麼**:
- **small files problem**:太多小檔 → task 爆多、排程與 metadata 開銷、物件儲存被打爆。
- **partition pruning**:分區分對了,查詢只讀該讀的目錄。
- **predicate pushdown**:過濾條件下推到資料源,連檔案裡不相干的區塊都不讀。

學會之後,你光是「重新安排資料的佈局」,就能讓同一個查詢快好幾倍。
""")

nb.md("""
## 學習目標
- 重現 **small files problem**:讀 200 個小檔看 partition/task 數,並用 `coalesce`/`repartition`/`maxPartitionBytes` 合併;寫出時控制檔案數。
- 用 `partitionBy` 寫出分區資料,再用 `filter` 觸發 **partition pruning**,`explain()` 對照 `PartitionFilters` 與掃描檔數。
- 用 `explain()` 看 **`PushedFilters`**,理解 **predicate pushdown**(Parquet row group min/max 統計)。
- 說得出檔案格式與壓縮(snappy / zstd)對讀寫的影響。
- 認識 **bucketing**(`bucketBy`)如何免掉 join/agg 的 shuffle,以及它的限制。
- 用 **cardinality(基數)** 經驗法則選分區欄,避開高基數 partitionBy 的坑。
""")

nb.md("""
## 先修 / 前置
- 第 01 課(partition / Parquet 欄式)、第 11 課(join 策略)、第 14 課(partition 過大 → OOM)。
- 資料:`../data/many_small/`(200 個小 CSV,欄位 `id,value`)、`../data/transactions.csv`、`../data/taxi_trips.csv`。
- 對照 **Spark UI(http://localhost:4040)** 的 SQL 分頁與 `explain()` 輸出。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("SparkNotes-第16課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、small files problem")

nb.md("""
## 1. 為什麼「很多小檔」是個問題

分散式讀取時,Spark 大致上**每個檔(或每段 `maxPartitionBytes`)對應一個讀取 task**。當你有幾萬個幾 KB 的小檔:

- **task 爆多**:每個 task 的**排程/啟動開銷**是固定成本,幾萬個 task 光排程就拖垮作業。
- **metadata 壓力**:列檔案、開檔、讀 footer 的次數暴增。
- **NameNode / 物件儲存壓力**:HDFS NameNode 記憶體被海量檔案 inode 吃爆;S3/GCS 則是每次 `LIST`/`GET` 都要錢要延遲。
- **輸出端也會**:一個高並行的 job 若每個 partition 各寫一個檔,就會**產出**一堆小檔,遺毒給下游。

> 一句話:**Spark 喜歡「數量適中、每個約 100MB~1GB」的檔,最怕「幾萬個幾 KB」。**
""")

nb.code("""
# 讀進 200 個小檔,看它產生多少 partition(≈ 讀取 task 數)
small = spark.read.option("header", True).option("inferSchema", True).csv("../data/many_small/")
print("讀進來的 partition 數:", small.rdd.getNumPartitions())
print("總筆數:", small.count())
print("→ 去 UI 的 SQL / Stages 分頁:讀取這步會切成很多 task,和小檔數相關")
""")

nb.md("""
## 2. 合併小檔:讀進來之後

### 讀取階段:`spark.sql.files.maxPartitionBytes`
Spark 讀檔時會把多個小檔**打包**進同一個 partition,上限由 `spark.sql.files.maxPartitionBytes`(預設 128MB)控制。
把它調大,可讓「一堆小檔」被塞進較少的 partition(前提是總量不大)。另外 `openCostInBytes` 會把「開一個檔的成本」
估進打包計算,避免把太多小檔硬塞成一個。

### 記憶體中:`coalesce` vs `repartition`
- **`coalesce(n)`**:**減少** partition 數,**不 shuffle**(只是把相鄰 partition 合併)。便宜,但可能造成不均。
- **`repartition(n)`**:重新洗牌成 n 個(**有 shuffle**),分佈均勻,也能**增加** partition 數。貴但均勻。

> 合併小檔(減少數量)優先用 **`coalesce`**(不 shuffle);要**打散均勻**或增加數量才用 `repartition`。
""")

nb.code("""
# 對照 maxPartitionBytes 的效果(調大 → 小檔被打包進更少 partition)
spark.conf.set("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))  # 128MB(預設)
p1 = spark.read.option("header", True).csv("../data/many_small/").rdd.getNumPartitions()

spark.conf.set("spark.sql.files.maxPartitionBytes", str(256 * 1024 * 1024))  # 調大
p2 = spark.read.option("header", True).csv("../data/many_small/").rdd.getNumPartitions()
print(f"maxPartitionBytes=128MB → {p1} partitions")
print(f"maxPartitionBytes=256MB → {p2} partitions（小檔總量小,可能已被打包到很少）")

# 讀進來後,用 coalesce 主動把 partition 收成少數幾個(不 shuffle)
merged = spark.read.option("header", True).option("inferSchema", True).csv("../data/many_small/").coalesce(4)
print("coalesce(4) 後 partition 數:", merged.rdd.getNumPartitions())
""")

nb.md("""
## 3. 寫出時控制檔案數量

**輸出的檔案數 = 寫出時的 partition 數**(每個 partition 各寫一個檔,若有 `partitionBy` 則是「每個分區目錄 × partition 數」)。控制手段:

- **`coalesce(n)` / `repartition(n)`** 在 `write` 前把 partition 收斂 → 少而大的檔。
- **`maxRecordsPerFile`**:限制單檔最大列數,避免某個分區太大變成一個超大檔(反而 partition 過大)。
- AQE 的 `coalescePartitions` 也會在 shuffle 後幫忙合併小 partition(第 12 課)。
""")

nb.code("""
# 寫出時把 200 個小檔合併成「少數幾個大檔」
merged = spark.read.option("header", True).option("inferSchema", True).csv("../data/many_small/")
(merged.coalesce(2)                       # 收成 2 個 partition → 只會產生 2 個資料檔
       .write.mode("overwrite")
       .parquet("/tmp/many_small_compacted"))

import glob, os
files = [f for f in glob.glob("/tmp/many_small_compacted/*.parquet")]
print("壓實後的資料檔數:", len(files))    # 應約等於 coalesce 的數字

# maxRecordsPerFile 示範:即使 partition 大,也把單檔切到不超過 N 列
(merged.write.mode("overwrite")
       .option("maxRecordsPerFile", 5000)
       .parquet("/tmp/many_small_capped"))
capped = glob.glob("/tmp/many_small_capped/*.parquet")
print("maxRecordsPerFile=5000 → 產生檔數:", len(capped))
""")

nb.divider("二、partition pruning(分區裁剪)")

nb.md("""
## 4. partitionBy 寫出 + filter 觸發 pruning

**partition pruning**:當資料用 `partitionBy(欄)` 寫成**分目錄**的佈局(如 `category=food/`、`category=tech/`),
之後用該欄 `filter` 時,Spark **只讀符合條件的目錄**,完全不碰其他目錄的檔案。

磁碟佈局長這樣:
```
/txn_partitioned/
   category=books/       part-*.parquet
   category=clothing/    part-*.parquet
   category=electronics/ part-*.parquet
   ...
```
`filter("category = 'books'")` → Spark 只進 `category=books/` 這個目錄。
""")

nb.code("""
# 用 transactions 依 category 分區寫出
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
print("category 的相異值(基數低,適合分區):")
txn.select("category").distinct().show()

(txn.write.mode("overwrite")
    .partitionBy("category")               # ← 依 category 分目錄
    .parquet("/tmp/txn_partitioned"))

import glob
dirs = [d for d in glob.glob("/tmp/txn_partitioned/*") if "=" in d]
print("產生的分區目錄:")
for d in sorted(dirs):
    print("  ", d.split("/")[-1])
""")

nb.code("""
# 觸發 partition pruning:filter 分區欄,explain 看 PartitionFilters
part = spark.read.parquet("/tmp/txn_partitioned")

print("=== 有 partition pruning:filter category ===")
part.filter(F.col("category") == "electronics").explain()
# 看輸出裡:
#   PartitionFilters: [isnotnull(category), (category = electronics)]
#   以及 FileScan 的 'number of files read' 只涵蓋一個目錄
""")

nb.code("""
# 對照:不 filter 分區欄(讀全部目錄)vs filter(只讀一個目錄)—— 比較讀取的檔案數
all_count = part.count()                                        # 掃全部分區
one_count = part.filter(F.col("category") == "electronics").count()   # 只掃一個分區
print("全部列數:", all_count)
print("electronics 分區列數:", one_count)
print("→ 去 UI 的 SQL 分頁看兩個查詢的 FileScan:'number of files read' 差很多,")
print("  filter 分區欄那次只讀了 electronics 目錄下的檔。這就是 partition pruning 省下的 IO。")
""")

nb.divider("三、predicate pushdown(謂詞下推)")

nb.md("""
## 5. predicate pushdown:把過濾推進資料源

Parquet 每個 **row group** 都存了各欄的 **min/max 統計**。當你的 `filter` 條件可以下推到讀取層,
Spark(透過 Parquet 讀取器)會**用 min/max 直接跳過整個 row group**——連讀都不讀,不只是讀進來再丟。

- **partition pruning** 省的是「不讀不相干**目錄**」(分區欄)。
- **predicate pushdown** 省的是「不讀不相干**檔案內的 row group**」(一般欄的 min/max)。
- 兩者可疊加:先 prune 目錄,再在檔內 pushdown 跳 row group。

在 `explain()` 裡看 **`PushedFilters`**:被成功下推的條件會列在這。
""")

nb.code("""
# 寫一份沒有分區、但有大量列的 parquet,示範 pushdown(靠 amount 欄的 min/max)
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
txn.write.mode("overwrite").parquet("/tmp/txn_plain")

plain = spark.read.parquet("/tmp/txn_plain")

print("=== 可下推的過濾(amount 數值比較)→ 看 PushedFilters ===")
plain.filter(F.col("amount") > 900).explain()
# 輸出裡會出現:PushedFilters: [IsNotNull(amount), GreaterThan(amount,900.0)]
""")

nb.code("""
# 反例:用 UDF 或某些函式包住欄位,pushdown 會失效(條件推不下去)
from pyspark.sql.types import BooleanType

@F.udf(BooleanType())
def is_big(a):
    return a is not None and a > 900

print("=== 用 UDF 過濾:PushedFilters 會是空的(推不下去,得整份讀進來再過濾)===")
plain.filter(is_big(F.col("amount"))).explain()
print("👉 對照上一個 cell:一樣的語意,寫成 UDF 就喪失 pushdown。能用原生表達式就別用 UDF。")
""")

nb.divider("四、格式、壓縮、bucketing")

nb.md("""
## 6. 檔案格式與壓縮

- **格式**:分析用 **Parquet / ORC**(欄式、內建統計、支援 pushdown 與 column pruning);CSV/JSON 只當交換格式(第 01 課)。
- **壓縮**(Parquet 預設 `snappy`):
  - **snappy**:壓縮/解壓**快**,壓縮率中等 → 預設、通用首選。
  - **zstd**:壓縮率**更高**、解壓也快(CPU 稍多),儲存成本敏感時很划算,Spark 4.x 支援良好。
  - **gzip**:壓縮率高但**慢**,且不易切分,較少用於大檔。
- 壓縮是**可切分性(splittable)**與 **CPU/IO 取捨**:Parquet 內部以 row group 為單位,snappy/zstd 都能良好平行讀。

```python
df.write.option("compression", "zstd").parquet(path)   # 換壓縮編碼
```
""")

nb.code("""
# 比較 snappy vs zstd 的輸出大小
import glob, os
def dir_size(path):
    return sum(os.path.getsize(f) for f in glob.glob(path + "/**", recursive=True) if os.path.isfile(f))

txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
txn.write.mode("overwrite").option("compression", "snappy").parquet("/tmp/txn_snappy")
txn.write.mode("overwrite").option("compression", "zstd").parquet("/tmp/txn_zstd")
print(f"snappy: {dir_size('/tmp/txn_snappy')/1e6:.2f} MB")
print(f"zstd  : {dir_size('/tmp/txn_zstd')/1e6:.2f} MB  ← 通常更小")
""")

nb.md("""
## 7. bucketing 簡介(`bucketBy`)

**bucketing** 把資料依某欄的 hash 分成固定數量的 bucket 存起來(寫入 metastore 管理的表)。
好處:**兩張以相同欄、相同 bucket 數 bucket 的表做 join 時,可以免掉 shuffle**——因為相同 key 已經預先落在對應 bucket。
對 group/agg 同理也能省 shuffle。

```python
(df.write.mode("overwrite")
   .bucketBy(16, "user_id")     # 依 user_id 分 16 個 bucket
   .sortBy("user_id")
   .saveAsTable("txn_bucketed")) # 必須 saveAsTable(需要 metastore 記錄 bucket 資訊)
```

### 限制(為什麼實務上不常見)
- **只能 `saveAsTable`**(要 metastore),不能直接寫路徑 → 讀回也要透過表名。
- 兩表要 join 免 shuffle,**bucket 欄與 bucket 數必須一致**;不一致就白搭。
- bucket 數選定後**不易改**;小檔問題可能因 bucket × partition 而放大。
- 很多場景用 **broadcast join(小表)** 或 **AQE**(第 11、12 課)已經夠好,bucketing 適合「反覆對大表以同一 key join」的固定管線。

> ℹ️ 本節為觀念示範;`saveAsTable` 在無 Hive metastore 的純本機環境會用內建 catalog,行為與正式叢集略有差異。
""")

nb.code("""
# bucketing 觀念示範(本機用 Spark 內建 catalog)
spark.sql("DROP TABLE IF EXISTS txn_bucketed")
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
(txn.write.mode("overwrite")
    .bucketBy(8, "user_id")
    .sortBy("user_id")
    .saveAsTable("txn_bucketed"))
print("已建立 bucketed 表 txn_bucketed(依 user_id 分 8 bucket)")
spark.sql("DESCRIBE EXTENDED txn_bucketed").show(50, truncate=False)
print("→ 兩張都以 user_id bucketBy(8) 的表 join 時,可省去 shuffle(explain 看不到該 key 的 Exchange)")
""")

nb.divider("五、分區策略取捨:cardinality 經驗法則")

nb.md("""
## 8. 分區欄怎麼選?—— 全看 cardinality(基數)

分區欄的**相異值數量(cardinality)**決定成敗:

| 基數 | 後果 | 例子 |
|------|------|------|
| **太高**(接近唯一) | 每個值一個目錄 → **海量小檔**(small files problem 復發),metadata 爆炸 | `user_id`、`txn_id`、精確 timestamp |
| **太低**(2~3 個值) | 目錄太少 → pruning 幫助有限,單目錄檔案又太大 | `is_active`(布林) |
| **剛好**(數十~數千,且常被 filter) | pruning 有效、每目錄檔案大小合理 | `date`(依天)、`category`、`country`、`region` |

### 經驗法則
- 選**常出現在 `WHERE` 的欄**當分區欄(不常過濾的欄分區沒意義)。
- 目標:**每個分區目錄的資料量落在約 100MB~1GB**,分區總數別到「幾萬個目錄」。
- 高基數欄想用 → 改用 **bucketing**,或分區到**較粗的粒度**(如用 `date` 而非 `timestamp`,或 `substring(user_id,1,2)`)。
- 需要多層 → 可 `partitionBy("date", "country")`,但小心**基數相乘**造成目錄爆炸。
""")

nb.code("""
# 反面示範:對高基數欄 partitionBy 會炸出海量目錄(這裡用小資料點到為止)
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
print("category 基數(低,適合):", txn.select("category").distinct().count())
print("user_id 基數(高,不適合當分區欄):", txn.select("user_id").distinct().count())
print()
print("👉 若對 user_id 做 partitionBy,會產生上千個目錄、每個目錄極少列 → 典型 small files 災難。")
print("   高基數要 join/聚合省 shuffle,請改用 bucketBy(user_id) 而不是 partitionBy(user_id)。")
""")

nb.divider("踩坑 / 最佳實務 + 面試點")

nb.md("""
## ⚠️ 踩坑清單
> ⚠️ **對高基數欄 `partitionBy`(如 `user_id`、精確 timestamp)。** 產生海量小目錄/小檔,比不分區還慢。改用粗粒度或 bucketing。

> ⚠️ **過度分區 / 多層分區。** `partitionBy("year","month","day","hour","country")` 基數相乘 → 目錄數爆炸、metadata 拖垮。

> ⚠️ **pushdown 因 UDF 或型別轉換失效。** 用 UDF、或對欄位做 `cast`/函式包裹,條件就推不下去。
> 能用原生 `F` 表達式就別用 UDF;`explain()` 確認 `PushedFilters` 真的有你的條件。

> ⚠️ **寫出時不控制檔案數。** 高並行 job 直接 `write` 會噴一堆小檔給下游。寫前 `coalesce`/`repartition`,或用 `maxRecordsPerFile`。

> ⚠️ **對 filter 用的欄卻沒設成分區欄。** 分區欄要選「你常拿來過濾」的欄,否則 pruning 用不到。

> ⚠️ **`coalesce` 收太少造成單 partition 過大。** 合併小檔別過頭,否則變成第 14 課的「partition 過大 → OOM」。

## 🎤 面試會問
- **「small files problem 為什麼糟?怎麼解?」** → task 爆多 + metadata/NameNode/物件儲存壓力;讀用 maxPartitionBytes/coalesce,寫用 coalesce/repartition/maxRecordsPerFile。
- **「partition pruning 和 predicate pushdown 差在哪?」** → pruning 跳「不相干目錄」(分區欄);pushdown 靠 row group min/max 跳「檔內不相干區塊」(一般欄)。
- **「怎麼知道 pushdown 生效?」** → `explain()` 看 `PushedFilters`;看 FileScan 讀的檔案/資料量。
- **「分區欄怎麼選?」** → 常被 filter 的欄 + 適中基數,每分區約 100MB~1GB;高基數改 bucketing。
- **「bucketing 解決什麼?限制是什麼?」** → 相同 key/bucket 數的表 join 免 shuffle;限 saveAsTable、bucket 數要一致、不易改。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:合併 small files**

讀 `../data/many_small/`,印出 partition 數;分別用 `coalesce(4)` 與 `repartition(4)` 後寫出成 Parquet,
數一數各產生幾個資料檔,並想想 `coalesce` 與 `repartition` 為何都給 4 個檔、但成本不同(一個 shuffle、一個不 shuffle)。
""", starter="""small = spark.read.option("header", True).option("inferSchema", True).csv("../data/many_small/")
print("原始 partition 數:", small.rdd.getNumPartitions())
# 你的 coalesce / repartition + write + 數檔
""")

nb.exercise("""
**練習 2:讓 taxi 依某欄分區,驗證 partition pruning(重點題)**

把 `../data/taxi_trips.csv` 依 `payment_type`(或 `vendor_id`)`partitionBy` 寫成 Parquet。
讀回後,對「有 filter 分區欄」與「沒 filter」兩個查詢各做 `explain()`,對照:
(a) `PartitionFilters` 有沒有出現你的條件;
(b) UI SQL 分頁裡 FileScan 的 'number of files read' 差多少。
""", starter="""taxi = spark.read.option("header", True).option("inferSchema", True).csv("../data/taxi_trips.csv")
# taxi.write.partitionBy("payment_type").parquet("/tmp/taxi_part")
# 讀回 + filter + explain 對照
""")

nb.exercise("""
**練習 3:pushdown 生效 vs 失效**

對練習 2 寫出的 Parquet,寫兩個語意相同的過濾:一個用原生 `F.col("fare_amount") > 50`,
一個用你自訂的 UDF。各 `explain()`,對照 `PushedFilters` 是否包含條件,解釋為什麼 UDF 那個推不下去。
""", starter="""# 提示:@F.udf(...) 包一個 fare>50 的判斷;和 F.col(...) 版本各 explain()
""")

nb.note("寫下你自己的分區欄決策原則(基數多少算高?每分區目標多大?),以及你觀察到的 PushedFilters / PartitionFilters 差異。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| small files | task 爆多 + metadata/NameNode/物件儲存壓力;檔太多太小最糟 |
| 讀時合併 | `spark.sql.files.maxPartitionBytes`(預設 128MB)打包小檔;`coalesce` 減少 partition(不 shuffle) |
| 寫時控檔數 | 寫前 `coalesce`/`repartition`;`option("maxRecordsPerFile", N)` |
| partition pruning | `partitionBy` 寫成分目錄;filter 分區欄 → 只讀該目錄;`explain` 看 `PartitionFilters` |
| predicate pushdown | Parquet row group min/max 跳過整塊;`explain` 看 `PushedFilters` |
| pushdown 失效 | UDF / cast / 函式包裹 → 推不下去,能用原生表達式就別 UDF |
| 壓縮 | snappy(快、預設)、zstd(壓縮率高)、gzip(慢少用) |
| bucketing | `bucketBy(n, key).saveAsTable`;相同 key/bucket 數 join 免 shuffle;限 metastore |
| 分區欄選擇 | 常被 filter + 適中基數;每分區 100MB~1GB;高基數改 bucketing |

## 📖 延伸閱讀
- Performance Tuning(files/partition 相關):https://spark.apache.org/docs/latest/sql-performance-tuning.html
- Parquet Files:https://spark.apache.org/docs/latest/sql-data-sources-parquet.html
- Bucketing / partitioning:https://spark.apache.org/docs/latest/sql-data-sources-load-save-functions.html
- 恭喜你完成階段 3(效能調校)!接著進入第 4 階段:Structured Streaming 與進階主題。
""")

nb.save("../notebooks/16_file_layout_problems.ipynb")
