from nbhelper import NB

nb = NB(title="第 11 課:Partition 調校與 AQE")

nb.md("""
# 第 11 課:Partition 調校與 AQE ⚡

歡迎來到**階段 3:效能調校**——全課程最重要的部分。從這一課開始,我們不再只問「程式對不對」,
而是問「**為什麼慢、慢在哪、怎麼調**」。

而幾乎所有 Spark 效能問題,最後都會回到同一個核心:**partition(分區)切得好不好**。
partition 太少 → core 閒置、單一 task 過大 OOM;partition 太多 → 排程開銷、小檔滿天飛。
這一課把 `repartition` / `coalesce`、`spark.sql.shuffle.partitions`、以及 Spark 4.x 預設開啟的
**AQE(Adaptive Query Execution)** 一次講透——並教你**去 Spark UI(localhost:4040)對照觀察** stage 數與時間。
""")

nb.md("""
## 學習目標
- 說得出 partition 數如何決定平行度,以及 `spark.sql.shuffle.partitions` 的意義與「預設 200」的問題。
- 完整分辨 **`repartition` vs `coalesce`**:誰 shuffle、誰均衡、誰能增能減、各自何時用。
- 分辨 `repartition(n, col)`(hash 分佈)與 `repartitionByRange(n, col)`(範圍分佈)的用途。
- 會用「每個 partition 目標約 128MB」的經驗法則**估算目標分區數**。
- 講清楚 **AQE 三大能力**:動態合併 shuffle 分區、動態切換 join 策略、動態處理 skew join。
- 會**開/關 AQE 跑同一查詢**,並從 `explain()` 與 Spark UI 的 stage 數/時間看出差別。
""")

nb.md("""
## 先修 / 前置
- **先讀**:第 01 課(partition / shuffle / narrow vs wide)、第 02 課(Job→Stage→Task)、第 10 課(Spark UI 導覽)。
- **資料檔**(相對 `notebooks/` 為 `../data/`):
  - `../data/transactions.csv`:`txn_id, user_id, ts, category, amount, quantity`(20 萬列)。
  - `../data/skewed_orders.csv`:`order_id, cust_key, amount`(30 萬列,key 傾斜)。
  - `../data/customers.csv`:`cust_key, segment`(5001 列,小維度表)。
- **環境**:PySpark 4.x + JDK 17(第 00 課)。本課大量對照 **Spark UI**,請開好瀏覽器分頁。

> 💡 本課節奏:**每跑一段 code,就切到 http://localhost:4040 的 Jobs / Stages / SQL 分頁**,
> 對照它切出幾個 stage、每個 stage 幾個 task、花多久。精通調校 = 看得懂 UI。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import time

spark = (
    SparkSession.builder
    .appName("SparkNotes-第11課")
    .master("local[*]")                              # 用本機所有核心模擬多 executor 的平行度
    .config("spark.sql.shuffle.partitions", "8")     # 先設 8,方便觀察;後面會刻意調回 200 看差別
    .config("spark.sql.adaptive.enabled", "true")    # AQE 預設開(Spark 4.x);本課會動態開關它
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("1. Partition 數、平行度,與 shuffle.partitions 的意義")

nb.md("""
## 1. partition 數如何決定平行度

複習第 01 課的核心公式:

```
平行度 ≈ min(partition 數, 總可用 core 數)
一個 partition → 一個 task → 佔一個 core
```

partition 數在 Spark 生命週期中有**兩個來源**,別搞混:

1. **讀入時的初始分區數**:由資料來源決定(檔案數、檔案大小、`spark.sql.files.maxPartitionBytes`,預設 128MB)。
2. **shuffle 之後的分區數**:由 **`spark.sql.shuffle.partitions`** 決定(`groupBy` / `join` / `distinct` / `orderBy`
   這類 wide transformation 之後,輸出會被重切成這個數量的 partition)。

這兩者是效能調校最常動的兩個旋鈕。先把它們印出來看看。
""")

nb.code("""
# 讀入 transactions,看「初始分區數」與相關 config
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
print("transactions 筆數:", txn.count())
print("讀入後的初始分區數:", txn.rdd.getNumPartitions())

# 印出目前的關鍵 config(用 spark.conf.get)
print("\\nspark.sql.shuffle.partitions =", spark.conf.get("spark.sql.shuffle.partitions"))
print("spark.sql.files.maxPartitionBytes =", spark.conf.get("spark.sql.files.maxPartitionBytes"))
print("預設可用核心數(defaultParallelism) =", spark.sparkContext.defaultParallelism)
""")

nb.code("""
# 驗證:shuffle 後的分區數 = spark.sql.shuffle.partitions
# 注意:AQE 開著時可能會「動態合併」分區,所以我們先把 AQE 關掉看「原始」行為
spark.conf.set("spark.sql.adaptive.enabled", "false")

grouped = txn.groupBy("category").count()
print("groupBy 之後的分區數:", grouped.rdd.getNumPartitions(), "(= shuffle.partitions 的值)")

spark.conf.set("spark.sql.adaptive.enabled", "true")   # 記得開回來
""")

nb.md("""
## 「預設 200」為什麼是個坑?

Spark **原廠預設 `spark.sql.shuffle.partitions = 200`**(我們在 session 裡改成了 8,是為了教學)。
這個 200 是個「一體適用但常常不對」的值:

- **小資料被 200 拖累**:如果 shuffle 後其實只有幾 MB 資料,卻硬切成 200 個 partition,
  就會產生 **200 個幾乎是空的小 task**。每個 task 都有排程/啟動/序列化開銷,
  結果**開銷遠大於實際運算**——你會在 UI 看到一堆執行時間 <10ms 的 task。
- **大資料 200 又太少**:如果 shuffle 後有 100GB,切 200 份 → 每份 500MB,
  遠超過健康的 ~128MB,容易 **spill(溢寫磁碟)甚至 OOM**。

> 一句話:**200 是個沒有人幫你想過的預設值**。要嘛你手動調,要嘛交給 AQE 動態合併(本課後半)。

下面我們**故意**把 shuffle.partitions 調回 200,在小資料上跑,並計時、去 UI 數 task。
""")

nb.code("""
# 實測:同一個小查詢,shuffle.partitions = 8 vs 200 的差別
# 為了看「原始」分區行為,先關 AQE(否則 AQE 會自動把 200 合併掉,就看不到坑了)
spark.conf.set("spark.sql.adaptive.enabled", "false")

def time_query(label):
    t0 = time.time()
    # 一個很小的聚合:結果只有數十列(category 沒幾種)
    txn.groupBy("category").agg(F.avg("amount").alias("avg_amt")).collect()
    print(f"{label:>28}: {time.time() - t0:.3f}s")

spark.conf.set("spark.sql.shuffle.partitions", "8")
time_query("shuffle.partitions = 8")

spark.conf.set("spark.sql.shuffle.partitions", "200")
time_query("shuffle.partitions = 200")

spark.conf.set("spark.sql.shuffle.partitions", "8")     # 調回來
spark.conf.set("spark.sql.adaptive.enabled", "true")
print("\\n👉 去 UI 的 Stages 分頁:200 那次的 shuffle stage 會有 200 個 task,大多是空的、極短。")
""")

nb.note("在 UI 對照 8 vs 200 兩次查詢:各切出幾個 stage?shuffle stage 各有幾個 task?task 的中位耗時差多少?把數字記下來。")

nb.divider("2. repartition vs coalesce:最常被搞混的一對")

nb.md("""
## 2. `repartition` vs `coalesce`

這是**面試必考、實務天天用**的一對,務必分清楚。

### `repartition(n)` / `repartition(n, col)`
- **會 shuffle**:資料真的在 executor 之間重新分配。
- **可增可減**:要 8→200 或 200→8 都行。
- **產生均衡分區**:`repartition(n)` 用 round-robin 平均打散;`repartition(n, col)` 用該欄的 hash 分佈。
- 計畫裡會出現 **`Exchange RoundRobinPartitioning`**(無 col)或 **`Exchange hashpartitioning`**(有 col)。

### `coalesce(n)`
- **不 shuffle**:只是把「現有的相鄰 partition **合併**」在一起,不搬資料跨網路。
- **只能減、不能增**:給比現有多的數字**沒有效果**(不會增加)。
- **可能不均衡**:合併是就地做的,若原本分區大小不一,合併後也會不均。
- 計畫裡**沒有 `Exchange`**——這正是它便宜的原因。

先看兩者的 `getNumPartitions()` 與 `explain()` 差在哪。
""")

nb.code("""
# 先把資料切成較多分區,才好觀察「減少」的效果
base = txn.repartition(16)
print("base 分區數:", base.rdd.getNumPartitions())

rep = base.repartition(4)       # 會 shuffle
col = base.coalesce(4)          # 不 shuffle,直接合併
print("repartition(4) 分區數:", rep.rdd.getNumPartitions())
print("coalesce(4)   分區數:", col.rdd.getNumPartitions())

# 關鍵差別:coalesce 增不了分區
print("\\ncoalesce(64) 想從 16 增到 64 →", base.coalesce(64).rdd.getNumPartitions(), "(沒用,還是 16!)")
print("repartition(64) 想從 16 增到 64 →", base.repartition(64).rdd.getNumPartitions(), "(可以增)")
""")

nb.code("""
# 用 explain() 看計畫差別:repartition 有 Exchange,coalesce 沒有
print("=== repartition(4):注意 'Exchange RoundRobinPartitioning' = shuffle ===")
base.repartition(4).explain()

print("\\n=== coalesce(4):沒有 Exchange,只有 Coalesce 節點,便宜很多 ===")
base.coalesce(4).explain()
""")

nb.md("""
### 看懂上面的計畫
- `repartition(4)` 的計畫裡有 **`Exchange RoundRobinPartitioning(4)`**——`Exchange` 就是 shuffle 的記號。
  資料被寫入磁碟、走網路重分配,得到 **4 個大小均衡**的分區。
- `coalesce(4)` 的計畫**沒有 `Exchange`**,只有 `Coalesce 4`。它只是把現有分區在**同一個 task 內串接**讀取,
  沒有跨網路搬移——所以快,但**合併後分區可能不均**(例如原本 16 個大小不一的分區合成 4 個)。

### 各自適用時機(決策表)

| 情境 | 用哪個 | 為什麼 |
|------|--------|--------|
| 寫出前**減少檔案數**(例如 200→1 或 200→10) | **`coalesce`** | 不需要均衡,避免多花一次 shuffle |
| 要**增加**分區數(提高平行度) | **`repartition`** | coalesce 增不了 |
| 分區**嚴重不均**、需要重新均衡 | **`repartition`** | round-robin 打平 |
| 要**依 key 重分佈**(例如 join / 寫成分區表前) | **`repartition(n, col)`** | 依 hash 把相同 key 聚在一起 |
| filter 後資料剩很少、分區數過多且不均 | 看情況 | 少量減併用 coalesce;要均衡才用 repartition |

> ⚠️ 最常見的誤解:「我要減少輸出檔案數又**不想 shuffle**,所以用 `coalesce`」——方向對,
> 但若你 `coalesce(1)` 把上游**大量**資料全塞進 1 個分區,反而會害整條 pipeline 只剩 1 個 task 在跑(見踩坑區)。
""")

nb.code("""
# 觀察 coalesce 可能造成的「不均衡」:先做一個會產生傾斜分區的動作再 coalesce
# 這裡用 skewed_orders(key 傾斜)來 repartition by key,再 coalesce,看各分區筆數
orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
by_key = orders.repartition(8, "cust_key")          # 依 key 做 hash 分佈(相同 key 進同一分區)

# 用 spark_partition_id 看每個分區實際有多少列
dist = (by_key.withColumn("pid", F.spark_partition_id())
             .groupBy("pid").count().orderBy("pid"))
print("repartition(8, 'cust_key') 後各分區筆數(傾斜 key 會讓某分區特別大):")
dist.show()
""")

nb.divider("3. repartition(n, col) vs repartitionByRange(n, col)")

nb.md("""
## 3. hash 分佈 vs 範圍分佈

`repartition` 依 col 分佈時,有兩種策略:

- **`repartition(n, col)`**:用 **hash(col) % n** 決定分區。相同 key 一定進同一分區,
  分佈**打散**(不保證分區間有序)。適合:**join / groupBy 前把相同 key 聚在一起**、寫成 Hive 風格分區表前的重分佈。
- **`repartitionByRange(n, col)`**:用 col 的**值域範圍**切分(Spark 會抽樣估邊界)。
  分區之間是**有序**的(分區 0 的值都比分區 1 小)。適合:**排序輸出**、要讓每個輸出檔的 key 範圍不重疊
  (例如寫成按範圍分桶的檔案、供下游做 range query)。

> 注意:`repartitionByRange` 需要**抽樣**來決定邊界,且對相同值的邊界處理是近似的;
> 它保證的是「分區間有序」,不是「每個分區筆數完全相等」。
""")

nb.code("""
# 對比 hash 分佈 vs 範圍分佈:看每個分區裡 amount 的 min/max
byhash = (orders.repartition(4, "cust_key")
          .withColumn("pid", F.spark_partition_id())
          .groupBy("pid").agg(F.count("*").alias("cnt"),
                              F.min("amount").alias("min_amt"),
                              F.max("amount").alias("max_amt"))
          .orderBy("pid"))
print("=== repartition(4, 'cust_key')= hash 分佈:各分區的 amount 範圍會互相重疊 ===")
byhash.show()

byrange = (orders.repartitionByRange(4, "amount")
           .withColumn("pid", F.spark_partition_id())
           .groupBy("pid").agg(F.count("*").alias("cnt"),
                               F.min("amount").alias("min_amt"),
                               F.max("amount").alias("max_amt"))
           .orderBy("pid"))
print("=== repartitionByRange(4, 'amount')= 範圍分佈:各分區 amount 範圍幾乎不重疊、遞增 ===")
byrange.show()
""")

nb.md("""
### 看懂輸出
- **hash 分佈**:各分區的 `amount` min/max **互相重疊**——因為分區是依 `cust_key` 的 hash,不是 amount 的大小。
- **範圍分佈**:各分區的 `amount` 範圍**依序遞增、幾乎不重疊**——分區 0 是最小一段、分區 3 是最大一段。
  這正是為什麼「**要排序輸出 / 要 range-partitioned 檔案**」時用 `repartitionByRange`。

> 💡 `df.orderBy(col)`(全域排序)底層其實就是先做一次 range partition(讓分區間有序),再各分區內排序。
""")

nb.divider("4. partition 大小經驗法則:估算目標分區數")

nb.md("""
## 4. 一個 partition 該多大?

業界經驗法則:**每個 partition(shuffle 後)目標大約 128MB 上下**(常見區間 100–200MB)。
理由是要在兩個極端之間取平衡:

- **task 太小(分區太多)**:
  - 排程開銷:driver 要為每個 task 送出/追蹤,task 數上萬時 driver 本身變瓶頸。
  - **小檔問題**:寫出時每個分區一個檔,產生一堆幾 KB 的小檔,拖垮之後的讀取與 metadata。
- **task 太大(分區太少)**:
  - **OOM / spill**:單一 task 要把整個大分區塞進 executor 記憶體,裝不下就 spill 到磁碟(慢)甚至 OOM。
  - 平行度不足:分區數 < core 數時,有 core 在閒置。

### 怎麼估目標分區數?

```
目標分區數 ≈ ceil( 該階段要處理的資料量(bytes) / 目標分區大小(≈128MB) )
```

注意「資料量」指的是 **Spark 記憶體中的大小**(反序列化後),通常比 Parquet 落地檔大好幾倍
(Parquet 有壓縮 + 欄式編碼)。所以別直接拿磁碟檔大小除——要嘛實測、要嘛抓個 shuffle write 的量來估。
""")

nb.code("""
# 用「目標 128MB」反推目標分區數的小工具
def suggest_partitions(total_bytes, target_mb=128):
    import math
    target = target_mb * 1024 * 1024
    return max(1, math.ceil(total_bytes / target))

for gb in [1, 10, 100, 500]:
    total = gb * 1024**3
    print(f"{gb:>4} GB 資料 → 建議約 {suggest_partitions(total):>5} 個分區(每個 ~128MB)")

print("\\n經驗法則:算出來後,通常再對齊到『核心數的整數倍』,讓每一輪 task 都填滿 core。")
print("目前可用核心數(defaultParallelism) =", spark.sparkContext.defaultParallelism)
""")

nb.md("""
> ⚠️ 在**單機教學**環境資料很小,這些數字用不上——真正意義在真實叢集。
> 但心智模型要現在建立:**看到 shuffle stage,先問「shuffle 後的資料量 ÷ 128MB ≈ 多少分區?我設對了嗎?」**
>
> 而下半場要講的 **AQE,正是幫你把這件事自動化**——執行期看到真實資料量,再幫你把 200 個分區合併成剛好的數量。
""")

nb.divider("5. AQE:Adaptive Query Execution(Spark 4.x 預設開)")

nb.md("""
## 5. AQE 是什麼?為什麼它重要?

傳統 Spark 的執行計畫是**在跑之前**由 Catalyst 根據**靜態統計**(表大小估計等)一次定好的。
問題是:估計常常不準(尤其是 filter / join 之後的中間結果),於是計畫做出**次佳決策**。

**AQE(Adaptive Query Execution)** 的核心思想:**在每個 shuffle 邊界,拿到真實的執行期統計後,重新優化剩下的計畫。**
它在 Spark 3.0 引入,**Spark 3.2+ / 4.x 預設開啟(`spark.sql.adaptive.enabled=true`)**。

### AQE 三大能力

1. **動態合併 shuffle 分區(coalescing post-shuffle partitions)**
   - 你設了 `shuffle.partitions=200`,但 shuffle 後其實只有 20MB → AQE 自動把 200 個小分區**合併**成少數幾個,
     解決前面說的「小資料被 200 拖累」。
   - 相關 config:`spark.sql.adaptive.coalescePartitions.enabled`、`spark.sql.adaptive.advisoryPartitionSizeInBytes`(目標大小)。

2. **動態切換 join 策略(sort-merge join → broadcast join)**
   - 計畫階段以為某表很大 → 排了昂貴的 sort-merge join;執行期發現它其實很小(< broadcast 門檻)
     → AQE 改成 **broadcast join**,省掉一次大 shuffle。
   - 相關 config:`spark.sql.adaptive.autoBroadcastJoinThreshold`、`spark.sql.autoBroadcastJoinThreshold`。

3. **動態處理 skew join(資料傾斜)**
   - 某個 key 特別大(如第 13 課的 `'HOT'` key)→ 造成一個 task 特別慢。
     AQE 會把**過大的分區自動切成多個小分區**平行處理。
   - 相關 config:`spark.sql.adaptive.skewJoin.enabled`。**第 13 課會深入**,這裡先帶到。
""")

nb.code("""
# 列出與 AQE 相關的 config 目前值(用 spark.conf.get)
aqe_conf = [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.adaptive.coalescePartitions.minPartitionSize",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
    "spark.sql.adaptive.localShuffleReader.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
]
for k in aqe_conf:
    try:
        print(f"{k} = {spark.conf.get(k)}")
    except Exception as e:
        print(f"{k} = <未設定>")
""")

nb.md("""
### 能力 1 實測:動態合併 shuffle 分區

我們對**小資料**跑一個 shuffle 查詢,並把 `shuffle.partitions` 設成 200:
- **AQE 關**:輸出 partition = 200(200 個小 task,浪費)。
- **AQE 開**:AQE 把 200 個合併成少少幾個(接近 `advisoryPartitionSizeInBytes` 的目標),task 數大減。

用 `getNumPartitions()` 直接看合併結果,並計時對比。
""")

nb.code("""
# 動態合併分區:同一查詢,AQE off vs on 的輸出分區數 + 耗時
spark.conf.set("spark.sql.shuffle.partitions", "200")

def run_agg():
    return txn.groupBy("category").agg(F.avg("amount").alias("a"), F.sum("quantity").alias("q"))

# --- AQE 關 ---
spark.conf.set("spark.sql.adaptive.enabled", "false")
t0 = time.time()
r_off = run_agg()
n_off = r_off.rdd.getNumPartitions()      # 觸發執行以得到分區數
_ = r_off.collect()
print(f"AQE 關:輸出分區數 = {n_off:>3}  耗時 {time.time()-t0:.3f}s  ← 200 個小分區")

# --- AQE 開 ---
spark.conf.set("spark.sql.adaptive.enabled", "true")
t0 = time.time()
_ = run_agg().collect()
print(f"AQE 開:耗時 {time.time()-t0:.3f}s  ← AQE 動態合併,實際 task 數大減(見 UI)")

spark.conf.set("spark.sql.shuffle.partitions", "8")
print("\\n👉 UI 的 SQL 分頁:AQE 那次的計畫頂端會標 'AdaptiveSparkPlan',且 shuffle 後接一個 'CustomShuffleReader'(合併分區)。")
""")

nb.code("""
# 用 explain() 看 AQE 的計畫長相:頂層是 AdaptiveSparkPlan,isFinalPlan=false(執行後才定型)
spark.conf.set("spark.sql.adaptive.enabled", "true")
print("=== AQE 開:計畫頂層 'AdaptiveSparkPlan isFinalPlan=false' ===")
run_agg().explain()

spark.conf.set("spark.sql.adaptive.enabled", "false")
print("\\n=== AQE 關:一般的靜態計畫,沒有 AdaptiveSparkPlan 包住 ===")
run_agg().explain()

spark.conf.set("spark.sql.adaptive.enabled", "true")
""")

nb.md("""
### 看懂 `AdaptiveSparkPlan isFinalPlan=false`
- AQE 開啟時,`explain()`(未執行)頂層會包一層 **`AdaptiveSparkPlan isFinalPlan=false`**。
  `isFinalPlan=false` 表示:**這只是初始計畫,還沒定型**——Spark 會在執行時、每過一個 shuffle 邊界,
  根據真實統計改寫下面的子計畫。
- 只有**真的跑完之後**,你在 **Spark UI 的 SQL 分頁**看到的計畫圖才是 `isFinalPlan=true` 的最終版
  (可能出現 `CustomShuffleReader`/`AQEShuffleRead` 這種合併分區的節點,或 join 從 SortMerge 變成 BroadcastHashJoin)。
- **所以看 AQE 的真正效果,要去 UI 看執行後的最終計畫,`explain()` 只給你初始計畫。**
""")

nb.md("""
### 能力 2 實測:動態切換 join 策略(sort-merge → broadcast)

`transactions`(20 萬)join `customers`(5001,小表)。理論上小表可以 broadcast,省掉大 shuffle。
我們把「自動 broadcast 門檻」關掉(設 -1),強迫用 sort-merge join;然後靠 AQE 在執行期發現小表夠小、自動改成 broadcast。
""")

nb.code("""
customers = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")
# transactions 沒有 cust_key;我們用 orders(有 cust_key)來 join customers 更貼切
big = orders                       # 30 萬,有 cust_key
small = customers                  # 5001,小維度表

# 關掉靜態自動 broadcast,強迫計畫階段選 sort-merge join
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

spark.conf.set("spark.sql.adaptive.enabled", "false")
print("=== AQE 關 + 關閉自動 broadcast:應為 SortMergeJoin(兩邊都要 shuffle,貴)===")
big.join(small, "cust_key").explain()

spark.conf.set("spark.sql.adaptive.enabled", "true")
print("\\n=== AQE 開:初始計畫仍是 SortMerge,但執行期 AQE 會視統計改成 Broadcast(去 UI 看最終計畫)===")
big.join(small, "cust_key").explain()
""")

nb.code("""
# 實際執行兩者並計時:AQE 通常會在執行期把小表 broadcast 掉,省一次 shuffle
def run_join():
    return big.join(small, "cust_key").groupBy("segment").agg(F.sum("amount").alias("total")).collect()

spark.conf.set("spark.sql.adaptive.enabled", "false")
t0 = time.time(); run_join(); print(f"AQE 關(強制 SortMerge):{time.time()-t0:.3f}s")

spark.conf.set("spark.sql.adaptive.enabled", "true")
t0 = time.time(); run_join(); print(f"AQE 開(可能改 Broadcast):{time.time()-t0:.3f}s")

# 還原設定
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))  # 還原成 10MB 預設
print("\\n👉 UI 的 SQL 分頁比對兩次 join 的最終計畫:一個是 SortMergeJoin(有兩個 Exchange),")
print("   另一個 AQE 版可能是 BroadcastHashJoin(小表被廣播,少一個大 shuffle)。")
""")

nb.md("""
### 能力 3:動態處理 skew join(先帶到,第 13 課深入)

當 join 的某個 key 極度傾斜(例如 `skewed_orders` 裡某個 `cust_key` 佔了 70%),
sort-merge join 會把該 key 的所有資料塞進**同一個 task**,造成「99 個 task 秒殺、1 個 task 跑十分鐘」的長尾。

AQE 的 **skew join 處理**(`spark.sql.adaptive.skewJoin.enabled=true`,預設開)會:
偵測到某分區明顯過大(> 中位數 × `skewedPartitionFactor` 且 > 門檻)→ **把該大分區切成多個子分區**,
讓它們平行處理,消掉長尾。

> 這是**第 13 課(資料傾斜)**的主角,那裡會用 `skewed_orders` 完整示範「傾斜長什麼樣、AQE 怎麼救、salting 手動解法」。
> 這裡你只要記住:**AQE 的第三招是自動切開傾斜分區。**
""")

nb.divider("6. 踩坑與最佳實務")

nb.md("""
## 6. 踩坑(⚠️)

> ⚠️ **小資料被 200 個分區拖累**
> shuffle 後只有幾 MB,卻硬切 200 份 → 200 個近乎空的小 task,排程開銷 >> 運算。
> 解法:調小 `spark.sql.shuffle.partitions`,或**信任 AQE 的動態合併**(預設就會幫你併)。

> ⚠️ **`coalesce(1)` 害死整條 pipeline**
> 為了「輸出成一個檔」而 `df.coalesce(1).write...`——但 coalesce 不 shuffle,它會讓**上游整條**
> 都收斂到 1 個 task 執行(因為分區數往前傳染),等於**放棄所有平行度**,大資料下極慢甚至 OOM。
> 若真要單檔又想保留上游平行度,用 **`repartition(1)`**(多一次 shuffle 但上游仍平行),或寫多檔後在外部合併。

> ⚠️ **不必要的 `repartition`(多花一次 shuffle)**
> 在已經分佈良好的資料上又 `repartition`,或在 groupBy/join 前後亂加 repartition,
> 都是白白多一次昂貴 shuffle。動之前先 `explain()` 數 `Exchange`。

> ⚠️ **把 `coalesce` 當成「能減少檔案又不 shuffle」的萬用解**
> 方向對(coalesce 確實不 shuffle),但代價是**可能不均衡 + 可能扼殺上游平行度**。
> 「減檔案數」是對的用途,但要小心 `coalesce(1)`;需要均衡就得用 `repartition`(接受那次 shuffle)。

> ⚠️ **以為 `explain()` 就能看到 AQE 的效果**
> AQE 開啟時 `explain()` 給的是 `isFinalPlan=false` 的**初始**計畫,看不到合併/改 join 的結果。
> **真正的最終計畫要去 Spark UI 的 SQL 分頁看**(執行後)。
""")

nb.md("""
## 💼 面試會問

- **`repartition` vs `coalesce` 差在哪?**
  repartition 會 shuffle、可增可減、產生均衡分區(可依 col 做 hash 分佈);
  coalesce 不 shuffle、只能減、就地合併故可能不均。減檔案數用 coalesce,增分區/均衡/依 key 重分佈用 repartition。
  但 `coalesce(1)` 會扼殺上游平行度,要小心。

- **`spark.sql.shuffle.partitions` 預設 200,為何常要調?**
  200 是一體適用的靜態值。小資料時 200 個空分區的排程開銷 >> 運算;大資料時 200 又太少,每分區過大而 spill/OOM。
  經驗法則是讓每個 shuffle 分區 ≈128MB,或直接交給 AQE 動態合併。

- **AQE 解決什麼問題?三招是什麼?**
  解決「計畫在執行前用不準的靜態統計做次佳決策」的問題。三招:
  (1) 動態合併 shuffle 分區(治小分區太多);
  (2) 動態把 sort-merge join 改成 broadcast join(治高估表大小);
  (3) 動態切開傾斜分區處理 skew join(治長尾)。Spark 3.2+/4.x 預設開。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:感受 shuffle.partitions 的影響(去 UI 對照)**

對 `../data/transactions.csv` 跑「依 `category` 分組算平均 `amount`」這個小查詢。
先 `spark.conf.set("spark.sql.adaptive.enabled", "false")`(關 AQE 才看得到原始行為),
分別在 `shuffle.partitions = 4` / `50` / `200` 下:
1. 用 `time.time()` 記錄耗時。
2. 用 `.rdd.getNumPartitions()` 看輸出分區數。
3. 去 UI 的 Stages 分頁,數 shuffle stage 的 task 數與 task 耗時分佈。

哪個設定最快?200 那次多出來的時間花在哪?
""", starter="""df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
spark.conf.set("spark.sql.adaptive.enabled", "false")   # 先關 AQE

import time
for n in [4, 50, 200]:
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    # 你的計時 + getNumPartitions
    pass

spark.conf.set("spark.sql.adaptive.enabled", "true")    # 記得開回來
""")

nb.exercise("""
**練習 2:repartition vs coalesce 的計畫與檔案數**

1. 讀入 transactions,`repartition(20)`,再分別 `coalesce(4)` 與 `repartition(4)`。
   用 `explain()` 確認:哪個有 `Exchange`?哪個沒有?
2. 把兩者各自 `.write.mode("overwrite").parquet(...)` 到 `/tmp/`,
   用 `os.listdir` 數輸出的 `part-*.parquet` 檔案數(應各為 4)。
3. 用 `spark_partition_id()` 比較兩者各分區的**筆數是否均衡**——coalesce 版會不會比較不均?
""", starter="""import os
df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv").repartition(20)
# 1) explain 對比
# 2) 寫出後數檔案數
# 3) 用 F.spark_partition_id() 看均衡度
""")

nb.note("把練習 1、2 觀察到的『UI 上 task 數 / 耗時 / 均衡度』數字記下來,這是你未來調校的直覺來源。")

nb.exercise("""
**練習 3(進階):開/關 AQE 跑 join,對照最終計畫**

用 `skewed_orders`(有 `cust_key`)join `customers`,再 `groupBy("segment")` 加總 `amount`。
1. 先 `spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")` 關掉靜態 broadcast。
2. AQE 關 vs 開 各跑一次,`time.time()` 計時。
3. **去 UI 的 SQL 分頁**比對兩次的**最終計畫**:一個是 `SortMergeJoin`(兩個 Exchange),
   AQE 版是否變成 `BroadcastHashJoin`?stage 數少了幾個?
4. 加碼:把 `spark.sql.adaptive.advisoryPartitionSizeInBytes` 調小(如 `"1m"`)再跑聚合,
   觀察 AQE 合併後的分區數有沒有變多。
""", starter="""orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
customers = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
# 你的作答:AQE off/on 各跑一次 + 計時 + 去 UI 對照最終計畫
""")

nb.note("AQE 開/關 的 join,在 UI 看到的最終計畫差在哪?你能只看計畫圖就說出『這裡少了一個 shuffle』嗎?")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 平行度 | ≈ min(partition 數, core 數);1 partition → 1 task → 1 core |
| shuffle.partitions | shuffle 後的分區數,**預設 200**;小資料嫌多、大資料嫌少 |
| `repartition(n)` | **會 shuffle**、可增可減、**均衡**;計畫有 `Exchange RoundRobin` |
| `repartition(n, col)` | 依 col **hash 分佈**,相同 key 同分區;join/groupBy 前用 |
| `repartitionByRange(n, col)` | 依值域**範圍分佈**,分區間有序;**排序輸出**用 |
| `coalesce(n)` | **不 shuffle**、**只能減**、可能不均;`Coalesce` 無 Exchange |
| 減檔案數 | 用 `coalesce`(小心 `coalesce(1)` 扼殺上游平行度) |
| 增分區/均衡 | 用 `repartition` |
| partition 大小 | 目標 ≈128MB;分區數 ≈ ceil(資料量 / 128MB),對齊核心數倍數 |
| AQE 開關 | `spark.sql.adaptive.enabled`(4.x 預設 true) |
| AQE 三招 | 合併 shuffle 分區 / SortMerge→Broadcast / 切開 skew 分區 |
| AQE 目標分區大小 | `spark.sql.adaptive.advisoryPartitionSizeInBytes` |
| AQE 計畫記號 | `AdaptiveSparkPlan isFinalPlan=false`;最終計畫去 UI 看 |
| 看 shuffle | `explain()` 數 `Exchange`;效果去 UI 的 SQL 分頁 |

## 📖 延伸閱讀
- Performance Tuning(官方):https://spark.apache.org/docs/latest/sql-performance-tuning.html
- Adaptive Query Execution:https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution
- 關鍵字:`spark.sql.adaptive.*`、`advisoryPartitionSizeInBytes`、`CustomShuffleReader`、`spark_partition_id`
- 下一課:`12_join_strategies` —— broadcast / sort-merge / shuffle-hash join 怎麼選,以及 AQE 幫你選的邊界。
- 相關:`13_data_skew` —— skew join 的完整解法(AQE skewJoin + salting)。
""")

nb.save("../notebooks/11_partitioning_aqe.ipynb")
