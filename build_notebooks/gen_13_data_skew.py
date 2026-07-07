from nbhelper import NB

nb = NB(title="第 13 課:資料傾斜(Data Skew)辨識與處理")

nb.md("""
# 第 13 課:資料傾斜(Data Skew)辨識與處理 🔥

歡迎來到效能調校階段最硬、也最常考的一課。**資料傾斜(data skew)**是 Spark 實戰
與面試的必考題:一個作業明明資料量不大,卻卡在某個 stage 動不了、甚至 OOM,十之八九是傾斜。

這一課我們會**親手製造一份傾斜資料**,學會用兩條路(Spark UI + 程式)辨識它,先量一個
**baseline**,再用四種手法(AQE skew join、salting 加鹽、broadcast、hot key 分離)逐一修復,
並且每一步都回到 **Spark UI(localhost:4040)**對照觀察。核心心法只有一句:

> **先量測、再對症下藥、每一步都用 UI 驗證。**
""")

nb.md("""
## 學習目標
- 說得出**什麼是資料傾斜、為什麼致命**(straggler、OOM、spill、stage 時間 = 最慢 task 時間)。
- 用**兩條路**辨識傾斜:Spark UI 的 Summary Metrics(max vs median 比值)/ 程式看 key 分佈。
- 建立**量測基準(baseline)**:關掉 AQE skew join 跑一次傾斜 join,記錄最慢 task 時間與 shuffle 大小。
- 掌握四種解法並知道**各自的適用條件與優缺點**:
  1. **AQE skew join** —— 執行期自動切分大分區。
  2. **Salting(加鹽)** —— 手動把 hot key 打散,最通用、最需要理解。
  3. **Broadcast 小表** —— 一邊夠小就沒 shuffle、沒 skew,最省事。
  4. **Hot key 分離(isolated join)** —— 把 HOT 抽出來單獨處理,其餘走正常路。
- 能對同一個 join,開關 config 前後**比較 Spark UI 的 task 分佈差異**。
""")

nb.md("""
## 先修 / 前置
- 先讀完 **第 01 課(shuffle / partition)**、**第 03 課(join 策略:SMJ vs BHJ)**、
  **第 10 課(讀懂 Spark UI)**、**第 12 課(AQE 基礎)**。傾斜問題全都發生在 **shuffle** 之後。
- 需要資料檔:
  - `../data/skewed_orders.csv` —— 事實表(30 萬列):`order_id, cust_key, amount`。
    其中 `cust_key='HOT'` 約佔 **70%(約 21 萬列)**,其餘是 `C1、C2…` 均勻的小 key。
  - `../data/customers.csv` —— 維度表(5001 列):`cust_key, segment`(含 `'HOT'` 這個 key)。
- 全程請開著 **Spark UI:http://localhost:4040** 的 **Stages** 分頁。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# 本課會反覆開關 AQE / skewJoin / autoBroadcast,所以先建好 session,之後用 spark.conf.set 動態切換。
spark = (
    SparkSession.builder
    .appName("SparkNotes-第13課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")     # 單機資料小,分區數設 8 方便觀察
    .config("spark.sql.adaptive.enabled", "true")    # 先開 AQE(等一下會動態切換 skewJoin)
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 1. 資料傾斜:少數 task 扛下大部分資料

回顧第 01 課:`groupBy` / `join` 這類 **wide transformation** 會觸發 **shuffle**,把**相同 key**
的資料搬到**同一個 partition**、由**同一個 task** 處理。如果 key 的分佈很不均勻——某個 key(例如
`'HOT'`)佔了 70% 的資料——那麼負責它的那**一個 task** 就得處理 70% 的資料,其他 task 幾乎在放假。

```
理想(均勻):每個 task 資料量差不多,一起結束
  task0 ▓▓▓▓
  task1 ▓▓▓▓
  task2 ▓▓▓▓
  task3 ▓▓▓▓        ← stage 很快結束

傾斜(HOT 佔 70%):一根特別長,其他都在等它
  task0 ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓  ← HOT,straggler(拖油瓶)
  task1 ▓
  task2 ▓
  task3 ▓          ← stage 時間 = 最慢 task 時間,前面全白等
```

### 為什麼致命
- **stage 的完成時間 = 最慢那個 task 的時間**。只要有一個 straggler,整個 stage(甚至整個 job)就被它拖住。
- **資源浪費**:其他 core 早就跑完在閒置,叢集利用率極低。
- **OOM / spill**:那個 task 要把該 key 的所有資料塞進單一 executor 的記憶體,常常爆掉(OutOfMemory)
  或被迫 **spill**(溢寫到磁碟),又更慢。
- **加機器沒用**:傾斜是「單一 key 塞在單一 task」,再多 executor 也分不掉那一顆 key —— 這是新手最大的誤解。

> 傾斜的本質:**平行度失效**。你有 8 個 core,但真正的工作全擠在 1 個 task 上,等於退化成單執行緒。
""")

nb.md("""
## 2. 先看清楚敵人:key 的分佈

要處理傾斜,第一步永遠是**看 key 的分佈**。我們讀進事實表 `skewed_orders`,用最直接的
`groupBy(key).count().orderBy(desc)` 印出來 —— 你會看到 `HOT` 一枝獨秀。
""")

nb.code("""
# 讀事實表與維度表(用 inferSchema 讓 amount 變 double)
orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
customers = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")

print("orders 筆數:", orders.count())        # 約 30 萬
print("customers 筆數:", customers.count())  # 5001
orders.printSchema()
customers.printSchema()
orders.show(5)
""")

nb.code("""
# 看 cust_key 的分佈:HOT 遠大於其他 key,這就是傾斜的來源
dist = orders.groupBy("cust_key").count().orderBy(F.desc("count"))
dist.show(10)

total = orders.count()
hot = orders.filter(F.col("cust_key") == "HOT").count()
print(f"HOT 佔比:{hot/total:.1%}(HOT {hot} 列 / 全部 {total} 列)")
print("→ 一個 key 就吃掉約七成資料,shuffle 後負責 HOT 的那個 task 會變成 straggler")
""")

nb.md("""
### 解讀
- `HOT` 大約 21 萬列,其餘 `C1、C2…` 每個只有幾十列 —— 這是典型的**單一 hot key** 傾斜。
- 真實世界的 hot key 常是:`null`/未知值、預設值(如 `guest`、`0`)、超大客戶、熱門商品、某個爆量的日期。
- **重點**:傾斜的判準不是「key 很多」,而是「**少數 key 的資料量遠大於其他**」。
""")

nb.md("""
## 3. 辨識傾斜的兩條路

### 路一:Spark UI(排障現場最常用)
跑完一個有 shuffle 的作業後,到 **Stages** 分頁 → 點進那個 shuffle stage:
- **Summary Metrics** 表格看 **Duration / Shuffle Read Size** 這幾列的分位數:
  比較 **Max** 與 **Median(50th percentile)**。
  - 均勻:`Max ≈ Median`(比值接近 1)。
  - 傾斜:**`Max` 遠大於 `Median`**(比值 5x、10x、甚至上百倍)—— 這就是傾斜的鐵證。
- **Event Timeline**:會看到**一根特別長的 bar**(那個 straggler task),其餘又短又早結束。
- 也常伴隨那個 task 有大量 **Spill (Memory/Disk)**。

> 💡 記一個順手的體檢指標:**skew ratio = max task duration / median task duration**。
> 大於約 **5** 就值得處理;搭配「該 task 資料量也遠大於中位數」更確定。

### 路二:程式(事前診斷 / 自動化)
- 最直接:`groupBy(key).count().orderBy(desc)`(剛剛做的)。
- 或用分位數量化不均勻程度(下一個 cell)。
""")

nb.code("""
# 用程式量化傾斜程度:比較「每個 key 的列數」的 max 與 median
key_counts = orders.groupBy("cust_key").count()

stats = key_counts.select(
    F.max("count").alias("max_rows"),
    F.expr("percentile_approx(count, 0.5)").alias("median_rows"),
    F.avg("count").alias("avg_rows"),
).first()

ratio = stats["max_rows"] / stats["median_rows"]
print(f"最大 key 列數 max   = {stats['max_rows']}")
print(f"中位數      median = {stats['median_rows']}")
print(f"平均        avg    = {stats['avg_rows']:.1f}")
print(f"skew ratio (max/median) = {ratio:.1f}  → 遠大於 5,確定傾斜")
print("這正對應 Spark UI 裡 Summary Metrics 的 Max vs Median")
""")

nb.md("""
### 為什麼要看 **max / median** 而不是 **max / avg**?
- 傾斜時 **avg 會被 hot key 拉高**,失去代表性;**median(中位數)**才反映「大多數 task 的真實負載」。
- Spark UI 的 Summary Metrics 給你 Min / 25th / **Median** / 75th / Max,就是要你做這個比較。
- 這個習慣請刻進肌肉記憶:**看到 stage 慢,先去看 Max vs Median。**
""")

nb.divider("4. 基準量測(Baseline):傾斜的 join 有多慢")

nb.md("""
## 4. 先建立 baseline —— 沒有量測就沒有調校

我們要 join `orders`(事實)與 `customers`(維度)取得 `segment`,再依 segment 彙總金額。
為了**看見傾斜**,這一節刻意製造「最糟情況」:

1. **關掉 AQE skew join**(`spark.sql.adaptive.skewJoin.enabled=false`):不讓 Spark 自動幫忙切分。
2. **關掉自動 broadcast**(`spark.sql.autoBroadcastJoinThreshold=-1`):

   > ⚠️ **關鍵**:`customers` 只有 5001 列、非常小,Spark 預設會**自動 broadcast** 它,
   > 變成 **Broadcast Hash Join** —— 那樣**根本不會 shuffle、也就不會有 skew**!
   > 為了示範傾斜的 **Sort-Merge Join**,必須先把 autoBroadcast 關掉,強制走 shuffle join。
   > (這其實就埋了**解法 3** 的伏筆:一邊夠小時,broadcast 是最省事的解。)

跑完請**務必去 UI** 記下這個 baseline 的:最慢 task 時間、Max/Median 比值、shuffle read 大小。
""")

nb.code("""
import time

# --- 製造最糟情況:關掉 AQE skewJoin + 關掉自動 broadcast,強制走會傾斜的 Sort-Merge Join ---
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")   # 不讓 AQE 自動切分大分區
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")     # 禁止自動 broadcast,強制 shuffle join

baseline = (orders.join(customers, on="cust_key", how="inner")
                  .groupBy("segment")
                  .agg(F.sum("amount").alias("total_amount"),
                       F.count("*").alias("n")))

print("=== 執行計畫:應該看到 SortMergeJoin + Exchange(shuffle),沒有 BroadcastHashJoin ===")
baseline.explain()
""")

nb.code("""
# 計時 baseline:用 count() 觸發 action(也可改 .write.format("noop").mode("overwrite").save() 純測 shuffle)
t0 = time.time()
baseline.count()
print(f"[BASELINE] 傾斜 join 耗時:{time.time() - t0:.2f} 秒")
print("→ 現在去 UI 的 Stages 分頁:")
print("   1) 找那個 SortMergeJoin 前的 shuffle stage")
print("   2) 看 Summary Metrics 的 Duration/Shuffle Read:Max 是不是遠大於 Median?")
print("   3) 看 Event Timeline:是不是有一根特別長的 task(HOT)?有沒有 spill?")
print("   把這些數字記下來,當作後面每個解法的比較基準。")
""")

nb.md("""
### 你在 UI 應該看到的 baseline 現象
- shuffle stage 的 **8 個 task 裡,只有 1 個特別久**(它拿到了整包 HOT),其餘秒殺結束。
- Summary Metrics 的 **Max Duration / Shuffle Read** 遠大於 Median。
- Event Timeline 一根長 bar;那個 task 可能有 **Spill**。
- 這就是「stage 時間 = 最慢 task 時間」的活生生示範。記住這個總時間,接著我們來修它。
""")

nb.note("把 baseline 的數字寫在這:總耗時、最慢 task 時間、Max/Median 比值、shuffle read 大小、有沒有 spill。後面每個解法都回來和它比。")

nb.md("""
## 5. 解法 1:AQE Skew Join —— 讓 Spark 執行期自動切分

**AQE(Adaptive Query Execution)**在**執行期**能拿到每個 shuffle 分區的**實際大小**。
開啟 `spark.sql.adaptive.skewJoin.enabled=true` 後,它會偵測「異常大」的分區並**自動把它切成多個子分區**
平行處理(對應到 join 另一邊則複製那段資料),把一個 straggler 拆成好幾個正常大小的 task。

### 判定「異常大」的兩個條件(要**同時**成立)
- `spark.sql.adaptive.skewJoin.skewedPartitionFactor`(預設 **5.0**):
  分區大小 > **median × factor** 才算 skew。
- `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes`(預設 **256MB**):
  且分區大小 > 這個絕對門檻才算 skew。

> ⚠️ 單機教學資料才幾十 MB,**遠小於 256MB 的絕對門檻**,AQE 可能「看不到」傾斜而不作用。
> 為了在本機示範得到效果,下面把門檻**調很小**(真實叢集請用預設或依資料量調)。
> 這也帶出一個實務點:**AQE skew join 對「絕對量很大」的分區才觸發**,小資料它會略過。
""")

nb.code("""
# --- 開啟 AQE skew join,並把門檻調小以便在單機小資料上示範 ---
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1m")  # 單機示範用,真實叢集用預設 256m
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # 維持禁止 broadcast,才看得到 skew join 效果

aqe_join = (orders.join(customers, on="cust_key", how="inner")
                  .groupBy("segment")
                  .agg(F.sum("amount").alias("total_amount"),
                       F.count("*").alias("n")))
print("=== 計畫(AQE 是執行期優化,靜態 explain 不一定看得出;真正差異在 UI)===")
aqe_join.explain()
""")

nb.code("""
# 計時:和 baseline 比較
t0 = time.time()
aqe_join.count()
print(f"[AQE skewJoin=ON] 耗時:{time.time() - t0:.2f} 秒(對比 baseline)")
print("→ 去 UI 看差異:")
print("   * SQL 分頁的計畫節點,SortMergeJoin 上可能標記 'isSkew=true' / 有額外的 skew 分區切分。")
print("   * Stages 的 task 數變多、Max 與 Median 差距縮小(那根長 bar 被切成幾根短的)。")
""")

nb.md("""
### 解讀與取捨
- **優點**:幾乎零改動,設個 config 就好;對 sort-merge join 的傾斜很有效。
- **限制**:
  - 只處理 **join** 造成的傾斜(`groupBy` 聚合傾斜不歸它管)。
  - 要**絕對門檻(256MB)以上**的分區才觸發 —— 小資料無感。
  - 對**極度傾斜**的單一超大 key,切分後每塊可能還是偏大,效果有天花板 → 這時要 salting。
- **先試這個**:大多數 join 傾斜,開 AQE skew join 就解決了,這是 CP 值最高的第一招。
""")

nb.divider("6. 解法 2:Salting 加鹽(最通用、最需理解)")

nb.md("""
## 6. 解法 2:Salting(加鹽)—— 手動把 hot key 打散

當 AQE 不夠力、或你要對**聚合**去傾斜時,**salting** 是最通用的武器,也是面試最愛問的。

### 原理
把一個 hot key 拆成 `N` 個「假 key」,讓它能分散到 `N` 個 task:
1. **事實表**:對每一列加一個隨機 `salt ∈ [0, N)`,原本都是 `HOT` 的列,現在變成
   `HOT-0, HOT-1, …, HOT-(N-1)`,均勻分散。
2. **維度表**:因為事實表的 key 被「加了尾碼」,維度表必須**展開成 N 份**(每個 salt 值一份),
   否則 `HOT-3` 找不到對應的維度列 → **漏 join**。
3. **join on `(cust_key, salt)`**:相同原 key + 相同 salt 才配對。
4. **join 後依原 key 彙總**:把打散的結果**收回**成原本的 key。

```
事實表(orders)            維度表(customers)展開 ×N
 HOT ─┐  加 salt         HOT ─┬─ HOT,salt=0
 HOT ─┤  ──────►  HOT,0        ├─ HOT,salt=1
 HOT ─┤          HOT,1         ├─ HOT,salt=2
 HOT ─┘          HOT,2   ...   └─ HOT,salt=N-1
                 ...
 join on (cust_key, salt) → HOT 的工作被分散到 N 個 task → 不再有 straggler
 最後 groupBy 原 cust_key / segment 收斂回來
```

> 核心口訣:**事實表加鹽、維度表展開、join 帶 salt、最後彙總收回。** 四步缺一不可。
""")

nb.code("""
# --- Salting 手把手 ---
SALT_N = 8   # 把每個 key 打散成 8 份(通常和平行度/核心數同數量級)

# 維持禁止 broadcast + 關掉 AQE skewJoin,才能公平比較「純 salting」的效果
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "false")

# 步驟 1:事實表加鹽 —— 每列給一個 [0, SALT_N) 的隨機整數
orders_salted = orders.withColumn("salt", (F.rand() * SALT_N).cast("int"))
orders_salted.show(5)
print("加鹽後,原本都是 HOT 的列,salt 會平均分佈在 0..7")
orders_salted.filter(F.col("cust_key") == "HOT").groupBy("salt").count().orderBy("salt").show()
""")

nb.code("""
# 步驟 2:維度表展開成 N 份 —— 用 explode(array(0..N-1)) 幫每個 cust_key 複製出 salt=0..N-1
salt_array = F.array([F.lit(i) for i in range(SALT_N)])
customers_exploded = customers.withColumn("salt", F.explode(salt_array))

print("展開前 customers 列數:", customers.count())
print(f"展開後列數(應為 ×{SALT_N}):", customers_exploded.count())
customers_exploded.filter(F.col("cust_key") == "HOT").orderBy("salt").show()
""")

nb.code("""
# 步驟 3:join on (cust_key, salt) —— 現在 HOT 被拆成 HOT×8,分散到多個 task
# 步驟 4:join 後依「原 key / segment」彙總,把打散的結果收回
salted_join = (orders_salted.join(customers_exploded, on=["cust_key", "salt"], how="inner")
                            .groupBy("segment")
                            .agg(F.sum("amount").alias("total_amount"),
                                 F.count("*").alias("n")))

t0 = time.time()
salted_join.count()
print(f"[SALTING N={SALT_N}] 耗時:{time.time() - t0:.2f} 秒(對比 baseline)")
salted_join.show()
print("→ 去 UI:那個 join 前的 shuffle stage,task 負載應該變均勻了(Max 逼近 Median,長 bar 消失)")
""")

nb.code("""
# 驗證正確性:salting 的結果必須和「不加鹽的正確答案」完全一致(否則就是漏 join 或沒彙總回來)
truth = (orders.join(customers, on="cust_key", how="inner")
               .groupBy("segment")
               .agg(F.sum("amount").alias("total_amount"),
                    F.count("*").alias("n")))
print("正確答案(未加鹽):")
truth.orderBy("segment").show()
print("Salting 結果:")
salted_join.orderBy("segment").show()
print("兩者列數是否一致:", truth.count() == salted_join.count(), "→ 應為 True")
""")

nb.md("""
### 進階:只對 hot key 加鹽(避免小 key 被過度切分)

上面對**所有** key 都加鹽,缺點是:那些本來就均勻的小 key(`C1、C2…`)也被切成 8 份,產生**過多小 task**,
而且維度表整張**膨脹 N 倍**。更精緻的做法是 **只 salt hot key,其餘正常 join,最後 union**:

- **hot 部分**:只對 `HOT` 加鹽 + 展開維度表(僅 HOT 那列)→ salted join。
- **cold 部分**:其餘 key 走**普通 join**(不加鹽,維度表不膨脹)。
- 兩邊 `union` 起來,再彙總。

這樣「打散」的成本只花在真正需要的 hot key 上。程式碼如下(概念示範,實務可依你的 hot key 清單調整)。
""")

nb.code("""
# --- 只對 HOT 加鹽,其餘正常 join,最後 union(進階手法)---
hot_keys = ["HOT"]   # 實務上先用第 2 節的分佈分析找出 hot key 清單

is_hot = F.col("cust_key").isin(hot_keys)

# (A) hot 部分:事實表只對 HOT 加鹽
orders_hot = orders.filter(is_hot).withColumn("salt", (F.rand() * SALT_N).cast("int"))
# 維度表只展開 HOT 那幾列
cust_hot = (customers.filter(F.col("cust_key").isin(hot_keys))
                     .withColumn("salt", F.explode(F.array([F.lit(i) for i in range(SALT_N)]))))
hot_joined = orders_hot.join(cust_hot, on=["cust_key", "salt"], how="inner").drop("salt")

# (B) cold 部分:其餘 key 走普通 join,維度表不膨脹
orders_cold = orders.filter(~is_hot)
cust_cold = customers  # 不展開
cold_joined = orders_cold.join(cust_cold, on="cust_key", how="inner")

# (C) union 後彙總
combined = (hot_joined.select("segment", "amount")
            .union(cold_joined.select("segment", "amount"))
            .groupBy("segment")
            .agg(F.sum("amount").alias("total_amount"), F.count("*").alias("n")))

t0 = time.time()
combined.count()
print(f"[只 salt HOT + union] 耗時:{time.time() - t0:.2f} 秒")
print("列數與正確答案一致:", combined.count() == truth.count())
""")

nb.md("""
### Salt 數 `N` 怎麼選?
- **太小**:hot key 還是太大,傾斜沒解掉(退化回 baseline)。
- **太大**:小 key 被過度切分產生一堆小 task、維度表膨脹 N 倍、shuffle 變多 —— 反而變慢。
- **經驗值**:讓「hot key 切分後每塊的大小 ≈ 其他正常分區大小」。常見從
  **核心數 / 目標平行度的同數量級**起跳(例如 `spark.sql.shuffle.partitions` 附近),再依 UI 微調。
- **最佳解通常是「只 salt hot key」**:成本只花在需要的地方。
""")

nb.md("""
## 7. 解法 3:Broadcast 小表 —— 沒 shuffle 就沒 skew

回到第 4 節埋的伏筆:傾斜發生在 **shuffle**。如果 join 的**一邊夠小**(能放進每個 executor 的記憶體),
就用 **Broadcast Hash Join**:把小表**複製**到每個 executor,大表**原地**逐分區 join —— **完全不 shuffle 大表**。
沒有 shuffle,自然**沒有 skew**。這是「一邊小」時**最省事**的解。

- 用 `F.broadcast(小表)` 明示,或靠 `spark.sql.autoBroadcastJoinThreshold`(預設 **10MB**)自動判斷。
- 我們的 `customers` 只有 5001 列,是 broadcast 的完美人選(第 4 節就是為了看到 skew 才刻意關掉它)。
""")

nb.code("""
# --- 用 broadcast 避開 shuffle;先把 autoBroadcast 打開(或直接用 F.broadcast 明示)---
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))  # 恢復預設 10MB

bcast_join = (orders.join(F.broadcast(customers), on="cust_key", how="inner")
                    .groupBy("segment")
                    .agg(F.sum("amount").alias("total_amount"),
                         F.count("*").alias("n")))

print("=== 計畫:應該看到 BroadcastHashJoin,而且大表這邊沒有 Exchange(不 shuffle)===")
bcast_join.explain()

t0 = time.time()
bcast_join.count()
print(f"[BROADCAST] 耗時:{time.time() - t0:.2f} 秒(通常明顯最快)")
print("→ 去 UI:join 那邊沒有大 shuffle,也就沒有那根長 bar;skew 問題直接消失")
""")

nb.md("""
### 什麼時候能用 / 不能用
- **能用**:一邊是**維度表 / 小表**(數 MB ~ 數十 MB,放得進 executor 記憶體)。這是最理想情況。
- **不能用**:兩邊都是**大表**(broadcast 會把 driver / executor 記憶體撐爆,甚至 broadcast timeout)。
  這時就得回去用 **AQE skew join** 或 **salting**。
- 面試常問:「為什麼 broadcast 能避開 skew?」→ 因為 **skew 是 shuffle 的產物,broadcast join 不 shuffle 大表**。
""")

nb.md("""
## 8. 解法 4:把 hot key 抽出來單獨處理

當「大表 join 大表、又只有少數 hot key」時,可以**把 hot key 抽離**單獨用最省的方式處理,其餘走正常 join,再 union:

- **HOT 部分**:單獨抽出來。若其對應的維度資料小 → 用 **broadcast**(甚至 map-side 查表);
  若還是大 → 對這部分做 salting。總之**針對 HOT 客製**。
- **其餘(cold)部分**:資料均勻,走**普通 sort-merge join** 即可。
- 最後 `union`。

概念上和「只 salt HOT」是同一家族(**分而治之**):把問題縮小到真正棘手的那顆 key。
""")

nb.code("""
# --- Hot key 分離:HOT 走 broadcast,其餘走普通 join,最後 union ---
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # 關掉自動 broadcast,凸顯是我們手動控制策略

is_hot = F.col("cust_key") == "HOT"

# HOT 部分:對應維度只有 1 列,broadcast 最省(等同 map-side 查表)
cust_hot_only = customers.filter(F.col("cust_key") == "HOT")
hot_part = orders.filter(is_hot).join(F.broadcast(cust_hot_only), on="cust_key", how="inner")

# 其餘部分:走普通 shuffle join(資料均勻,不會 skew)
cold_part = orders.filter(~is_hot).join(customers, on="cust_key", how="inner")

isolated = (hot_part.select("segment", "amount")
            .union(cold_part.select("segment", "amount"))
            .groupBy("segment")
            .agg(F.sum("amount").alias("total_amount"), F.count("*").alias("n")))

t0 = time.time()
isolated.count()
print(f"[HOT 分離 + union] 耗時:{time.time() - t0:.2f} 秒")
print("列數與正確答案一致:", isolated.count() == truth.count())
print("→ UI:cold 部分的 shuffle 均勻,HOT 部分走 broadcast 沒 shuffle,兩邊都沒有 straggler")
""")

nb.divider("綜合對比與踩坑")

nb.md("""
## 9. 四種解法綜合對比

| 解法 | 原理 | 適用條件 | 優點 | 缺點 / 限制 |
|------|------|----------|------|-------------|
| **AQE skew join** | 執行期偵測大分區並自動切分 | join 傾斜、分區**絕對量大**(>256MB) | 幾乎零改動、設 config 即可 | 只解 join(不解聚合);小資料不觸發;極端 key 有天花板 |
| **Salting(全部)** | hot key 加隨機尾碼打散,維度表展開 N 份 | join / 聚合傾斜;AQE 不夠力 | 最通用、可控;連聚合都能救 | 要改程式;小 key 被過度切、維度表膨脹 N 倍 |
| **Salting(只 hot)** | 只對 hot key 加鹽,其餘正常,union | 已知 hot key 清單 | 成本只花在 hot key,最有效率 | 要先找出 hot key;程式較複雜 |
| **Broadcast 小表** | 複製小表到各 executor,大表不 shuffle | 一邊夠小(數十 MB 內) | 最省事、通常最快、直接消滅 skew | 兩邊都大就不行(記憶體爆) |
| **Hot key 分離** | 抽出 hot key 客製(broadcast/salt),其餘正常 union | 大表 × 大表、少數 hot key | 分而治之、彈性最大 | 程式最複雜、要維護 hot key 清單 |

### 標準處理流程(請背起來)
1. **量測 baseline**:跑一次,去 UI 看 Max/Median、找出 straggler。
2. **確認是 join 還是聚合傾斜**、以及**是否有小表可 broadcast**。
3. **依序試**:能 broadcast → broadcast;否則先 **AQE skew join**;還不行 → **salting**(優先只 salt hot key)/ **hot key 分離**。
4. **每一步都回 UI 驗證**:Max 是否逼近 Median、長 bar 是否消失、spill 是否不見。
""")

nb.md("""
## 10. 踩坑與最佳實務 ⚠️

> ⚠️ **只對事實表加鹽,卻忘了展開維度表** —— `HOT-3` 在維度表找不到對應列,**join 結果直接漏掉**。
> 一定要「事實表加鹽 **且** 維度表展開 N 份」。用「salting 結果列數 == 未加鹽正確答案列數」驗證。

> ⚠️ **salt 後忘了最後彙總回原 key** —— 結果會停在 `HOT-0, HOT-1…` 這種假 key 上,語意錯誤。
> 記得最後一步 `groupBy(原 key / 你要的維度)` 收斂回來。

> ⚠️ **salt 數 N 選太大** —— 均勻的小 key 被過度切分,產生一堆小 task(排程開銷)、維度表膨脹 N 倍、shuffle 暴增,**反而更慢**。優先「只 salt hot key」。

> ⚠️ **salt 數 N 選太小** —— hot key 切完每塊還是太大,傾斜沒解掉。用 UI 的 Max/Median 檢查是否真的變均勻。

> ⚠️ **以為 AQE skew join 是萬靈丹** —— 它有 **256MB 絕對門檻**,小分區不觸發;也**只管 join、不管 groupBy 聚合**傾斜。聚合傾斜要靠 salting(對聚合 key 加鹽,分兩階段 aggregate)。

> ⚠️ **忘了 `customers` 這種小表會被自動 broadcast** —— 測 skew 時若沒關 `autoBroadcastJoinThreshold`,
> 會誤以為「沒有傾斜」,其實是根本沒 shuffle。量測前先確認 join 策略(用 `explain()` 看是 SMJ 還是 BHJ)。

### 🎯 面試會問
- **「如何辨識與處理資料傾斜?」** → 先講辨識(UI 的 Max/Median、Event Timeline / 程式看 key 分佈),
  再講解法梯度(broadcast → AQE skew join → salting / hot key 分離),強調「先量測再對症」。
- **「salting 的原理?salt 數怎麼選?」** → 事實表加鹽打散 hot key、維度表展開、join 帶 salt、最後彙總;
  N 太小沒效、太大過切,理想是切完 ≈ 其他分區大小,通常只 salt hot key。
- **「AQE skew join 做了什麼?」** → 執行期依 `skewedPartitionFactor`(×median)與 `thresholdInBytes`(256MB)
  偵測大分區,自動切成子分區平行處理,對應另一邊複製資料。
- **「為什麼 broadcast 能避開 skew?」** → skew 是 shuffle 的產物;broadcast join 不 shuffle 大表,自然沒 skew。
""")

nb.divider("練習")

nb.exercise("""
**練習 1(辨識):找出 hot key 並量化傾斜程度**

讀 `../data/skewed_orders.csv`,自己算出:
1. 每個 `cust_key` 的列數,由多到少列出前 10。
2. `max / median` 的 skew ratio。
3. 判斷:這個 ratio 代表傾斜嗎?若把資料 join 後,你預期 UI 的 Summary Metrics 會長怎樣(Max vs Median)?
""", starter="""orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
# 1) 分佈  2) skew ratio  3) 你的判斷(寫在下面的筆記區)
""")

nb.exercise("""
**練習 2(AQE 對照):同一個 join,開關 skew join 比較**

對 `orders join customers`(記得先 `autoBroadcastJoinThreshold=-1` 強制 shuffle join),
分別在 `spark.sql.adaptive.skewJoin.enabled` 為 `false` / `true`(門檻調小)下各跑一次、計時,
並到 UI 對照兩次的 task 分佈(Max/Median、Event Timeline)。寫下你觀察到的差異。
""", starter="""import time
# 提示:spark.conf.set(...) 切換 config,兩次都用 time 計時,再去 UI 比較
""")

nb.exercise("""
**練習 3(實作):自己寫一次 salting 並驗證正確性**

不看上面的範例,自己完成完整四步:事實表加鹽 → 維度表展開 → join on (cust_key, salt) → 依 segment 彙總。
然後:
1. 用「未加鹽的正確答案」比對列數與數值,確認沒漏 join、有彙總回來。
2. 試 `SALT_N = 2` 和 `SALT_N = 32`,各計時並看 UI,體會「太小沒效 / 太大過切」。
""", starter="""SALT_N = 8
orders = spark.read.option("header", True).option("inferSchema", True).csv("../data/skewed_orders.csv")
customers = spark.read.option("header", True).option("inferSchema", True).csv("../data/customers.csv")
# 你的 salting 實作 + 正確性驗證 + 不同 N 的計時
""")

nb.note("把四種解法在你機器上的耗時、以及 UI 的 Max/Median 變化記下來,做成你自己的「傾斜排障 checklist」。下次遇到 straggler 直接照表操課。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 傾斜本質 | 少數 key 塞在單一 task → stage 時間 = 最慢 task 時間;加機器無用 |
| UI 辨識 | Stages → Summary Metrics 看 **Max vs Median**;Event Timeline 一根長 bar;看 Spill |
| 程式辨識 | `groupBy(key).count().orderBy(desc)`;`max/median` skew ratio > ~5 |
| baseline | 關 `adaptive.skewJoin.enabled=false` + `autoBroadcastJoinThreshold=-1`,強制 SMJ 看 skew |
| 解法 1 | `spark.sql.adaptive.skewJoin.enabled=true`;`skewedPartitionFactor`(5)× median 且 > `thresholdInBytes`(256MB) |
| 解法 2 | **Salting**:事實表 `withColumn("salt",(F.rand()*N).cast("int"))`、維度表 `F.explode(F.array(0..N-1))`、join on (key,salt)、彙總回原 key |
| salt 數 | 太小沒效、太大過切;理想 ≈ 其他分區大小;優先只 salt hot key |
| 解法 3 | `F.broadcast(小表)` / `autoBroadcastJoinThreshold`(10MB);不 shuffle → 無 skew;限一邊小 |
| 解法 4 | Hot key 分離:HOT 客製(broadcast/salt)+ 其餘正常 + `union` |
| 通用心法 | 先量測 baseline → 對症下藥 → **每步回 UI 驗證** Max 是否逼近 Median |

## 📖 延伸閱讀
- Performance Tuning(含 AQE / skew join):https://spark.apache.org/docs/latest/sql-performance-tuning.html
- AQE 設定參考 `spark.sql.adaptive.skewJoin.*`:同上頁 Adaptive Query Execution 段落
- Broadcast join 與 join 策略:第 03 課 / `sql-performance-tuning.html#join-strategy-hints-for-sql-queries`
- 下一課:`14_partitioning_bucketing` —— 從源頭用分區/分桶控制資料分佈,預防傾斜再發生。
""")

nb.save("../notebooks/13_data_skew.ipynb")
