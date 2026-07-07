from nbhelper import NB

nb = NB(title="第 06 課:Catalyst 優化器、Tungsten 與讀懂執行計畫")

nb.md("""
# 第 06 課:Catalyst 優化器、Tungsten 與讀懂執行計畫 🧠

你寫的每一行 DataFrame / SQL,Spark **都不會照字面執行**。它會先把你的查詢當成一份「意圖描述」,
交給 **Catalyst 優化器**層層改寫成更快的計畫,再由 **Tungsten** 產生逼近手寫 Java 的機器碼去跑。

精通 Spark 的分水嶺,就是能不能**看懂 `explain()` 吐出來的執行計畫**——它是你和引擎之間唯一的真相。
這一課把 Catalyst 的四個階段、常見優化規則、Tungsten 的加速原理,以及「怎麼由下往上讀一份計畫」講到你會為止。
""")

nb.md("""
## 學習目標
- 說得出 Catalyst 的四個階段:**parsed → analyzed → optimized logical plan → physical plan**。
- 認得常見優化規則:**predicate pushdown、column pruning、constant folding、CombineFilters、下推 Filter/Project**。
- 解釋 **Tungsten** 的三招:**whole-stage code generation(WSCG)、off-heap 記憶體、cache-aware**,以及為何比逐列解譯快。
- 熟練使用 `explain()` 的五種模式:`simple`、`extended`、`formatted`、`cost`、`codegen`,並讀懂每種輸出。
- 會**由下往上**讀計畫,辨識 `Scan`、`Filter`、`Project`、`Exchange`、`HashAggregate`、`Sort`、各種 `Join`,以及 `PushedFilters`、`ReadSchema`。
- 能對一個「filter + join + groupBy」的查詢完整走讀它的 optimized / physical plan。
""")

nb.md("""
## 先修 / 前置
- 第 01 課:partition、shuffle、`Exchange` 的意義(本課大量沿用)。
- 第 02 課:Job → Stage → Task 的切分。
- 資料檔:`../data/transactions.csv`(交易事實表,20 萬列)、`../data/users.csv`(使用者維度,5000 列)。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第06課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")   # 單機資料小,降低 shuffle 分區數
    .config("spark.sql.adaptive.enabled", "true")  # AQE:注意它會在「執行時」再改寫 physical plan(第 3 階段深入)
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 1. 從一行查詢到一份可執行計畫:Catalyst 的四個階段

當你寫下 `df.filter(...).groupBy(...).count()`,Spark 內部會走過這條「編譯管線」:

```
你的 DataFrame / SQL
        │
        ▼
┌─────────────────────┐
│ 1. Parsed Logical    │  只做語法解析。欄位、表格都還是「未解析」的名字(unresolved),
│    Plan (unresolved) │  Spark 還不知道 amount 是什麼型別、user_id 存不存在。
└─────────────────────┘
        │  用 Catalog(表 schema、函式)做解析與檢查
        ▼
┌─────────────────────┐
│ 2. Analyzed Logical  │  綁定欄位到實際型別、驗證欄位/函式存在、做隱式轉型。
│    Plan (resolved)   │  這一步會抓出「欄位打錯字」「型別不合」的錯誤。
└─────────────────────┘
        │  套用一堆「規則」(rule-based optimization,RBO)
        ▼
┌─────────────────────┐
│ 3. Optimized Logical │  predicate pushdown、column pruning、constant folding、
│    Plan              │  合併 filter、消去多餘 project… 讓「邏輯上」做的事變少。
└─────────────────────┘
        │  產生多個候選 physical plan,用成本模型(CBO)挑一個
        ▼
┌─────────────────────┐
│ 4. Physical Plan     │  決定「實體」怎麼做:用哪種 join(BroadcastHashJoin?SortMergeJoin?)、
│    (selected)        │  哪裡要 Exchange(shuffle)、能不能 whole-stage codegen。
└─────────────────────┘
        │  Tungsten 產生 Java bytecode → 在 executor 上跑
        ▼
      真正的運算
```

- **Logical plan**:描述「要算出什麼」(what),與怎麼實作無關。
- **Physical plan**:描述「實際怎麼算」(how),含 join 策略、shuffle、掃描方式。
- **關鍵心法**:Catalyst 是**規則驅動(rule-based)為主 + 成本模型(cost-based)為輔**。前三階段幾乎都是套規則;
  第四階段挑 physical plan 時才用到統計/成本。
""")

nb.code("""
# 用最小查詢先看四個 plan 的差異。extended 模式會把四份計畫全印出來。
q = (spark.range(0, 100)
     .withColumn("bucket", F.col("id") % 10)
     .filter(F.col("id") > 5)
     .select("id", "bucket"))

q.explain("extended")   # 依序印 Parsed / Analyzed / Optimized Logical Plan / Physical Plan
""")

nb.md("""
### 怎麼讀上面這份 `extended` 輸出
你會看到四段,標題分別是 `== Parsed Logical Plan ==`、`== Analyzed Logical Plan ==`、
`== Optimized Logical Plan ==`、`== Physical Plan ==`。重點觀察:

- **Parsed**:`'Filter`、`'Project` 前面有個單引號 `'`,代表「unresolved」(還沒綁定)。
- **Analyzed**:單引號消失,欄位後面會標型別(如 `id: bigint`),代表已解析。
- **Optimized**:`filter(id > 5)` 可能已經被推到接近資料源、多個投影被合併。範圍很小看不太出來,
  下面用真實資料就會很明顯。
- **Physical Plan**:節點名字變成實作類別,例如 `*(1) Project`、`*(1) Filter`、`*(1) Range`。
  開頭的 `*` 和 `(1)` 是 **whole-stage codegen** 的記號(等一下講)。
""")

nb.divider("常見優化規則(Optimized Logical Plan 在做的事)")

nb.md("""
## 2. 五個最該認得的優化規則

Catalyst 內建上百條規則,但以下幾條你每天都會在計畫裡看到,務必認得:

| 規則 | 做什麼 | 為什麼變快 |
|------|--------|-----------|
| **Predicate Pushdown** | 把 `filter` 盡量往下推,最好推進資料源 | 越早過濾,後面要處理的資料越少;檔案源還能直接跳過整個 block |
| **Column Pruning** | 只讀 / 只保留真正用到的欄位 | 少讀 I/O、少搬資料;欄式格式(Parquet)受益最大 |
| **Constant Folding** | 把常數運算在編譯期先算好,如 `1 + 2 → 3`、`lit(True)` | 不用每列重算 |
| **CombineFilters** | 相鄰的多個 `filter` 合併成一個 | 少一層節點、少一次逐列判斷 |
| **CollapseProject** | 相鄰的多個 `select`/`withColumn` 合併 | 少一層投影 |

下面用實際的例子,把「你寫的樣子」和「Catalyst 改寫後」對照著看。
""")

nb.code("""
# 【Predicate pushdown + Column pruning】
# 我故意「先 select 很多欄、再 filter、最後只要兩欄」,寫得很沒效率;看 Catalyst 怎麼救。
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

bad = (txn
       .select("txn_id", "user_id", "ts", "category", "amount", "quantity")  # 全選
       .filter(F.col("amount") > 100)                                        # 之後才過濾
       .filter(F.col("category") == "electronics")                           # 兩個相鄰 filter
       .select("txn_id", "amount"))                                          # 最後只要兩欄

bad.explain("extended")
""")

nb.md("""
### 對照解讀(重點在 Optimized 那段)
- **CombineFilters**:你寫了兩個 `filter`,Optimized Logical Plan 裡會合併成一個
  `Filter ((amount > 100) AND (category = electronics))`。
- **Column Pruning**:雖然你一開始 `select` 了 6 欄,最終只用到 `txn_id, amount, category`
  (category 因為要過濾也需要),Optimized/Physical plan 的 `ReadSchema` 只會列出真正需要的欄。
- **Predicate Pushdown**:在 Physical Plan 的 `FileScan csv` 節點,注意 `PushedFilters:` 欄位。
  > 註:CSV 對 pushdown 支援有限(通常只推「非 null」這類);同樣的查詢改成 Parquet,
  > `PushedFilters` 會看到 `[GreaterThan(amount,100), EqualTo(category,electronics)]`——這就是欄式格式的威力。
""")

nb.code("""
# 用 Parquet 再看一次 pushdown:先把 transactions 落地成 parquet
txn.write.mode("overwrite").parquet("/tmp/txn_parquet_06")
p = spark.read.parquet("/tmp/txn_parquet_06")

pruned = p.filter((F.col("amount") > 100) & (F.col("category") == "electronics")).select("txn_id", "amount")
print("=== Parquet 的 PushedFilters 與 ReadSchema(看 FileScan 節點)===")
pruned.explain("formatted")
""")

nb.md("""
### 你該在上面看到什麼
在 `formatted` 模式的 `Scan parquet` 節點細節裡:
- **`PushedFilters: [IsNotNull(amount), IsNotNull(category), GreaterThan(amount, 100.0), EqualTo(category, electronics)]`**
  ——過濾條件被推到讀檔階段,Parquet 能用 row group 的 min/max 統計直接跳過整批資料。
- **`ReadSchema: struct<txn_id:...,amount:...,category:...>`**——只讀這幾欄,`ts`、`quantity` 根本沒被讀進來(column pruning)。

> 💡 一句話:**pushdown 讓「過濾」發生在讀檔當下,pruning 讓「只讀需要的欄」。兩者都是「少搬資料」。**
""")

nb.code("""
# 【Constant folding】常數運算在編譯期先算好
folded = spark.range(5).select(
    (F.lit(2) * F.lit(3) + F.lit(4)).alias("const_expr"),   # 2*3+4 會被摺成 10
    (F.col("id") * F.lit(60) * F.lit(60)).alias("id_seconds")  # 60*60 會被摺成 3600
)
print("=== 注意 Optimized plan 裡 2*3+4 變成 10、60*60 變成 3600 ===")
folded.explain("extended")
""")

nb.divider("Tungsten:把計畫變成逼近手寫的機器碼")

nb.md("""
## 3. Tungsten:為什麼 Spark 這麼快?

Catalyst 決定「做什麼、怎麼做」;**Tungsten** 是負責「做得快」的執行引擎層,靠三招:

### (1) Whole-Stage Code Generation(WSCG)—— 最重要
傳統資料庫用 **Volcano / iterator 模型**:每個運算子(filter、project…)都是一個物件,
一列資料要在物件之間一個個 `next()` 傳遞,伴隨大量虛擬函式呼叫與型別裝箱(boxing)。

Tungsten 反過來:把**同一個 stage 內、不需 shuffle 的一連串運算子「融合成一段 Java 程式碼」**,
編譯成 bytecode。等於引擎「臨場手寫」了一個緊湊的 for 迴圈,把 filter+project+aggregate 全做在裡面:
- 沒有一堆虛擬函式呼叫。
- 資料留在 CPU register / L1 cache,不用一直裝箱拆箱。
- JIT 更好優化。

**怎麼在計畫裡看出 WSCG**:physical plan 節點前面的 **`*`** 和括號裡的 **codegen id**,例如 `*(1) HashAggregate`。
同一個 `(1)` 表示這些節點被融合進**同一段**產生的程式碼;`Exchange`(shuffle)會**打斷**codegen,
所以 `Exchange` 兩側通常是不同的 codegen id(或沒有 `*`)。

### (2) Off-heap 記憶體管理
Spark 自己用 `sun.misc.Unsafe` 在 **JVM heap 之外**管理二進位資料(UnsafeRow),
用**緊湊的二進位格式**存列,避免 Java 物件的標頭開銷,也大幅**減少 GC 壓力**(GC 不用掃這塊記憶體)。

### (3) Cache-aware 運算
資料結構刻意設計成對 **CPU cache 友善**(例如排序時把 key 的前綴放一起),減少 cache miss。

> 💡 心智模型:**Catalyst = 聰明地少做事;Tungsten = 把要做的事用最貼近硬體的方式做。**
""")

nb.code("""
# 觀察 WSCG:看 physical plan 裡的 * 與 codegen id,以及 Exchange 如何打斷 codegen
wscg = (spark.range(0, 1_000_000)
        .filter(F.col("id") % 2 == 0)
        .withColumn("x", F.col("id") * 3)
        .groupBy(F.col("id") % 100)
        .agg(F.sum("x").alias("s")))
print("=== 找開頭的 * 和 (數字);Exchange 節點沒有 * ,兩側 codegen id 不同 ===")
wscg.explain()
""")

nb.md("""
### 解讀:`*` 出現在哪、不出現在哪
- `*(1) Range`、`*(1) Filter`、`*(1) Project`、`*(1) HashAggregate`(partial)——這些被融合進 codegen 第 1 段。
- 中間的 **`Exchange hashpartitioning(...)`** **沒有** `*`——shuffle 無法 codegen,它把管線切開。
- shuffle 之後的 `*(2) HashAggregate`(final)是 codegen 第 2 段。

這正好呼應第 01 課:**`Exchange` 既是 shuffle、也是 stage 邊界、也是 codegen 邊界**——一個字三重意義。
""")

nb.code("""
# 想「看到」產生的 Java 程式碼?用 explain("codegen")(輸出很長,這裡只印前面一段)
codegen_text = spark.range(10).filter("id > 2").select((F.col("id") * 2).alias("y"))._jdf.queryExecution().debug().codegen()
# 上面是底層 API;更常用的是下面這行(直接印,內容很長)
spark.range(10).filter("id > 2").select((F.col("id") * 2).alias("y")).explain("codegen")
""")

nb.md("""
> ℹ️ `explain("codegen")` 會印出 Tungsten 產生的 Java 原始碼(`Found N WholeStageCodegen subtrees` + 每段的
> `Generated code:`)。你不需要看懂每一行,但看到「你的 filter/project 變成一個緊湊的 Java `while` 迴圈」
> 這件事本身,就足以理解「為什麼比逐列 Python/物件呼叫快」。
""")

nb.divider("explain() 的五種模式")

nb.md("""
## 4. `explain()` 五種模式,各用在什麼時候

| 模式 | 呼叫 | 印出什麼 | 什麼時候用 |
|------|------|----------|-----------|
| simple(預設) | `df.explain()` | 只印 **physical plan** | 快速看 join 策略、數 Exchange |
| extended | `df.explain("extended")` | **四份 plan 全印**(parsed/analyzed/optimized/physical) | 想看 Catalyst 怎麼改寫你的邏輯 |
| formatted | `df.explain("formatted")` | physical plan 分「樹狀概覽 + 各節點細節」兩區,**最好讀** | 讀 `PushedFilters`、`ReadSchema`、每個節點的細節 |
| cost | `df.explain("cost")` | optimized plan + **統計估計**(rowCount、sizeInBytes) | 判斷 CBO 看到的資料量、為何選某種 join |
| codegen | `df.explain("codegen")` | Tungsten 產生的 **Java 程式碼** | 深入理解 WSCG / 排查 codegen 問題 |

> 舊寫法 `df.explain(True)` 等同 `"extended"`;新程式建議用字串模式,語意更清楚。
""")

nb.code("""
# formatted 模式:最推薦日常使用。上半部是精簡樹,每個節點有編號 (1)(2)...;下半部是各編號的細節。
demo = spark.read.parquet("/tmp/txn_parquet_06").filter(F.col("amount") > 200).select("user_id", "amount")
demo.explain("formatted")
""")

nb.code("""
# cost 模式:看 Catalyst 對每個節點估計的 rowCount / sizeInBytes(CBO 就靠這些挑計畫)
demo.explain("cost")
""")

nb.md("""
### 讀 `cost` 輸出
每個 logical 節點後面會有 `Statistics(sizeInBytes=..., rowCount=...)`。
- 若你的 join 一邊估出來 `sizeInBytes` 很小(小於 `spark.sql.autoBroadcastJoinThreshold`,預設 10MB),
  Spark 就會選 **BroadcastHashJoin**(把小表廣播,免 shuffle)。
- 若統計不準(例如沒跑 `ANALYZE TABLE`、或讀 CSV 沒有統計),CBO 可能誤判 join 策略——這是實務常見坑。
""")

nb.divider("由下往上讀一份真實計畫:filter + join + groupBy")

nb.md("""
## 5. 綜合實戰:走讀一個 filter + join + groupBy 查詢

這是最貼近真實工作的查詢:**過濾交易 → join 使用者維度 → 依國家分組彙總**。
我們把它的 optimized logical plan 和 physical plan 都印出來,由下往上逐節點讀。
""")

nb.code("""
txn = spark.read.parquet("/tmp/txn_parquet_06")     # 事實表(大)
users = spark.read.option("header", True).option("inferSchema", True).csv("../data/users.csv")  # 維度表(小,5000 列)

query = (txn
         .filter(F.col("amount") > 50)                          # 先過濾大表
         .join(users, "user_id")                                 # join 使用者維度
         .filter(F.col("country").isin("TW", "JP", "US"))        # 過濾維度欄位(看它會不會被推到 users 那側)
         .groupBy("country", "tier")
         .agg(F.sum("amount").alias("total"), F.count("*").alias("cnt"))
         .orderBy(F.desc("total")))

print("=== Optimized Logical Plan(邏輯上做什麼)===")
query.explain("extended")
""")

nb.code("""
# 用 formatted 看 physical plan 的每個節點細節(join 策略、Exchange、pushdown)
query.explain("formatted")
""")

nb.md("""
### 由下往上讀 physical plan(關鍵技巧)

執行**由樹的葉子(最底、最內縮)往根部(最上)**流動,所以**要從最底下開始讀**:

1. **`Scan parquet` / `FileScan`(最底,兩個 join 輸入各一個)**
   - 看 `PushedFilters`:`amount > 50` 被推進 txn 的掃描;`country in (...)` 被推進 users 的掃描。
   - 看 `ReadSchema`:只列出後面真正用到的欄(column pruning)。

2. **`Filter`**:掃描讀出後,無法 pushdown 的殘餘條件會在這裡補做(通常還會加 `isnotnull(user_id)` 保證 join key 非 null)。

3. **`Exchange hashpartitioning(user_id, ...)`**:為了 join,把兩邊資料**依 user_id 重分區**(shuffle)。
   - 若 users 夠小(<10MB),你會看到的是 **`BroadcastExchange` + `BroadcastHashJoin`** 而**不是** SortMergeJoin——
     此時大表 txn **不需要 shuffle**,users 被廣播到每個 executor。這通常是你要的(快很多)。

4. **`SortMergeJoin` 或 `BroadcastHashJoin`**:實際做 join。
   - SortMergeJoin 兩側各會先有 `Sort` + `Exchange`;BroadcastHashJoin 只有小表那側有 `BroadcastExchange`。

5. **`HashAggregate`(partial)→ `Exchange hashpartitioning(country, tier)`→ `HashAggregate`(final)**
   - groupBy 是**兩階段聚合**:先在各 partition 局部彙總(partial),shuffle 後再全域彙總(final)。
     這是 Spark 減少 shuffle 資料量的標準手法(類似 map-side combine)。

6. **`Exchange rangepartitioning` + `Sort`**:`orderBy` 需要全域排序,先 range 分區再各自排序。

7. **最上面的 `*`/codegen id**:注意哪些連續節點被融合進同一段 codegen,哪裡被 `Exchange` 打斷。

> 💡 讀計畫的口訣:**由下往上、先找 Exchange(數 shuffle)、再看 Join 型別、最後看 Scan 的 PushedFilters/ReadSchema。**
""")

nb.code("""
# 對照:強制關掉 broadcast(把門檻設 -1),看 join 從 BroadcastHashJoin 變成 SortMergeJoin
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
query.explain()   # 現在應該看到 SortMergeJoin,且兩側都有 Exchange + Sort
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)  # 還原預設 10MB
""")

nb.md("""
> 上面這個小實驗很值得記住:**同一個查詢,只改一個 config,physical plan 就完全不同**。
> 這證明 physical plan 是「Catalyst 依成本/設定挑出來的」,不是你的程式碼寫死的。
""")

nb.divider("踩坑與面試點")

nb.md("""
## 6. 踩坑與最佳實務

> ⚠️ **UDF 是 Catalyst 的黑箱。** 一旦你在查詢裡塞了 Python UDF,Catalyst **看不進去它在做什麼**,
> 無法對它做 predicate pushdown、無法 constant folding、也無法把它 codegen。計畫裡會出現 `BatchEvalPython`
> 節點,而且它常常**擋住** pushdown(過濾條件卡在 UDF 上面下不去)。能用 `pyspark.sql.functions` 內建函式
> 就別寫 UDF——這正是第 07 課的主題。

> ⚠️ **複雜巢狀計畫很難讀。** 多層 join + 子查詢的 physical plan 可能上百行。技巧:用 `explain("formatted")`
> (樹和細節分開),或去 **Spark UI 的 SQL/DataFrame 分頁**看視覺化的 DAG(有節點框、連線、指標),
> 比讀文字計畫直覺得多。

> ⚠️ **AQE 會在執行時再改寫 physical plan。** 開了 `spark.sql.adaptive.enabled`(本課有開)後,
> `explain()` 印的是**執行前**的計畫;真正跑完的計畫可能不同(例如 shuffle 後才把 SortMergeJoin 換成
> BroadcastHashJoin、合併小分區)。要看「最終」計畫,得跑完後看 Spark UI,或看計畫裡的 `AdaptiveSparkPlan isFinalPlan=false`。

> ⚠️ **統計不準 → CBO 誤判。** 讀 CSV / 沒 `ANALYZE TABLE` 的表,`sizeInBytes` 可能被高估,
> 導致該廣播的小表沒被廣播、變成慢的 SortMergeJoin。必要時手動 `broadcast(df)` 或跑統計。

### 面試會問
- **Q:Catalyst 做了哪些優化?** A:分四階段(parsed→analyzed→optimized logical→physical);
  規則型優化含 predicate pushdown、column pruning、constant folding、合併 filter/project;
  physical 階段用成本模型挑 join 策略。核心思想是**規則為主、成本為輔**。
- **Q:什麼是 predicate pushdown?** A:把過濾條件盡量往下推、最好推進資料源,讓讀檔階段就過濾掉不要的資料
  (欄式格式還能用 row group 統計跳過整批),越早過濾、後面要搬的資料越少。在 physical plan 的 `Scan` 節點
  `PushedFilters` 欄位可以看到被推下去的條件。
- **Q:logical plan 和 physical plan 差在哪?** A:logical 描述「要算什麼」與實作無關;physical 決定「怎麼算」
  (join 型別、shuffle 位置、codegen)。同一個 logical plan 可對應多個 physical plan,由成本模型挑。
- **Q:Tungsten 的 whole-stage codegen 為何快?** A:把同一 stage 內的多個運算子融合成一段 Java 迴圈,
  消除 iterator 模型的虛擬函式呼叫與裝箱,資料留在 CPU cache,JIT 更好優化;計畫裡以 `*` 標記。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:找出被推下去的過濾條件**

對 `/tmp/txn_parquet_06`(前面已寫出的 parquet)做:「篩 `quantity >= 3` 且 `category = 'clothing'`,只取 `txn_id, amount`」。
用 `explain("formatted")` 找出 `Scan parquet` 節點的 `PushedFilters` 和 `ReadSchema`,寫下你看到什麼。
再想想:如果資料源是 CSV 而不是 Parquet,`PushedFilters` 會有什麼不同?
""", starter="""p = spark.read.parquet("/tmp/txn_parquet_06")
# 你的查詢 + explain("formatted")
""")

nb.exercise("""
**練習 2:數 Exchange、認 codegen 邊界**

寫一個查詢:transactions 依 `category` 分組算 `avg(amount)`,再依平均值 `orderBy` 遞減。
用 `df.explain()`:(a) 總共幾個 `Exchange`?分別是做什麼用的(groupBy 的?orderBy 的?)?
(b) 找出 physical plan 裡的 `*(數字)`,標出哪些節點屬於同一段 codegen、被哪個 `Exchange` 打斷。
""", starter="""txn = spark.read.parquet("/tmp/txn_parquet_06")
# 你的查詢 + explain()
""")

nb.exercise("""
**練習 3:讓 UDF 破壞優化(預習第 07 課)**

寫一個 Python UDF `big_amount(a)`,回傳 `a > 100`。用它來過濾 transactions,再 `explain()`。
觀察:(a) 計畫裡出現了什麼節點(提示:`BatchEvalPython`)?(b) 這個 UDF 的過濾條件有沒有被 pushdown 到 Scan?
和用內建 `F.col("amount") > 100` 的計畫對照,差在哪?
""", starter="""from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType
# 定義 UDF、套用、explain,並和內建版本對照
""")

nb.note("把「Catalyst 四階段」「五個優化規則」「由下往上讀計畫的口訣」「* = codegen」用自己的話寫下來。日後看到慢查詢,先 explain。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| Catalyst 四階段 | Parsed → Analyzed → **Optimized Logical** → Physical |
| Logical vs Physical | logical = 做什麼;physical = 怎麼做(join 型別、shuffle、codegen) |
| 優化規則 | predicate pushdown、column pruning、constant folding、CombineFilters、CollapseProject |
| Tungsten | ① WSCG(計畫裡的 `*`)② off-heap(UnsafeRow、少 GC)③ cache-aware |
| `df.explain()` | 只印 physical plan |
| `df.explain("extended")` | 四份 plan 全印 |
| `df.explain("formatted")` | 樹 + 節點細節,**最好讀**;看 PushedFilters / ReadSchema |
| `df.explain("cost")` | 看統計估計(rowCount、sizeInBytes)|
| `df.explain("codegen")` | 看 Tungsten 產生的 Java 碼 |
| 讀計畫口訣 | 由下往上 → 數 `Exchange` → 看 Join 型別 → 看 Scan 的 PushedFilters/ReadSchema |
| `Exchange` | shuffle = stage 邊界 = codegen 邊界 |
| 兩階段聚合 | HashAggregate(partial) → Exchange → HashAggregate(final) |
| UDF | Catalyst 黑箱(`BatchEvalPython`),擋 pushdown、不 codegen → 盡量用內建函式 |

## 📖 延伸閱讀
- Databricks:Deep Dive into Spark SQL's Catalyst Optimizer(經典文章)
- Project Tungsten:Bringing Spark Closer to Bare Metal(Databricks 部落格)
- 官方 SQL 效能調校:https://spark.apache.org/docs/latest/sql-performance-tuning.html
- 下一課:`07_udf_pandas_udf_arrow` —— 既然 UDF 是黑箱,那什麼時候非用不可?怎麼用得快(Pandas UDF + Arrow)?
""")

nb.save("../notebooks/06_catalyst_tungsten_explain.ipynb")
