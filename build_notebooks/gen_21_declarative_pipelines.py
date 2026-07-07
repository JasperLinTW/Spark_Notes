from nbhelper import NB

nb = NB(title="第 21 課:Spark Declarative Pipelines(SDP)宣告式管線")

nb.md("""
# 第 21 課:Spark Declarative Pipelines(SDP)🧱

到目前為止,你寫 ETL 的方式都是**命令式(imperative)**:自己讀資料、自己排 job 的先後順序、
自己處理失敗重試、自己加資料品質檢查。這一課要換一個腦袋:**宣告式(declarative)**——
你只「宣告」想要哪些資料表、以及它們之間的相依關係,剩下的執行順序、增量更新、重試、品質把關,
交給框架去推導與執行。這正是 **Spark 4.1 新增的 Spark Declarative Pipelines(SDP)** 在做的事。

> ℹ️ 本課的 SDP 範例多半標記 `[Spark 4.1+ / 視環境]` 或 `[不需執行]`:SDP 是很新的框架,
> `pipelines` 模組與 `spark-pipelines` CLI 未必存在於你本機的版本。**確切 API 以官方文件與 release notes 為準**。
> 為了讓你今天就能親手跑一次,本課另外提供一段**純命令式 PySpark(可跑)**的 medallion pipeline,
> 讓你體會「宣告式 vs 命令式」到底差在哪。
""")

nb.md("""
## 學習目標
- 說得清楚**宣告式管線**解決什麼問題,以及它和命令式 ETL 的根本差異。
- 知道 SDP 的來歷:從 Databricks 的 **Delta Live Tables(DLT)** 到開源 **Spark Declarative Pipelines**。
- 掌握核心心智模型:**datasets / flows**、**materialized view vs streaming table**、
  **dependency graph(DAG)**、**expectations(資料品質約束)**。
- 讀得懂 SDP 的 Python 裝飾器與 SQL 語法骨架(並知道去哪確認確切名稱)。
- 能用**傳統命令式 PySpark** 手刻一條 bronze→silver→gold 的 medallion pipeline,並說出 SDP 幫你省掉哪些工。
- 講得出適用場景與限制,答得出常見面試題。
""")

nb.md("""
## 先修與前置
- **第 17–20 課**:資料寫入格式(Parquet/Delta)、批次 vs 串流、Structured Streaming、資料品質基礎。
- 熟悉 DataFrame 讀寫、`groupBy`/聚合、`dropDuplicates`、型別轉換(`cast`)。
- 資料檔:`../data/transactions.csv`(欄位 `txn_id,user_id,ts,category,amount,quantity`),本課當作 bronze 來源。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第21課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、宣告式 vs 命令式:換一個腦袋")

nb.md("""
## 1. 什麼是宣告式(declarative)管線?

用一句話抓重點:

> **命令式**:你告訴系統「**怎麼做**」——一步一步的指令。
> **宣告式**:你告訴系統「**要什麼結果**」——由框架推導怎麼做。

在命令式 ETL 裡,你手上握著一堆 job,還得自己回答一連串問題:
先跑哪個、後跑哪個?這張表更新了,下游哪些要跟著重算?某一步掛了要不要重試、從哪裡續跑?
新資料進來要不要只算增量?這批資料髒了要擋掉還是讓它壞下去?——**這些全是你的責任**。

宣告式管線把這些責任收回框架:你只寫「有哪些 dataset、每個 dataset 由什麼查詢定義、它讀了誰」,
框架就能**自動推導出相依關係(DAG)**,據此決定執行順序、處理增量更新、失敗重試,並在資料流過時
套用你宣告的**資料品質約束(expectations)**。你從「寫流程」升級成「描述資料模型」。
""")

nb.md("""
### 宣告式 vs 命令式 對照表

| 面向 | 命令式(手寫 Spark job / Airflow) | 宣告式(SDP / DLT) |
|------|-----------------------------------|--------------------|
| 你寫的東西 | 一步步的操作與 job | 「要哪些表、表怎麼定義、讀了誰」 |
| 執行順序 | **你自己**排(DAG 手動維護) | 框架**自動**從相依推導 |
| 相依關係 | 散落在程式碼與排程器設定裡 | 從 `spark.read.table(...)` 自動解析 |
| 增量 / 重算 | 自己判斷哪些要重算、寫 checkpoint | 框架追蹤,只重算受影響的部分 |
| 失敗重試 | 自己 try/except、自己續跑 | 框架內建重試與續跑 |
| 資料品質 | 自己寫檢查、自己決定擋或放 | 宣告 `expectations`,框架 warn/drop/fail |
| lineage / 觀測 | 自己拼(看 log、畫圖) | 框架產生 lineage 與執行圖 |
| 心智負擔 | 高:流程即程式 | 低:描述資料模型,流程交給框架 |

> 💡 類比:命令式像**自己開車**(每個路口都要決策);宣告式像**設好導航目的地**(路線交給系統算)。
> SQL 本身其實就是宣告式的縮影——你寫 `SELECT`,不寫「怎麼掃描、怎麼 join」。SDP 是把這個精神
> 從「單一查詢」放大到「**整條 pipeline**」。
""")

nb.divider("二、SDP 的淵源:從 DLT 到開源")

nb.md("""
## 2. 從 Delta Live Tables(DLT)到 Spark Declarative Pipelines

宣告式管線這個概念,最早由 **Databricks** 以 **Delta Live Tables(DLT)** 商品化:在 Databricks 平台上,
你用裝飾器或 SQL 宣告一堆 table/view,平台幫你排程、增量、監控、套品質規則。

**Spark 4.1** 把這套心智模型帶進了**開源 Apache Spark**,名為 **Spark Declarative Pipelines(SDP)**。
兩者的關係與差異值得先講清楚,免得面試或選型時混淆:

| | Delta Live Tables(DLT) | Spark Declarative Pipelines(SDP) |
|--|--------------------------|-----------------------------------|
| 歸屬 | Databricks **託管產品**(閉源) | **開源** Apache Spark(4.1+)內建 |
| 執行環境 | 綁 Databricks 平台 | 任何跑得動 Spark 4.1 的環境 |
| 儲存格式 | 深度整合 Delta Lake | 不綁單一格式(概念上開放) |
| 排程 / 監控 | 平台 UI、Jobs、告警一條龍 | 由 Spark 提供核心;周邊生態較新 |
| API 風格 | `@dlt.table` 等裝飾器 / SQL | `pyspark.pipelines` 裝飾器 / SQL(下節) |

> ℹ️ 心智模型可以互通,但**兩邊的模組名稱、裝飾器名稱、支援選項不完全一樣**,而且 SDP 還在快速演進。
> 讀到別人的 DLT 範例時,別直接假設在開源 Spark 上一字不差能跑;**以你所用版本的官方文件為準**。
""")

nb.divider("三、核心概念:datasets、flows、DAG、expectations")

nb.md("""
## 3. 核心概念(心智模型比語法重要)

### datasets 與 flows
- **dataset(資料集)**:pipeline 裡的一個具名輸出——一張表或一個 view。你用一個回傳 DataFrame 的
  函式(或一段 SQL)來定義它。
- **flow(資料流)**:把資料**送進**某個 dataset 的邏輯。多數情況一個 dataset 對應一個 flow;
  進階時可用「多個 flow 追加到同一張表」(例如把多個來源 append 進同一張 streaming table)。

### materialized view vs streaming table(最常搞混)
| | **Materialized View(物化檢視)** | **Streaming Table(串流表)** |
|--|----------------------------------|------------------------------|
| 計算模式 | **批次**:每次刷新重算(或增量重算)出結果 | **串流**:持續增量處理新到的資料 |
| 讀上游 | `spark.read.table(...)`(批次讀) | `spark.readStream.table(...)`(串流讀) |
| 典型用途 | 聚合結果、維度、報表層(gold) | 持續攝取的原始/清洗層(bronze/silver) |
| 心智模型 | 「一張會自動維護的查詢結果」 | 「一張會一直長大的表,只處理新資料」 |

一句話:**要不要持續吃新資料、要不要只算增量**,決定你用 streaming table 還是 materialized view。

### dependency graph(框架用 DAG 決定順序)
框架**掃描每個 dataset 定義裡讀了哪些表**,自動連出一張相依圖(DAG),再據此決定執行順序——
你完全不用手動排。以 medallion(bronze→silver→gold)為例:

```
                 [ transactions.csv ]           ← 外部來源
                          │  讀取 (readStream/read)
                          ▼
                 ┌──────────────────┐
                 │  bronze_txn      │  原始載入(streaming table)
                 └──────────────────┘
                          │  spark.read.table("bronze_txn")
                          ▼
                 ┌──────────────────┐
                 │  silver_txn      │  清洗 + expectations(擋掉髒資料)
                 └──────────────────┘
                          │  spark.read.table("silver_txn")
                          ▼
                 ┌──────────────────┐
                 │  gold_by_category│  依 category 聚合(materialized view)
                 └──────────────────┘
```

框架看到 `silver_txn` 讀了 `bronze_txn`、`gold_by_category` 讀了 `silver_txn`,
就知道**必須 bronze→silver→gold 依序執行**,而且只有上游變動時下游才需重算。

### expectations(資料品質約束)
你可以對每個 dataset 宣告**資料品質規則**,框架在資料流過時檢查,違反時依你選的 action 處理:
- **warn(僅記錄)**:不合格照樣留下,但把違規數記錄下來供觀測。
- **drop(丟棄該列)**:把不合格的列剔除,pipeline 繼續。
- **fail(中止)**:一旦有列違反,**讓整個 pipeline 失敗**——適合絕不能放行的鐵律。

這把「資料品質」從「你散落各處手寫的 if/else」變成**宣告在表定義上的一等公民**。
""")

nb.divider("四、SDP 語法骨架(觀念性,標明版本)")

nb.md("""
## 4a. Python 宣告式風格骨架  `[Spark 4.1+ / 視環境]`

下面是**觀念性骨架**,示意 SDP 的 Python 寫法長什麼樣。重點在體會結構,不在背 API:
**確切模組路徑、裝飾器名稱、expectations 的呼叫方式,請以你所用版本的官方文件為準。**

```python
# [Spark 4.1+ / 視環境] —— 這段放在 pipeline 專案的 .py 檔裡,由 spark-pipelines 執行,不是在 notebook 直接跑
from pyspark import pipelines as dp          # 概念性:確切匯入路徑請查官方文件
from pyspark.sql import functions as F

# bronze:持續攝取原始資料 → streaming table。@dp.table 定義一張串流表
@dp.table(name="bronze_txn")
def bronze_txn():
    # 用 readStream 表示「持續吃新資料」;來源可為檔案目錄、Kafka 等
    return spark.readStream.format("csv").option("header", True).load("/path/to/transactions/")

# silver:清洗 + 資料品質約束。expectations 是 SDP 的招牌能力
# 概念上:@dp.expect(僅警告) / @dp.expect_or_drop(丟棄違規列) / @dp.expect_or_fail(中止 pipeline)
@dp.table(name="silver_txn")
@dp.expect_or_drop("amount_non_negative", "amount >= 0")   # 違反此規則的列會被丟棄
@dp.expect("has_category", "category IS NOT NULL")          # 違反僅記錄,不丟
def silver_txn():
    # 讀上游用 readStream.table(對 streaming table);批次則用 read.table
    return (spark.readStream.table("bronze_txn")
            .withColumn("amount", F.col("amount").cast("double"))
            .dropDuplicates(["txn_id"]))

# gold:依 category 聚合 → 物化檢視(批次重算)。@dp.materialized_view
@dp.materialized_view(name="gold_by_category")
def gold_by_category():
    return (spark.read.table("silver_txn")
            .groupBy("category")
            .agg(F.count("*").alias("n"), F.sum("amount").alias("total_amount")))
```

**逐段拆解:**
- `@dp.table` → 定義一張 **streaming table**(持續增量攝取的層,如 bronze/silver)。
- `@dp.materialized_view` → 定義一張 **materialized view**(批次重算的結果層,如 gold)。
- `@dp.temporary_view` → 只在 pipeline 執行期間存在的中繼 view,不落地。
- `@dp.expect* ` → 宣告 **expectations**:`expect`(warn)、`expect_or_drop`(drop)、`expect_or_fail`(fail)。
- 讀上游:串流讀 `spark.readStream.table("上游名")`;批次讀 `spark.read.table("上游名")`——
  **框架就是靠這些讀取關係畫出 DAG**,你完全不用手動排順序。

> ℹ️ `@dp.expect_or_drop` / `@dp.expect_or_fail` 這些名稱沿用 DLT 慣例、示意用途;
> 開源 SDP 的**確切裝飾器名稱與參數**可能不同,務必查官方 API 文件確認。
""")

nb.md("""
## 4b. SQL 風格骨架  `[Spark 4.1+ / 視環境]`

同一條 pipeline 也能用 **SQL** 宣告——很多資料團隊偏好純 SQL。一樣是「宣告表 + 相依 + 約束」:

```sql
-- [Spark 4.1+ / 視環境] —— 放在 pipeline 專案的 .sql 檔,由 spark-pipelines 執行

-- bronze:串流表,持續攝取
CREATE STREAMING TABLE bronze_txn
AS SELECT * FROM STREAM read_files('/path/to/transactions/', format => 'csv', header => true);

-- silver:清洗 + 資料品質約束(CONSTRAINT ... EXPECT ... ON VIOLATION ...)
CREATE STREAMING TABLE silver_txn (
    CONSTRAINT amount_non_negative EXPECT (amount >= 0) ON VIOLATION DROP ROW,
    CONSTRAINT has_category        EXPECT (category IS NOT NULL)   -- 未指定 action → 僅記錄
)
AS SELECT DISTINCT txn_id, user_id, ts, category, CAST(amount AS DOUBLE) AS amount, quantity
   FROM STREAM(bronze_txn);          -- STREAM(...) 表示串流讀上游

-- gold:物化檢視,批次聚合
CREATE MATERIALIZED VIEW gold_by_category
AS SELECT category, COUNT(*) AS n, SUM(amount) AS total_amount
   FROM silver_txn                   -- 批次讀,不加 STREAM()
   GROUP BY category;
```

**對應關係:**
- `CREATE STREAMING TABLE` ↔ Python 的 `@dp.table`;`CREATE MATERIALIZED VIEW` ↔ `@dp.materialized_view`。
- `FROM STREAM(上游)` = 串流讀;`FROM 上游`(不加 `STREAM`)= 批次讀。
- `CONSTRAINT <名> EXPECT (<條件>) ON VIOLATION DROP ROW` = expectations 的 drop 行為;
  省略 `ON VIOLATION` 通常等同僅記錄;`ON VIOLATION FAIL UPDATE` 之類則會中止(**確切關鍵字查文件**)。
- 這裡完全沒寫「先跑哪張表」——框架從 `FROM` 的表名自動推導 DAG。
""")

nb.md("""
## 4c. 怎麼執行 pipeline?  `[不需執行]`

SDP 不是在 notebook 裡一格一格 run,而是把上面的 `.py` / `.sql` 檔組成一個 **pipeline 專案**
(通常有一個描述檔,列出要納入的原始碼與設定),再用 **`spark-pipelines` CLI** 執行:

```bash
# [不需執行] —— 這些是在有 Spark 4.1+ 的環境中對 pipeline 專案下的指令,確切子指令/參數請查官方文件

spark-pipelines init --name my_medallion       # 初始化一個 pipeline 專案骨架
spark-pipelines dry-run                         # 只驗證 DAG / 定義,不真的執行(先看相依對不對)
spark-pipelines run                             # 執行整條 pipeline(框架自動排序、增量、套 expectations)
spark-pipelines run --full-refresh-all          # 全量重算(忽略增量狀態)
```

> ℹ️ `spark-pipelines` 是 Spark 4.1 引入的 CLI,**子指令與參數仍在演進**;你的環境未必有此指令。
> 上面是示意——請以 `spark-pipelines --help` 與官方文件為準。這也是為什麼下一節我們改用
> **一定跑得起來**的命令式版本,親手感受差異。
""")

nb.divider("五、可跑的命令式對照:手刻一條 medallion pipeline")

nb.md("""
## 5. 用傳統命令式 PySpark 重現同一條 bronze→silver→gold(**這段請本機真的跑一次**)

現在把 SDP「幫你做的事」全部**攤開來自己做**,你就會很有感。我們對 `transactions.csv` 手刻三層:
- **bronze**:原始載入(不加工)。
- **silver**:清洗——過濾負 `amount`、去重、cast 型別。
- **gold**:依 `category` 聚合。

並且**自己**做這些 SDP 會自動幫你處理的事:手動決定執行順序、手動加資料品質檢查、手動處理「不合格就示警」。
每層落地成 Parquet(也可換暫存 view),模擬 medallion 的分層儲存。
""")

nb.code("""
# ---------- BRONZE:原始載入,原封不動保留 ----------
# 命令式:來源、格式、順序,全部得自己指定
bronze = (spark.read
          .option("header", True)
          .option("inferSchema", True)
          .csv("../data/transactions.csv"))

bronze.write.mode("overwrite").parquet("/tmp/medallion/bronze_txn")
print("bronze 筆數:", bronze.count())
bronze.printSchema()
bronze.show(5, truncate=False)
""")

nb.code("""
# ---------- SILVER:清洗(過濾負 amount、去重、cast 型別)----------
# 注意:這一步「必須」在 bronze 之後跑 —— 順序是你自己排的(SDP 會自動推導)
bronze_in = spark.read.parquet("/tmp/medallion/bronze_txn")

silver = (bronze_in
          # cast 型別:CSV 進來型別未必準,明確轉
          .withColumn("amount", F.col("amount").cast("double"))
          .withColumn("quantity", F.col("quantity").cast("int"))
          .withColumn("ts", F.col("ts").cast("timestamp"))
          # 清洗規則:過濾負 amount(這就是「手寫的資料品質規則」)
          .filter(F.col("amount") >= 0)
          # 去重:同一 txn_id 只留一筆
          .dropDuplicates(["txn_id"]))

silver.write.mode("overwrite").parquet("/tmp/medallion/silver_txn")
print("silver 筆數:", silver.count(), "(比 bronze 少的就是被清掉的髒資料)")
silver.show(5, truncate=False)
""")

nb.code("""
# ---------- 手動資料品質檢查(SDP 的 expectations 就是幫你做這件事)----------
# 命令式:檢查邏輯、要不要擋、怎麼示警,全都得自己寫
silver_chk = spark.read.parquet("/tmp/medallion/silver_txn")

total = silver_chk.count()
bad_amount = silver_chk.filter(F.col("amount") < 0).count()          # 應為 0(silver 已過濾)
null_category = silver_chk.filter(F.col("category").isNull()).count()
dup_txn = total - silver_chk.select("txn_id").distinct().count()

print(f"品質報告 → 總筆數={total}, 負amount={bad_amount}, 空category={null_category}, 重複txn={dup_txn}")

# 手動決定 action:這裡示範「warn」——不合格只示警不中止(等同 expect)
if null_category > 0:
    print(f"⚠️  警告:有 {null_category} 筆 category 為空(命令式:要不要擋、怎麼處理,得你自己決定)")
# 若要模擬 expect_or_fail,可改成:assert null_category == 0, "品質不合格,中止 pipeline"
""")

nb.code("""
# ---------- GOLD:依 category 聚合 ----------
# 一樣:這步得排在 silver 之後,而且 silver 一變、gold 就該重算 —— 命令式要你自己記得
silver_in = spark.read.parquet("/tmp/medallion/silver_txn")

gold = (silver_in
        .groupBy("category")
        .agg(F.count("*").alias("n"),
             F.round(F.sum("amount"), 2).alias("total_amount"),
             F.round(F.avg("amount"), 2).alias("avg_amount"))
        .orderBy(F.desc("total_amount")))

gold.write.mode("overwrite").parquet("/tmp/medallion/gold_by_category")
print("gold(依 category 聚合):")
gold.show(truncate=False)
""")

nb.code("""
# ---------- 手動編排(orchestration):把三層「按正確順序」串起來 ----------
# 這正是命令式的重擔:你得自己排序、自己重試、自己傳遞失敗。SDP 用 DAG 自動幫你做。
def run_bronze():
    df = (spark.read.option("header", True).option("inferSchema", True)
          .csv("../data/transactions.csv"))
    df.write.mode("overwrite").parquet("/tmp/medallion/bronze_txn")
    return df.count()

def run_silver():
    df = (spark.read.parquet("/tmp/medallion/bronze_txn")
          .withColumn("amount", F.col("amount").cast("double"))
          .filter(F.col("amount") >= 0)
          .dropDuplicates(["txn_id"]))
    df.write.mode("overwrite").parquet("/tmp/medallion/silver_txn")
    return df.count()

def run_gold():
    df = (spark.read.parquet("/tmp/medallion/silver_txn")
          .groupBy("category").agg(F.sum("amount").alias("total_amount")))
    df.write.mode("overwrite").parquet("/tmp/medallion/gold_by_category")
    return df.count()

# 順序是「寫死」的;真實系統還要加 try/except 重試、checkpoint 續跑、增量判斷……
pipeline = [("bronze", run_bronze), ("silver", run_silver), ("gold", run_gold)]
for name, step in pipeline:
    try:
        n = step()
        print(f"✅ {name} 完成,輸出 {n} 列")
    except Exception as e:
        print(f"❌ {name} 失敗:{e} —— 命令式要你自己決定重試/中止/續跑")
        break
""")

nb.md("""
### 對照:上面這些手工活,SDP 幫你做掉了哪些?

| 你剛剛手動做的事 | 命令式(上面的程式) | 宣告式(SDP) |
|------------------|----------------------|--------------|
| 執行順序 bronze→silver→gold | 寫死在 `pipeline` list 裡 | 從 `read.table` 相依**自動推導 DAG** |
| 讀上游 | 自己記得讀哪個 parquet 路徑 | `spark.read.table("上游名")`,框架管落地 |
| 資料品質檢查 | 自己 `count()` + `if` 示警 | `@dp.expect_or_drop(...)` 宣告即可 |
| 失敗處理 | 自己 `try/except` + `break` | 框架內建重試 / 續跑 |
| 增量 / 只算新資料 | 沒做(每次全量重算) | streaming table 自動增量 |
| lineage / 執行圖 | 沒有(要自己畫) | 框架自動產生 |

> 💡 感受到了嗎?命令式版本的**每一行編排程式碼,都是 bug 與維運負擔的來源**。
> SDP 的價值不是「語法更短」,而是**把「怎麼執行」這件事整個外包給框架**,讓你專注在「資料要長什麼樣」。
""")

nb.divider("六、與傳統 job 的對比、適用場景與限制")

nb.md("""
## 6. 什麼時候該用?什麼時候別用?

### 與「手寫 Airflow + Spark job」的對比
- **Airflow + Spark**:排程器(Airflow)負責 DAG 與觸發,但**每個 task 內部**的讀寫、增量、品質檢查
  還是你手寫的命令式 Spark。DAG 是你**手動宣告 task 相依**,不是從資料相依自動推導。
- **SDP**:DAG 從**資料集之間的讀取關係自動推導**,而且增量、重試、品質檢查是框架內建。
  你不需要另外維護一個排程器 DSL。

一句話:Airflow 管的是「**任務**之間的相依」;SDP 管的是「**資料表**之間的相依」,粒度與心智模型不同。

### 適用場景
- **ETL / ELT 的 medallion 架構**(bronze→silver→gold):SDP 的甜蜜點。
- 需要**資料品質治理**(把規則寫進表定義)與**lineage**(誰來自誰)的團隊。
- 批次 + 串流混合、且希望**少寫編排程式碼**的資料平台團隊。

### 限制與取捨(選型時要誠實面對)
- **新框架**:Spark 4.1 才進開源,API 仍在演進,踩到邊角案例的機率高。
- **生態未成熟**:相較 Airflow/dbt 等成熟工具,周邊整合、教學、社群範例都還少。
- **平台綁定考量**:DLT 綁 Databricks;開源 SDP 雖不綁平台,但**跨團隊技能與工具鏈**尚在養成。
- **可移植性**:DLT 與 SDP 語法相近但不完全相容,遷移仍需改寫與驗證。

> ℹ️ 選型建議:**先用命令式或 dbt/Airflow 把 pipeline 跑穩**,對 SDP 保持關注;
> 當團隊真的痛在「編排 + 品質 + lineage」且環境允許 Spark 4.1 時,再評估導入。
""")

nb.divider("七、踩坑與面試")

nb.md("""
## 7. 常見踩坑 ⚠️

> ⚠️ **把宣告式當命令式寫**:在 table 函式裡塞副作用(印 log 到外部、寫檔、呼叫 API、改全域狀態)。
> 宣告式函式應該是**純粹回傳一個 DataFrame**;框架可能為了推導 DAG 或增量而多次呼叫/延遲執行你的函式,
> 副作用會在意料之外的時機發生。**函式只描述資料,不做動作。**

> ⚠️ **循環相依(circular dependency)**:A 讀 B、B 又讀 A。框架無法對有環的圖排序,pipeline 直接報錯。
> medallion 應該是單向的 bronze→silver→gold,別讓下游回頭餵上游。

> ⚠️ **expectations 用錯 action**:把「偶爾會髒」的規則設成 `expect_or_fail`,結果一筆壞資料就
> **中止整條 pipeline**,半夜被叫起來。想清楚:這條規則違反時,該 **warn(觀測)/ drop(剔除)/ fail(絕不放行)**?
> 反過來,把「絕不能錯」的鐵律只設 warn,壞資料就一路流到 gold 汙染報表。

> ⚠️ **版本 / 環境不符導致無法執行**:`pyspark.pipelines` 模組或 `spark-pipelines` CLI 在你的版本不存在,
> 或把 DLT 範例原封不動搬到開源 SDP。**先確認版本、先 `dry-run`、先查該版本官方文件**,別假設語法通用。
""")

nb.md("""
## 8. 面試會問

**Q1:宣告式 pipeline 解決什麼問題?**
命令式 ETL 把「執行順序、增量、重試、資料品質、lineage」全壓在工程師身上,流程即程式、易錯難維護。
宣告式讓你只描述「有哪些資料表、怎麼定義、讀了誰」,由框架自動推導 DAG、處理增量與重試、套用品質約束、
產生 lineage——把「怎麼執行」外包給框架,降低編排的心智負擔與 bug 面積。

**Q2:DLT / SDP 與手寫 Airflow + Spark job 差在哪?**
Airflow 管的是**任務(task)之間的相依**,DAG 要你手動宣告,且每個 task 內部的讀寫/增量/品質仍是命令式手寫。
SDP 管的是**資料表之間的相依**,DAG 從資料讀取關係**自動推導**,增量、重試、expectations 皆框架內建。
另外 DLT 是 Databricks 託管、SDP 是 Spark 4.1 開源內建。

**Q3:expectations 是什麼?**
資料品質約束,宣告在 dataset 定義上。框架在資料流過時檢查條件,違反時依 action 處理:
**warn**(僅記錄)、**drop**(剔除違規列)、**fail**(中止 pipeline)。它把資料品質從散落的手寫檢查
變成表定義的一等公民,並可被觀測與追蹤。

**Q4:materialized view 與 streaming table 差在哪?**
materialized view 是**批次**重算的查詢結果(讀上游用 `spark.read.table`),適合聚合/報表層(gold);
streaming table 是**串流**持續增量攝取的表(讀上游用 `spark.readStream.table`),適合攝取/清洗層(bronze/silver)。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:替 silver 層加「多條」資料品質檢查(命令式)**

在上面的命令式 silver 之後,自己寫一段品質報告:分別統計
`amount < 0`、`quantity <= 0`、`category IS NULL`、`txn_id` 重複 的筆數,
並把它們印成一份報表。接著:把其中一條設成「**fail**」(用 `assert` 或 `raise` 中止),
其餘設成「warn」。想一想:哪一條該 fail、哪一條該 warn?這正是你在 SDP 裡選 expectations action 的思路。
""", starter="""silver_chk = spark.read.parquet("/tmp/medallion/silver_txn")
# 你的多條品質檢查 + warn / fail 決策
""")

nb.note("用你自己的話寫下:命令式 vs 宣告式,在『執行順序、增量、重試、品質、lineage』這五件事上各自誰負責?")

nb.exercise("""
**練習 2:改用 events.jsonl 當來源,手刻另一條 medallion**

以 `../data/events.jsonl`(欄位 `event_id, type, ts, user:{id,device}, props:{...}`)為 bronze 來源,
用命令式做:bronze(原始載入)→ silver(攤平巢狀欄位如 `user.id`、`user.device`,過濾 `type` 為空的列)
→ gold(依 `type` 與 `user.device` 聚合事件數)。每層落地 Parquet,並自己排執行順序。
""", starter="""events = spark.read.json("../data/events.jsonl")
events.printSchema()
# 你的 bronze / silver / gold
""")

nb.note("把你今天手動排的執行順序、手寫的品質檢查列出來——這些就是導入 SDP 後可以刪掉的程式碼。")

nb.exercise("""
**練習 3:把命令式 pipeline『翻譯』成 SDP 骨架(不需執行)**

把練習 2 的命令式 medallion,改寫成 SDP 的 **Python 裝飾器** 或 **SQL** 骨架
(參考第 4a / 4b 節)。標明哪層是 streaming table、哪層是 materialized view,
並替 silver 加上至少一條 `EXPECT`。這題重點是體會「同一條 pipeline,宣告式寫起來少了哪些編排程式碼」。
""", starter="""# [Spark 4.1+ / 視環境] 純骨架示意,不需在本機執行
# from pyspark import pipelines as dp   # 確切匯入路徑請查官方文件
#
# @dp.table(name="bronze_events")
# def bronze_events():
#     ...
""")

nb.md("""
## 📋 本課小抄

| 項目 | 重點 |
|------|------|
| 宣告式 vs 命令式 | 宣告「要什麼」由框架推導 vs 手寫「怎麼做」 |
| SDP 是什麼 | Spark **4.1** 開源的宣告式管線框架 |
| 淵源 | 源自 Databricks **DLT**;SDP 是開源版(不綁平台) |
| dataset / flow | 具名輸出(表/view)/ 送資料進 dataset 的邏輯 |
| streaming table | 串流增量攝取;`spark.readStream.table(...)`;bronze/silver |
| materialized view | 批次重算結果;`spark.read.table(...)`;gold |
| dependency DAG | 框架從**讀取關係**自動推導執行順序 |
| expectations | 品質約束:**warn / drop / fail** 三種 action |
| Python 骨架 | `@dp.table` / `@dp.materialized_view` / `@dp.temporary_view` / `@dp.expect*` |
| SQL 骨架 | `CREATE STREAMING TABLE` / `CREATE MATERIALIZED VIEW` / `CONSTRAINT ... EXPECT (...) ON VIOLATION DROP ROW` |
| 執行 | `spark-pipelines run` / `dry-run` / `init`(確切指令查文件)|
| 適用 | medallion ETL、需品質治理與 lineage 的團隊 |
| 別用 / 小心 | 新框架、生態未熟、平台綁定;版本/環境要先確認 |
| 命令式對照 | 手動排序 + 手寫品質檢查 + 手寫重試 = SDP 幫你外包的活 |

> ⚠️ 全課關鍵提醒:SDP API 仍在演進,本課裝飾器/SQL/CLI 名稱為**觀念性示意**,
> 以你所用 Spark 版本的**官方文件與 release notes** 為準。

## 📖 延伸閱讀
- Spark 官方文件(Declarative Pipelines,以 latest 為準):https://spark.apache.org/docs/latest/
- Spark 4.1 release notes / SQL 參考(確認 `CREATE STREAMING TABLE`、`CONSTRAINT EXPECT` 語法)
- Databricks Delta Live Tables(DLT)文件(理解淵源與概念對照)
- 指令自查:`spark-pipelines --help`、`spark-pipelines dry-run`
- 回顧:第 17–20 課(寫入格式、批次/串流、Structured Streaming、資料品質)
""")

nb.save("../notebooks/21_declarative_pipelines.ipynb")
