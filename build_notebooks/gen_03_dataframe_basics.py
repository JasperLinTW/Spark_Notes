from nbhelper import NB

nb = NB(title="第 03 課:DataFrame API 與 Spark SQL 核心操作")

nb.md("""
# 第 03 課:DataFrame API 與 Spark SQL 核心操作 🧱

這一課是整個階段 1 的「肌肉訓練」——範例最多、最紮實。DataFrame 是你未來 90% 時間都在用的 API,
一定要練到「想得到就寫得出」。我們會從**建立** DataFrame 開始,一路到 **window function** 與 **Spark SQL**,
每個操作都給可跑範例並解讀輸出。

> 用到的資料:`../data/users.csv`、`../data/transactions.csv`、`../data/taxi_trips.csv`、`../data/zones.csv`。
""")

nb.md("""
## 學習目標
- 用**多種方式**建立 DataFrame:`range`、Python list、CSV(三種 schema 策略)、JSON、Parquet。
- 熟練欄操作:`select` / `selectExpr` / `withColumn` / `cast` / `F.col` vs 字串 / `F.lit`。
- 熟練過濾、缺值處理(`na.drop/fill/replace`)。
- 熟練 `groupBy` 聚合與各種 `join`(含欄名衝突處理)。
- **重點**:掌握 **window function**(排名、`lag/lead`、rolling sum)。
- 會用 **Spark SQL**(`createOrReplaceTempView` + `spark.sql`),並理解它與 DataFrame API 等價、可混用。
- 會用 `write` 落地(mode / format / partitionBy)。
""")

nb.md("""
## 先修 / 前置
- 已完成 **第 00–02 課**(SparkSession、lazy evaluation、job/stage/task)。
- 知道 **transformation vs action**、`explain()` 裡 `Exchange` = shuffle。
- 本課大量使用 `pyspark.sql.functions as F` 與 `pyspark.sql.types as T`。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("SparkNotes-第03課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、建立 DataFrame(多種來源)")

nb.md("""
## 1. 從 range / Python list 建立

最快的兩種「造資料」方式,寫測試、驗證想法時很好用。
""")

nb.code("""
# (a) spark.range:產生單欄 id 的 DataFrame(分散在多個 partition)
r = spark.range(0, 5)
r.show()
print("partition 數:", r.rdd.getNumPartitions())

# (b) 從 Python list of tuples 建立,並指定欄名
rows = [(1, "Alice", 34), (2, "Bob", 45), (3, "Cathy", 29)]
people = spark.createDataFrame(rows, ["id", "name", "age"])
people.show()
people.printSchema()   # 型別由 Spark 從資料推斷(這裡 long/string/long)
""")

nb.md("""
## 2. 讀 CSV:三種 schema 策略(重要)

讀 CSV 有三種決定 schema 的方式,**取捨影響效能與正確性**:

| 策略 | 寫法 | 優點 | 缺點 |
|------|------|------|------|
| ① 只有 header,不推型別 | `option("header", True)` | 快(不掃資料) | **所有欄都是 string** |
| ② header + inferSchema | 再加 `option("inferSchema", True)` | 省事、有型別 | **要多掃一遍資料**(額外 job)、型別可能猜錯 |
| ③ 顯式 schema(推薦) | `.schema(mySchema)` | **不掃資料、型別可控、最快** | 要自己寫 schema |

> 經驗法則:**正式 pipeline 一律用顯式 schema**。`inferSchema` 只適合探索期的一次性檢視。
""")

nb.code("""
# 策略 ①:只有 header → 全部都是 string(注意 age/amount 也是字串!)
u1 = spark.read.option("header", True).csv("../data/users.csv")
print("=== 策略①:只 header,型別全 string ===")
u1.printSchema()

# 策略 ②:inferSchema → 有型別,但為了推型別要「多掃一遍資料」(第 01 課提過的成本)
u2 = spark.read.option("header", True).option("inferSchema", True).csv("../data/users.csv")
print("=== 策略②:inferSchema,型別被推斷出來(但多掃一遍) ===")
u2.printSchema()
""")

nb.code("""
# 策略 ③:顯式 schema(推薦)——用 StructType 明確定義,不掃資料、型別可控
users_schema = T.StructType([
    T.StructField("user_id",     T.IntegerType(), nullable=False),
    T.StructField("signup_date", T.DateType(),    nullable=True),
    T.StructField("country",     T.StringType(),  nullable=True),
    T.StructField("tier",        T.StringType(),  nullable=True),
    T.StructField("age",         T.IntegerType(), nullable=True),
])
users = (spark.read.option("header", True)
         .schema(users_schema)              # 明確給 schema → 不需 inferSchema
         .csv("../data/users.csv"))
print("=== 策略③:顯式 schema ===")
users.printSchema()
users.show(5)
""")

nb.code("""
# 為 taxi 資料定義顯式 schema(之後第 05 課專案會用到,這裡先熟悉寫法)
taxi_schema = T.StructType([
    T.StructField("trip_id",          T.IntegerType()),
    T.StructField("vendor_id",        T.StringType()),
    T.StructField("pickup_datetime",  T.TimestampType()),
    T.StructField("dropoff_datetime", T.TimestampType()),
    T.StructField("passenger_count",  T.IntegerType()),   # 有缺值 → 允許 null
    T.StructField("trip_distance",    T.DoubleType()),
    T.StructField("pickup_zone",      T.IntegerType()),
    T.StructField("dropoff_zone",     T.IntegerType()),
    T.StructField("payment_type",     T.StringType()),
    T.StructField("fare_amount",      T.DoubleType()),
    T.StructField("tip_amount",       T.DoubleType()),
    T.StructField("total_amount",     T.DoubleType()),
])
taxi = spark.read.option("header", True).schema(taxi_schema).csv("../data/taxi_trips.csv")
taxi.printSchema()
print("taxi 筆數:", taxi.count())
""")

nb.md("""
## 3. 讀 JSON / Parquet

- **JSON**:`spark.read.json(path)`,支援巢狀。逐行 JSON(JSON Lines)直接讀即可。
- **Parquet**:`spark.read.parquet(path)`,**schema 內嵌在檔案裡**,不需 inferSchema,是分析首選(第 01 課)。
""")

nb.code("""
# 讀 JSON(events.jsonl 是巢狀半結構化;第 08 課會深入 from_json / VARIANT,這裡先看它長怎樣)
events = spark.read.json("../data/events.jsonl")
events.printSchema()          # 注意 user、props 是巢狀 struct
events.show(3, truncate=False)
""")

nb.code("""
# 先把 users 寫成 Parquet,再讀回來 —— 示範 Parquet 自帶 schema
users.write.mode("overwrite").parquet("/tmp/users_parquet")
users_pq = spark.read.parquet("/tmp/users_parquet")
print("Parquet 讀回,schema 自動帶入(不需 inferSchema):")
users_pq.printSchema()
""")

nb.divider("二、檢視 DataFrame")

nb.md("""
## 4. 檢視:show / printSchema / dtypes / describe / summary / count

探索一份新資料時的標準動作。
""")

nb.code("""
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

txn.show(5)                       # 看前幾筆
txn.printSchema()                 # 看 schema
print("dtypes:", txn.dtypes)      # 欄名 + 型別的 list
print("欄名:", txn.columns)
print("總筆數:", txn.count())
""")

nb.code("""
# describe:count/mean/stddev/min/max(數值欄);summary:可加百分位數
txn.describe("amount", "quantity").show()

# summary 更完整(含 25%/50%/75% 分位數)——對抓離群值很有用
txn.select("amount").summary("count", "min", "25%", "50%", "75%", "max").show()
""")

nb.md("""
### 看懂輸出
- `describe` / `summary` 內部其實會**觸發 job**(要掃資料算統計),對大表別亂用整表 summary。
- `summary` 的分位數是**近似值**(用 approximate quantile 演算法),但對抓離群、看分佈已足夠。
""")

nb.divider("三、欄操作")

nb.md("""
## 5. select / selectExpr / withColumn / rename / drop / cast

**`F.col("x")` vs 字串 `"x"`**:多數 API 兩者都收。但需要「對欄做運算」時必須用 `F.col`(或 `df["x"]`),
因為字串只是欄名,不能 `+ - * /`。`F.lit(v)` 把**常數**包成一個欄(不然 Spark 會把它當欄名找)。
""")

nb.code("""
# select:選欄;可混用字串、F.col、運算式
txn.select("txn_id", "category", F.col("amount")).show(3)

# 對欄做運算一定要用 F.col;F.lit 把常數變成欄
txn.select(
    F.col("amount"),
    (F.col("amount") * 1.05).alias("amount_with_tax"),   # 運算 → 必須 F.col
    F.lit("USD").alias("currency"),                       # 常數 → 必須 F.lit
).show(3)
""")

nb.code("""
# selectExpr:用 SQL 運算式字串,常常更簡潔
txn.selectExpr(
    "txn_id",
    "amount * 1.05 as amount_with_tax",
    "upper(category) as category_upper",
).show(3)
""")

nb.code("""
# withColumn:新增/覆寫一欄;withColumnRenamed:改欄名;drop:刪欄
df = (txn
      .withColumn("amount_int", F.col("amount").cast(T.IntegerType()))   # cast 轉型
      .withColumn("is_big", F.col("amount") > 100)                       # 布林欄
      .withColumnRenamed("ts", "event_time")                            # 改名
      .drop("quantity"))                                                # 刪欄
df.show(3)
df.printSchema()
""")

nb.md("""
> ⚠️ 連續很多次 `withColumn` 會讓計畫變長、也較難讀。Spark 3.3+ 可用 **`withColumns({...})`** 一次加多欄:
> `df.withColumns({"a": expr1, "b": expr2})`,更有效率也更清楚。
""")

nb.code("""
# withColumns 一次加多欄(Spark 3.3+)
df2 = txn.withColumns({
    "amount_with_tax": F.col("amount") * 1.05,
    "big_flag": F.when(F.col("amount") > 100, F.lit("BIG")).otherwise(F.lit("small")),
})
df2.select("amount", "amount_with_tax", "big_flag").show(3)
""")

nb.divider("四、過濾與缺值")

nb.md("""
## 6. 過濾:filter/where、多條件、isNull、isin、between、like/rlike

`filter` 與 `where` **完全等價**(where 只是別名,給 SQL 味)。多條件用 `&`(and)、`|`(or)、`~`(not),
**每個條件務必用括號包起來**(運算子優先序的坑)。
""")

nb.code("""
# 多條件:注意每個條件都要用括號!
txn.filter((F.col("amount") > 100) & (F.col("category") == "electronics")).show(3)

# where 等價寫法(也可直接寫 SQL 字串)
txn.where("amount > 100 AND category = 'electronics'").show(3)
""")

nb.code("""
# isin / between / like / rlike / isNull / isNotNull
txn.filter(F.col("category").isin("books", "toys")).show(3)          # 在集合內
txn.filter(F.col("amount").between(100, 200)).show(3)                # 閉區間 [100,200]
txn.filter(F.col("category").like("elect%")).show(3)                # SQL like(% 萬用)
txn.filter(F.col("category").rlike("^(books|toys)$")).show(3)       # 正則表示式

# null 判斷(taxi 的 passenger_count 有缺值)
taxi.filter(F.col("passenger_count").isNull()).select("trip_id", "passenger_count").show(3)
print("缺 passenger_count 的筆數:", taxi.filter(F.col("passenger_count").isNull()).count())
""")

nb.md("""
## 7. 缺值處理:na.drop / na.fill / na.replace

`df.na` 提供缺值處理:
- `na.drop(how, thresh, subset)`:丟掉含 null 的列。`how="any"`(任一欄 null 就丟)/ `"all"`(全 null 才丟)。
- `na.fill(value, subset)`:用指定值補。
- `na.replace(old, new)`:值替換。
""")

nb.code("""
# 用 taxi 的缺值來示範
print("原始筆數:", taxi.count())

# drop:passenger_count 為 null 的列丟掉
print("drop 掉 passenger_count 為 null 後:",
      taxi.na.drop(subset=["passenger_count"]).count())

# fill:把 passenger_count 的 null 補成 1(合理預設:至少 1 位乘客)
filled = taxi.na.fill({"passenger_count": 1})
print("fill 後仍為 null 的筆數:", filled.filter(F.col("passenger_count").isNull()).count())

# replace:把 payment_type 的 'no_charge' 換成 'free'
taxi.na.replace({"no_charge": "free"}, subset=["payment_type"]) \\
    .select("payment_type").distinct().show()
""")

nb.divider("五、聚合(groupBy)")

nb.md("""
## 8. groupBy 聚合

`groupBy(...)` 之後接聚合函數。可用捷徑(`count/sum/avg/min/max`),
或用 `agg(...)` 一次做**多個**聚合並命名。
""")

nb.code("""
# 捷徑聚合
txn.groupBy("category").count().orderBy("category").show()
txn.groupBy("category").avg("amount").show(3)

# agg:一次多個聚合 + 命名(推薦,最清楚)
txn.groupBy("category").agg(
    F.count("*").alias("n"),
    F.round(F.sum("amount"), 2).alias("total"),
    F.round(F.avg("amount"), 2).alias("avg_amt"),
    F.min("amount").alias("min_amt"),
    F.max("amount").alias("max_amt"),
).orderBy(F.col("total").desc()).show()
""")

nb.code("""
# countDistinct vs approx_count_distinct(大資料算精確 distinct 很貴 → 近似版快很多)
txn.agg(
    F.countDistinct("user_id").alias("exact_distinct_users"),
    F.approx_count_distinct("user_id").alias("approx_distinct_users"),
).show()
""")

nb.md("""
### 看懂輸出
- `countDistinct` 要做一次昂貴的**全域去重(shuffle)**;`approx_count_distinct` 用 **HyperLogLog**,
  以極小記憶體換到「誤差約 1–2%」的近似值,大資料上快非常多。
- 儀表板類「大約多少 UV」用近似版就好;對帳類要精確才用 `countDistinct`。
""")

nb.divider("六、Join")

nb.md("""
## 9. Join:inner / left / right / outer / left_semi / left_anti

用 `users`(維度)+ `transactions`(事實)示範。join 的三個重點:
1. **join 條件**寫法;2. **join 類型**;3. **欄名衝突**處理(兩表都有 `user_id`)。
""")

nb.code("""
users_small = users.select("user_id", "country", "tier")
txn_small = txn.select("txn_id", "user_id", "category", "amount")

# inner join:兩邊都有才留。用「同名欄 list」寫法 → 結果只保留一個 user_id(不衝突)
inner = txn_small.join(users_small, on="user_id", how="inner")
inner.show(3)
print("inner 筆數:", inner.count())
""")

nb.code("""
# 各種 join 類型比較(用小資料看清楚語義)
left_tbl  = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "l"])
right_tbl = spark.createDataFrame([(2, "x"), (3, "y"), (4, "z")], ["id", "r"])

print("inner(交集):");      left_tbl.join(right_tbl, "id", "inner").orderBy("id").show()
print("left(左全留):");     left_tbl.join(right_tbl, "id", "left").orderBy("id").show()
print("right(右全留):");    left_tbl.join(right_tbl, "id", "right").orderBy("id").show()
print("outer(兩邊全留):");  left_tbl.join(right_tbl, "id", "outer").orderBy("id").show()
print("left_semi(左邊「有對到」的列,不帶右欄):"); left_tbl.join(right_tbl, "id", "left_semi").orderBy("id").show()
print("left_anti(左邊「沒對到」的列):");          left_tbl.join(right_tbl, "id", "left_anti").orderBy("id").show()
""")

nb.md("""
### left_semi / left_anti 很好用
- `left_semi`:等於「`WHERE user_id IN (右表)`」,但**只回左表欄位**、且**不會因右表重複而放大列數**。
- `left_anti`:等於「`WHERE user_id NOT IN (右表)`」——找「沒下過單的使用者」「找不到維度的孤兒資料」超好用。
""")

nb.code("""
# 欄名衝突:當兩表用「不同欄名」的條件 join,兩邊的 join key 都會保留 → 可能同名衝突
a = txn_small.withColumnRenamed("user_id", "uid")
# 用運算式條件 join,兩邊 key 都在 → 之後 select 要指明來源
joined = a.join(users_small, a["uid"] == users_small["user_id"], "inner")
print("欄位:", joined.columns, " ← uid 與 user_id 同時存在")
# 明確指定要哪一欄,避免 ambiguous 錯誤
joined.select(a["uid"], users_small["country"], "amount").show(3)
""")

nb.md("""
> ⚠️ **欄名衝突踩坑**:若兩表有同名欄(非 join key),直接 `select("該欄")` 會報 **ambiguous** 錯誤。
> 解法:(a) join 前先 `withColumnRenamed` 改名;(b) 用 `df["欄"]` 指明來源;(c) 用 `on="共同欄名"` 的 list 寫法讓 Spark 自動合併 key 欄。
""")

nb.divider("七、排序")

nb.md("""
## 10. 排序:orderBy / sort、asc / desc、多欄
`orderBy` 與 `sort` 等價。排序是 **wide transformation(要 shuffle)**,大表上小心成本。
""")

nb.code("""
agg = txn.groupBy("category").agg(F.round(F.sum("amount"), 2).alias("total"))

agg.orderBy(F.col("total").desc()).show()                  # 單欄 降冪
agg.orderBy(F.asc("category")).show()                      # 單欄 升冪

# 多欄排序:先 category 升冪,再 total 降冪
txn.orderBy(F.col("category").asc(), F.col("amount").desc()).show(5)

# null 的排序位置可控:asc_nulls_last / desc_nulls_first
taxi.orderBy(F.col("passenger_count").asc_nulls_last()).select("trip_id", "passenger_count").show(5)
""")

nb.divider("八、Window Function(重點)")

nb.md("""
## 11. Window Function 🎯

一般 `groupBy` 聚合會**把多列壓成一列**;而 **window function** 讓你在「每一列」上,
針對「一個視窗(一群相關的列)」做計算,**保留原始列數**。這是做「排名、累積、與前一列比較」的關鍵武器。

視窗三要素:
```
Window.partitionBy(分組欄)      # 把資料切成一組一組(每個 user 一組)
      .orderBy(排序欄)          # 組內排序(排名、lag/lead、rolling 都需要)
      .rowsBetween(起, 迄)      # (選用)定義移動視窗範圍
```

常見函數:
- **排名**:`row_number()`(無並列,1,2,3)、`rank()`(有並列跳號,1,1,3)、`dense_rank()`(有並列不跳號,1,1,2)。
- **偏移**:`lag(col, n)`(看前 n 列)、`lead(col, n)`(看後 n 列)。
- **累積/移動**:`sum/avg` 搭配 `rowsBetween` / `rangeBetween`。
""")

nb.code("""
# 準備:每個 user 的交易(帶時間、金額)
tx = (spark.read.option("header", True).option("inferSchema", True)
      .csv("../data/transactions.csv")
      .select("user_id", "ts", "category", "amount"))

# 為了看得清楚,聚焦幾個 user
sample_users = [1, 2]
tx_s = tx.filter(F.col("user_id").isin(sample_users))

# 視窗:每個 user 一組,依時間排序
w = Window.partitionBy("user_id").orderBy("ts")

ranked = tx_s.withColumn("row_num",    F.row_number().over(w)) \\
             .withColumn("rank",       F.rank().over(w)) \\
             .withColumn("dense_rank", F.dense_rank().over(w))
ranked.orderBy("user_id", "ts").show(20, truncate=False)
""")

nb.code("""
# lag / lead:看「上一筆 / 下一筆」交易金額,並算與上一筆的差額
w = Window.partitionBy("user_id").orderBy("ts")
diff = (tx_s
        .withColumn("prev_amount", F.lag("amount", 1).over(w))       # 上一筆金額
        .withColumn("next_amount", F.lead("amount", 1).over(w))      # 下一筆金額
        .withColumn("delta_vs_prev", F.col("amount") - F.col("prev_amount")))
diff.orderBy("user_id", "ts").show(20, truncate=False)
""")

nb.md("""
### 看懂輸出
- 每個 user 的**第一筆** `prev_amount` 是 `null`(沒有更早的交易),**最後一筆** `next_amount` 是 `null`。這很正常。
- `row_number` 一定是 1,2,3…;若 `ts` 有並列,`rank`/`dense_rank` 才會顯出差異(rank 跳號、dense_rank 不跳)。
""")

nb.code("""
# rolling sum(累積消費):rowsBetween(unboundedPreceding, currentRow) = 從第一筆累加到當前列
w_cum = Window.partitionBy("user_id").orderBy("ts") \\
              .rowsBetween(Window.unboundedPreceding, Window.currentRow)

cum = tx_s.withColumn("cumulative_spend", F.round(F.sum("amount").over(w_cum), 2))
cum.orderBy("user_id", "ts").show(20, truncate=False)
""")

nb.code("""
# 移動平均:最近 3 筆(前 2 筆 + 當前列)的平均金額
w_move = Window.partitionBy("user_id").orderBy("ts").rowsBetween(-2, Window.currentRow)
moving = tx_s.withColumn("moving_avg_3", F.round(F.avg("amount").over(w_move), 2))
moving.orderBy("user_id", "ts").show(20, truncate=False)
""")

nb.md("""
### rowsBetween vs rangeBetween(常混淆)
- **`rowsBetween`**:以「**列的位置**」算範圍(前 2 列、後 1 列)。與值無關。
- **`rangeBetween`**:以「**排序欄的值**」算範圍(例如「當前值往前 100 元以內的列」)。與值有關。
- 大多數「前 N 筆」需求用 `rowsBetween`;「某個數值/時間區間內」才用 `rangeBetween`。
""")

nb.divider("九、Spark SQL")

nb.md("""
## 12. Spark SQL:DataFrame API 與 SQL 等價、可混用

先用 `createOrReplaceTempView` 把 DataFrame 註冊成一張「臨時表」,就能用 `spark.sql("...")` 下 SQL。
**DataFrame API 與 SQL 底層都經過同一個 Catalyst 優化器,效能相同、可自由混用。**
""")

nb.code("""
txn.createOrReplaceTempView("transactions")
users.createOrReplaceTempView("users")

# 純 SQL
top = spark.sql('''
    SELECT category,
           ROUND(SUM(amount), 2) AS total,
           COUNT(*)              AS n
    FROM transactions
    GROUP BY category
    ORDER BY total DESC
''')
top.show()
""")

nb.code("""
# 混用:SQL 查出來的結果是 DataFrame,可以繼續接 DataFrame API
spark.sql("SELECT * FROM transactions WHERE amount > 100") \\
     .groupBy("category").count() \\
     .orderBy(F.col("count").desc()) \\
     .show()

# 反過來:DataFrame API 建的結果也可註冊成 view 再下 SQL
txn.filter("amount > 400").createOrReplaceTempView("big_txn")
spark.sql("SELECT category, COUNT(*) n FROM big_txn GROUP BY category ORDER BY n DESC").show()
""")

nb.md("""
### 證明兩者等價:比 explain 的物理計畫
DataFrame API 版與 SQL 版,若邏輯相同,**產生的物理計畫幾乎一模一樣**。這就是「用哪個都行、看團隊習慣」的底氣。
""")

nb.code("""
api_ver = txn.groupBy("category").agg(F.sum("amount").alias("total"))
sql_ver = spark.sql("SELECT category, SUM(amount) AS total FROM transactions GROUP BY category")

print("=== API 版物理計畫 ===")
api_ver.explain()
print("\\n=== SQL 版物理計畫(應該幾乎相同) ===")
sql_ver.explain()
""")

nb.divider("十、寫出資料")

nb.md("""
## 13. 寫出:write.mode / format / partitionBy

- **mode**:`overwrite`(覆蓋)/ `append`(附加)/ `error`(預設,已存在就報錯)/ `ignore`(已存在就跳過)。
- **format**:`parquet`(預設、首選)/ `csv` / `json` / `orc` …。
- **partitionBy**:依某欄把輸出**分目錄**存放 → 之後查詢可做 **partition pruning**(第 16 課)。
""")

nb.code("""
import os, glob

# 依 category 分區寫出 Parquet
out = "/tmp/txn_by_category"
txn.write.mode("overwrite").partitionBy("category").parquet(out)

# 看產生的目錄結構:每個 category 一個 category=xxx/ 子目錄
print("輸出目錄(注意 category=... 分區目錄):")
for p in sorted(glob.glob(out + "/*"))[:8]:
    print("  ", os.path.basename(p))

# 讀回時,若查詢帶 category 條件 → 只讀對應目錄(partition pruning)
back = spark.read.parquet(out)
print("讀回筆數:", back.count())
back.filter("category = 'books'").explain()   # 看計畫是否只掃 books 分區
""")

nb.md("""
> ⚠️ `partitionBy` 別用**高基數(cardinality 很高)**的欄(如 user_id),會產生**海量小目錄/小檔**,
> 反而拖垮效能(small files problem,第 16 課)。分區欄要選**基數適中、常被拿來過濾**的欄(如日期、地區、category)。
""")

nb.divider("踩坑總結與面試點")

nb.md("""
## 14. 踩坑與面試點

> ⚠️ **inferSchema 的成本**:`inferSchema=True` 會**多掃一遍資料**(去 UI 會看到多一個 job)。大檔就用顯式 schema。

> ⚠️ **join 欄名重複**:非 join key 的同名欄會造成 ambiguous;用 rename / `df["欄"]` / `on=list` 解決。

> ⚠️ **null 在比較與聚合的行為**:
> - `null = null` 的結果是 **null(不是 True)**;要比 null 用 `isNull()` / `<=>`(null-safe equal)。
> - **聚合預設忽略 null**:`avg`/`sum`/`count(col)` 不算 null 的列;但 `count(*)` 會算整列。
> - Spark 4.x **ANSI mode 預設開啟**,型別不合、除以零等會**直接報錯而非給 null**(第 08 課深入)。這讓錯誤更早暴露。

> **面試題:groupBy 聚合 vs window function 差在哪?**
> groupBy 會**縮減列數**(每組一列);window **保留原列數**,在每列旁附上「該組的計算結果」。要排名、累積、與前後列比較 → window。

> **面試題:countDistinct 很慢怎麼辦?**
> 用 `approx_count_distinct`(HyperLogLog),誤差約 1–2%,記憶體與速度好非常多,適合儀表板類需求。
""")

nb.code("""
# 驗證 null 行為
demo = spark.createDataFrame([(1, 10.0), (2, None), (3, 30.0)], ["id", "v"])
demo.select(
    F.count("*").alias("count_star"),        # 3(算整列)
    F.count("v").alias("count_v"),           # 2(忽略 null)
    F.avg("v").alias("avg_v"),               # (10+30)/2 = 20(忽略 null,不是 /3)
    F.sum("v").alias("sum_v"),               # 40
).show()

# null = null 給 null;要用 <=>(null-safe)才會 True
demo.select(
    (F.lit(None) == F.lit(None)).alias("null_eq_null"),        # null
    (F.lit(None).eqNullSafe(F.lit(None))).alias("null_safe"),  # true
).show()
""")

nb.divider("練習")

nb.exercise("""
**練習 1(taxi 多查詢)**

用顯式 schema 讀 `../data/taxi_trips.csv`,回答:
1. 每種 `payment_type` 各有幾筆、平均 `fare_amount`?
2. `trip_distance` 前 10 大的行程(排除負值)。
3. 各 `vendor_id` 的總營收 `sum(total_amount)`,由高到低。
""", starter="""taxi_schema = None  # 沿用前面定義的 taxi_schema
taxi = spark.read.option("header", True).schema(taxi_schema).csv("../data/taxi_trips.csv")
# 你的三個查詢
""")

nb.exercise("""
**練習 2(join)**

把 `transactions` 與 `users` join 起來,算出「**每個國家(country)** 的總消費金額與交易筆數」,由高到低排序。
再用 `left_anti` 找出「**從未有任何交易**的使用者」有幾位。
""", starter="# 你的作答(提示:txn join users on user_id;left_anti 找孤兒)\n")

nb.exercise("""
**練習 3(window,進階)**

對 `transactions`,對**每個 user**:
1. 用 `row_number` 標出每筆交易是他的第幾筆(依 ts)。
2. 算每個 user 的**累積消費**(rolling sum)。
3. 用 `lag` 算「距離上一筆交易的金額變化」。
4. (挑戰)找出每個 user **金額最高的那一筆**交易(提示:`row_number` over 依 amount desc,取 = 1)。
""", starter="""from pyspark.sql.window import Window
# w = Window.partitionBy("user_id").orderBy("ts")
# 你的作答
""")

nb.note("把「三種讀 CSV 策略的取捨」「join 六種類型語義」「window 三要素與 rowsBetween/rangeBetween 差異」「null 在比較/聚合的行為」用自己的話整理成一張表。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 API |
|------|----------|
| 建立 | `spark.range` / `createDataFrame(rows, cols)` / `read.csv/json/parquet` |
| CSV schema | ① header 全 string ② +inferSchema(多掃一遍) ③ **顯式 schema(推薦)** |
| 檢視 | `show` / `printSchema` / `dtypes` / `describe` / `summary` / `count` |
| 欄操作 | `select` / `selectExpr` / `withColumn(s)` / `withColumnRenamed` / `drop` / `cast` |
| 欄 vs 常數 | 運算用 `F.col`;常數用 `F.lit` |
| 過濾 | `filter`/`where`、`&\\|~`(要括號)、`isin`/`between`/`like`/`rlike`/`isNull` |
| 缺值 | `na.drop` / `na.fill` / `na.replace` |
| 聚合 | `groupBy().agg(...)`;`countDistinct` vs `approx_count_distinct` |
| Join | inner/left/right/outer/**left_semi**/**left_anti**;衝突用 rename / `df["c"]` / `on=list` |
| 排序 | `orderBy`/`sort`、`asc/desc`、`asc_nulls_last`(wide,會 shuffle) |
| Window | `partitionBy().orderBy()`;`row_number/rank/dense_rank`、`lag/lead`、`rowsBetween` |
| Spark SQL | `createOrReplaceTempView` + `spark.sql`;與 API **等價可混用** |
| 寫出 | `write.mode().format().partitionBy().save()`;分區欄選**低基數常過濾** |

## 📖 延伸閱讀
- DataFrame API:https://spark.apache.org/docs/latest/sql-programming-guide.html
- Functions 一覽:https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html
- Window 函數:https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-window.html
- 下一課:`04_rdd_conceptual` —— DataFrame 底層的 RDD、以及何時才需要碰它。
""")

nb.save("../notebooks/03_dataframe_basics.ipynb")
