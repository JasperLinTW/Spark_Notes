from nbhelper import NB

nb = NB(title="第 05 課:綜合實作 — NYC Taxi 端到端 ETL")

nb.md("""
# 第 05 課:綜合實作 — NYC Taxi 端到端 ETL 🚕

這是階段 1 的**驗收專案**。你會像真正的資料工程師一樣,跑一條完整的 ETL:
**讀取(顯式 schema)→ 探索(EDA)→ 清洗髒資料 → join 維度 → 聚合分析 → 輸出分區 Parquet → 驗證**。

資料 `../data/taxi_trips.csv` **刻意含髒資料**(缺值、負距離、離群車資、時間顛倒、重複列),
就是要你練「在真實世界裡,資料永遠是髒的」。每一步我們都會問:**為什麼這樣清?**

> 用到:`../data/taxi_trips.csv`(約 6 萬列,含髒資料)、`../data/zones.csv`(區域維度)。
""")

nb.md("""
## 學習目標
- 用**顯式 schema** 讀入髒 CSV,並理解為何不用 `inferSchema`。
- 做完整 **EDA**:count / describe / 缺值統計 / 分佈 / 找出各類髒資料。
- 有**理由地**清洗:去重、過濾不合理值、缺值處理、型別轉換、加衍生欄。
- **join** zones 維度,補上 pickup/dropoff 的 borough。
- 做多個**聚合分析**(每小時載客、各 borough 車資、payment 佔比、小費率),並用 **window** 算排名。
- **輸出分區 Parquet**,理解分區策略與 small files 取捨(連到第 16 課)。
- **驗證**輸出:讀回、對筆數、看目錄結構。
""")

nb.md("""
## 先修 / 前置
- 需先完成 **第 01–04 課**(shuffle、DataFrame 操作、window、寫出、RDD 觀念)。
- 這份是「動手做」課,建議**每跑一步就去 Spark UI 看**發生了什麼(job/stage/shuffle)。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("SparkNotes-第05課-TaxiETL")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 專案目標(先想清楚要交付什麼)

我們要產出一份「**乾淨、可分析**」的計程車行程資料表,並回答幾個商業問題:
- 一天中**哪些時段**最忙(每小時載客量)?
- 哪個 **borough** 的平均車資最高?
- 各 **payment_type** 的佔比?
- **小費率**(tip / fare)的分佈與高低?

最終**輸出成分區 Parquet**,模擬「清洗後的資料落地到資料湖,供下游 BI / ML 使用」。

ETL 流程:
```
raw CSV(髒) → [讀取+schema] → [EDA 探索] → [清洗] → [join 維度] → [衍生欄]
            → [聚合分析] → [輸出分區 Parquet] → [驗證讀回]
```
""")

nb.divider("步驟 1:讀取(顯式 schema)")

nb.md("""
## 步驟 1:用顯式 schema 讀入

為什麼**不用** `inferSchema`?
1. **成本**:inferSchema 要多掃一遍資料(第 01/03 課)。
2. **正確性**:髒資料會讓推斷「猜錯型別」(例如某欄混入怪值,被推成 string)。
3. **可控**:我們**明確**知道每欄該是什麼型別,缺值欄要允許 null。

注意:`passenger_count` 有空字串缺值,所以設成可為 null 的 `IntegerType`;時間欄用 `TimestampType`。
""")

nb.code("""
taxi_schema = T.StructType([
    T.StructField("trip_id",          T.IntegerType()),
    T.StructField("vendor_id",        T.StringType()),
    T.StructField("pickup_datetime",  T.TimestampType()),
    T.StructField("dropoff_datetime", T.TimestampType()),
    T.StructField("passenger_count",  T.IntegerType()),   # 有空值 → null
    T.StructField("trip_distance",    T.DoubleType()),
    T.StructField("pickup_zone",      T.IntegerType()),
    T.StructField("dropoff_zone",     T.IntegerType()),
    T.StructField("payment_type",     T.StringType()),
    T.StructField("fare_amount",      T.DoubleType()),
    T.StructField("tip_amount",       T.DoubleType()),
    T.StructField("total_amount",     T.DoubleType()),
])

raw = (spark.read
       .option("header", True)
       .schema(taxi_schema)
       .csv("../data/taxi_trips.csv"))

raw.printSchema()
print("原始筆數(含髒資料):", raw.count())
raw.show(5, truncate=False)
""")

nb.md("""
> 💡 UI 觀察:`count()` 觸發一個 job。因為我們用**顯式 schema**,讀檔階段**沒有**額外的 schema inference job
> —— 對照第 03 課,若用 `inferSchema` 這裡會多一個 job。
""")

nb.divider("步驟 2:EDA 探索(先看清楚資料多髒)")

nb.md("""
## 步驟 2:探索式資料分析(EDA)

清洗**之前**一定要先「看清楚問題」。我們逐項找出髒資料的**種類與規模**,
才能決定每一種要怎麼處理(丟掉?修正?補值?)。
""")

nb.code("""
# (a) 數值欄整體統計:一眼看出離群(注意 fare_amount 的 max 會大到誇張、trip_distance 有負值)
raw.select("passenger_count", "trip_distance", "fare_amount", "tip_amount", "total_amount") \\
   .summary("count", "min", "25%", "50%", "75%", "max").show()
""")

nb.code("""
# (b) 缺值統計:每一欄有多少 null(passenger_count 應該最多)
total = raw.count()
null_counts = raw.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c) for c in raw.columns
])
print("各欄 null 數量:")
null_counts.show(truncate=False)
print(f"(總筆數 {total};passenger_count 的缺值最值得注意)")
""")

nb.code("""
# (c) 分佈:類別欄看看有哪些值、各多少
print("payment_type 分佈:")
raw.groupBy("payment_type").count().orderBy(F.col("count").desc()).show()

print("passenger_count 分佈(含 null):")
raw.groupBy("passenger_count").count().orderBy("passenger_count").show()
""")

nb.code("""
# (d) 找出各種髒資料的規模 —— 逐一量化(這步決定了下一步怎麼清)
neg_dist   = raw.filter(F.col("trip_distance") <= 0)
outlier_fare = raw.filter(F.col("fare_amount") > 1000)          # 正常車資不會上千
bad_time   = raw.filter(F.col("dropoff_datetime") < F.col("pickup_datetime"))  # 下車早於上車
null_pcount = raw.filter(F.col("passenger_count").isNull())

print("負或零距離 (trip_distance<=0):", neg_dist.count())
print("離群車資 (fare_amount>1000):  ", outlier_fare.count())
print("時間顛倒 (dropoff<pickup):     ", bad_time.count())
print("缺 passenger_count:           ", null_pcount.count())

# 重複列:全欄相同的重複
dup = total - raw.dropDuplicates().count()
print("重複列數量:                   ", dup)
""")

nb.md("""
### EDA 小結(據此定清洗策略)
- **負/零距離**:不合理的行程 → **丟掉**(距離不可能 ≤ 0)。
- **離群車資**:明顯是資料錯誤(上千上萬元)→ **丟掉**(或封頂,這裡選丟掉)。
- **時間顛倒**:dropoff 早於 pickup 不可能 → **丟掉**。
- **缺 passenger_count**:量不大且「至少 1 位乘客」是合理預設 → **補值為 1**(保留這些行程,因為其他欄有效)。
- **重複列**:同一筆重複計算會扭曲統計 → **去重**。

> 原則:**能修正/補值就別丟**(保留資訊);**明顯不可能的值才丟**。每個決定都要講得出理由。
""")

nb.divider("步驟 3:清洗(每步都有理由)")

nb.md("""
## 步驟 3:清洗

依 EDA 結論,一步步清。我們用**方法鏈**寫,並在每步註解「為什麼」。
""")

nb.code("""
clean = (raw
    # 1) 去重:同一筆行程重複會讓所有統計偏高
    .dropDuplicates()
    # 2) 過濾不合理的距離:距離必須 > 0
    .filter(F.col("trip_distance") > 0)
    # 3) 過濾離群車資:> 1000 幾乎確定是錯誤資料
    .filter(F.col("fare_amount") <= 1000)
    # 4) 過濾時間顛倒:dropoff 必須不早於 pickup
    .filter(F.col("dropoff_datetime") >= F.col("pickup_datetime"))
    # 5) 缺值補值:passenger_count 缺 → 補 1(合理預設,保留行程)
    .na.fill({"passenger_count": 1})
)

print("清洗前:", raw.count())
print("清洗後:", clean.count())
print(f"移除了約 { (1 - clean.count()/raw.count())*100 :.1f}% 的資料(髒資料)")
""")

nb.code("""
# 加衍生欄:這些是分析真正要用的欄位
enriched = (clean
    # 行程時長(分鐘)= (dropoff - pickup) 的秒數 / 60
    .withColumn("trip_duration_min",
                (F.col("dropoff_datetime").cast("long") - F.col("pickup_datetime").cast("long")) / 60.0)
    # 平均時速(mile/hour)= 距離 / (時長/60);避免除以 0
    .withColumn("speed_mph",
                F.when(F.col("trip_duration_min") > 0,
                       F.col("trip_distance") / (F.col("trip_duration_min") / 60.0))
                 .otherwise(F.lit(None)))
    # 上車小時(0-23)與星期幾
    .withColumn("pickup_hour", F.hour("pickup_datetime"))
    .withColumn("pickup_weekday", F.dayofweek("pickup_datetime"))   # 1=週日 ... 7=週六
    .withColumn("pickup_date", F.to_date("pickup_datetime"))
    # 小費率 = tip / fare(fare 為 0 時給 null)
    .withColumn("tip_rate",
                F.when(F.col("fare_amount") > 0, F.col("tip_amount") / F.col("fare_amount"))
                 .otherwise(F.lit(None)))
)
enriched.select("trip_id", "trip_duration_min", "speed_mph",
                "pickup_hour", "pickup_weekday", "tip_rate").show(5)
""")

nb.md("""
> ⚠️ 衍生 `speed_mph` 時,若行程時長為 0(上下車同分鐘)會除以零。ANSI mode(第 08 課)下除以零會**報錯**,
> 所以我們用 `F.when(...)` 先擋掉、給 null。這是清洗時常見的防禦寫法:**先想「這個運算什麼時候會爆」。**

> 💡 清洗後很適合先**看一下 speed 分佈**再決定要不要再過濾(例如 > 100 mph 的極端值)。這裡先保留,留給練習。
""")

nb.divider("步驟 4:join 維度表")

nb.md("""
## 步驟 4:join zones 維度(補 borough)

`pickup_zone` / `dropoff_zone` 只是 zone_id(1–60),要 join `zones.csv` 才知道它屬於哪個 **borough**。
`zones` 只有 60 列,是典型的**小維度表**——Spark 通常會自動用 **broadcast join**(把小表廣播到每個 executor,
避免大表 shuffle,第 12 課深入)。
""")

nb.code("""
zones = (spark.read.option("header", True)
         .schema(T.StructType([
             T.StructField("zone_id",   T.IntegerType()),
             T.StructField("zone_name", T.StringType()),
             T.StructField("borough",   T.StringType()),
         ]))
         .csv("../data/zones.csv"))
zones.show(5)

# join 兩次:一次補 pickup borough,一次補 dropoff borough
# 用 alias + 明確欄名,避免 borough 欄名衝突(第 03 課的欄名衝突踩坑)
pickup_z  = zones.select(F.col("zone_id").alias("pz_id"),  F.col("borough").alias("pickup_borough"))
dropoff_z = zones.select(F.col("zone_id").alias("dz_id"),  F.col("borough").alias("dropoff_borough"))

joined = (enriched
    .join(F.broadcast(pickup_z),  enriched["pickup_zone"]  == pickup_z["pz_id"],  "left")
    .join(F.broadcast(dropoff_z), enriched["dropoff_zone"] == dropoff_z["dz_id"], "left")
    .drop("pz_id", "dz_id"))

joined.select("trip_id", "pickup_zone", "pickup_borough",
              "dropoff_zone", "dropoff_borough", "fare_amount").show(5)
""")

nb.md("""
> 💡 UI 觀察:去 SQL/DataFrame 分頁看這個 join 的計畫,你會看到 **`BroadcastHashJoin`**(而不是 `SortMergeJoin`),
> 因為 zones 很小、又用了 `F.broadcast()` 明示。broadcast join **沒有大表 shuffle**,對「大 join 小」是最佳解。
""")

nb.divider("步驟 5:聚合分析")

nb.md("""
## 步驟 5:聚合分析(回答商業問題)

有了乾淨且補齊維度的資料,來回答一開始設定的問題。
""")

nb.code("""
# 分析 1:每小時載客量與平均車資(哪個時段最忙?)
by_hour = (joined.groupBy("pickup_hour")
           .agg(F.count("*").alias("trips"),
                F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
                F.round(F.avg("passenger_count"), 2).alias("avg_pax"))
           .orderBy("pickup_hour"))
by_hour.show(24)
""")

nb.code("""
# 分析 2:各 borough 的平均車資與行程數(pickup 端)
by_borough = (joined.groupBy("pickup_borough")
              .agg(F.count("*").alias("trips"),
                   F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
                   F.round(F.avg("trip_distance"), 2).alias("avg_dist"))
              .orderBy(F.col("avg_fare").desc()))
by_borough.show()
""")

nb.code("""
# 分析 3:payment_type 佔比(用 window 算「佔全部的百分比」)
pay = joined.groupBy("payment_type").agg(F.count("*").alias("n"))
w_all = Window.partitionBy()                      # 空 partitionBy → 對「全部」算總和
pay_pct = (pay.withColumn("pct",
                          F.round(F.col("n") / F.sum("n").over(w_all) * 100, 2))
           .orderBy(F.col("n").desc()))
pay_pct.show()
""")

nb.code("""
# 分析 4:小費率分析 —— 只看用信用卡的(現金通常沒記錄小費)
tips = (joined.filter((F.col("payment_type") == "credit") & F.col("tip_rate").isNotNull())
        .groupBy("pickup_borough")
        .agg(F.round(F.avg("tip_rate") * 100, 2).alias("avg_tip_pct"),
             F.count("*").alias("n"))
        .orderBy(F.col("avg_tip_pct").desc()))
tips.show()
""")

nb.code("""
# 分析 5(window 排名):每一天,行程數最多的前 3 個小時
daily = joined.groupBy("pickup_date", "pickup_hour").agg(F.count("*").alias("trips"))
w_rank = Window.partitionBy("pickup_date").orderBy(F.col("trips").desc())
top_hours = (daily.withColumn("rank", F.row_number().over(w_rank))
             .filter(F.col("rank") <= 3)
             .orderBy("pickup_date", "rank"))
top_hours.show(15)
""")

nb.md("""
### 看懂輸出
- **每小時載客**:通常會看到白天/傍晚較忙、深夜較少的形狀(本資料是合成均勻分佈,形狀會較平)。
- **borough 車資**:平均車資差異反映距離結構。
- **payment 佔比**:`pct` 欄用了「空 `partitionBy()` 的 window」對全體算總和,是算佔比的常見技巧。
- **每日 top 3 小時**:`row_number` over「每天一組、依 trips 降冪」→ 取 rank ≤ 3,就是 group-wise top-N 的標準寫法。
""")

nb.divider("步驟 6:輸出分區 Parquet")

nb.md("""
## 步驟 6:輸出成分區 Parquet(模擬落地資料湖)

把清洗+加工後的資料落地成 **Parquet**(分析首選格式,第 01 課)。用 `partitionBy` 分目錄,
之後下游查詢可做 **partition pruning**(只讀需要的分區,第 16 課)。

**分區策略的取捨**(很重要):
- 分區欄要選 **基數適中、且常被拿來過濾** 的欄。
- 這裡示範用 **`pickup_borough`**(只有 ~5 個值,基數低)——安全。
- 若用 **日期** 也很常見(時序資料常按天分區)。
- ⚠️ **不要**用 `pickup_zone`(60 個)× 更細的欄,更**不要**用高基數欄(如 `trip_id`),否則會產生**海量小檔**(small files problem,第 16 課),讀取反而變慢。
""")

nb.code("""
out_path = "/tmp/taxi_clean_parquet"

# 選要落地的欄位(丟掉中間欄,只留分析需要的)
final = joined.select(
    "trip_id", "vendor_id", "pickup_datetime", "dropoff_datetime",
    "passenger_count", "trip_distance", "trip_duration_min", "speed_mph",
    "pickup_hour", "pickup_weekday", "pickup_date",
    "pickup_zone", "pickup_borough", "dropoff_zone", "dropoff_borough",
    "payment_type", "fare_amount", "tip_amount", "tip_rate", "total_amount",
)

(final.write
     .mode("overwrite")
     .partitionBy("pickup_borough")      # 低基數、常過濾 → 好的分區欄
     .parquet(out_path))
print("已寫出到:", out_path)
""")

nb.divider("步驟 7:驗證輸出")

nb.md("""
## 步驟 7:驗證輸出(ETL 一定要驗)

「寫出去 ≠ 寫對了」。每條 pipeline 結尾都該驗證:**筆數對不對、分區結構對不對、讀得回來嗎、抽查幾筆對不對。**
""")

nb.code("""
import os, glob

# (a) 看分區目錄結構:應該每個 borough 一個 pickup_borough=xxx/ 子目錄
print("輸出目錄結構:")
for p in sorted(glob.glob(out_path + "/*")):
    name = os.path.basename(p)
    if os.path.isdir(p):
        n_files = len([f for f in os.listdir(p) if f.endswith(".parquet")])
        print(f"  {name}/   ({n_files} 個 parquet 檔)")
    else:
        print(f"  {name}")
""")

nb.code("""
# (b) 讀回,對筆數(讀回筆數應等於 final 的筆數)
back = spark.read.parquet(out_path)
print("寫出前筆數:", final.count())
print("讀回筆數:  ", back.count(), " ← 應相等")

# 注意:partitionBy 的欄(pickup_borough)會從「目錄名」還原,仍是一個正常欄位
back.printSchema()
""")

nb.code("""
# (c) 驗證 partition pruning:只查某個 borough 時,計畫應只掃該分區目錄
print("=== 只查 Manhattan:看計畫的 PartitionFilters / 讀取的分區數 ===")
back.filter("pickup_borough = 'Manhattan'").explain()

# (d) 抽查:讀回的資料還正確嗎(隨手比一個聚合)
back.groupBy("pickup_borough").count().orderBy("pickup_borough").show()
""")

nb.md("""
### 驗證要點
- **筆數一致**:寫出前後筆數相同 → 沒有掉資料。
- **分區目錄**:每個 borough 一個目錄,證明 `partitionBy` 生效。
- **partition pruning**:`explain()` 中應看到 `PartitionFilters: [pickup_borough = Manhattan]`,代表查單一 borough 時**只讀該目錄**,不掃全表 —— 這就是分區的價值(第 16 課會量化)。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:加一個你自己的分析問題**

從清洗後的 `final`(或 `joined`)出發,自己想一個商業問題並回答。例如:
- 週末 vs 平日的平均車資 / 行程數差異(用 `pickup_weekday`;1=週日、7=週六)?
- 哪條「pickup_borough → dropoff_borough」路線最熱門?
- 平均時速最快 / 最慢的時段?
把結果**也輸出成 Parquet**(自己選分區欄,並說明為什麼這樣分)。
""", starter="""# 你的分析 + 輸出
# 例如:weekend = final.withColumn("is_weekend", F.col("pickup_weekday").isin(1, 7))
""")

nb.exercise("""
**練習 2:再清一層 + 重跑**

EDA 時我們留下了 `speed_mph` 的極端值沒處理。請:
1. 看 `speed_mph` 的 `summary`,判斷合理上限(計程車不太可能 > 80 mph)。
2. 過濾掉不合理的 speed,重新算「各 borough 平均時速」。
3. 比較過濾前後結果差多少,想想離群值對平均的影響。
""", starter="""# final.select("speed_mph").summary().show()
# 你的作答
""")

nb.exercise("""
**練習 3:分區策略實驗**

把 `final` 分別用 `partitionBy("pickup_borough")` 與 `partitionBy("pickup_date")` 寫出到兩個路徑,
用 `glob` 數各自產生了幾個目錄 / 幾個檔案。哪一種比較容易產生 small files?為什麼?
(提示:date 的基數遠大於 borough,連到第 16 課的 small files problem。)
""", starter="# 你的作答\n")

nb.note("把這條 ETL 的每一步「為什麼這樣做」用自己的話寫下來,尤其是清洗決策(丟 vs 補)與分區策略取捨。這份筆記未來面試「講一個你做過的 pipeline」時直接能用。")

nb.md("""
## 📋 本課小抄(ETL 檢查清單)

| 階段 | 重點 |
|------|------|
| 讀取 | **顯式 schema**(不 inferSchema);缺值欄允許 null |
| EDA | count / `summary` / 各欄 null 數 / 類別分佈 / **量化每種髒資料** |
| 清洗 | 去重 `dropDuplicates`;過濾不合理(`<=0`、離群、時間顛倒);`na.fill` 補值 |
| 清洗原則 | **能修就別丟**;每個決定都要有理由;防禦除以零(`F.when`) |
| 衍生欄 | 時長 / 時速 / hour / weekday / tip_rate(用 timestamp cast long 相減) |
| join 維度 | 小表用 `F.broadcast()` → `BroadcastHashJoin`,避免大表 shuffle |
| 分析 | groupBy+agg;佔比用空 `partitionBy()` window;top-N 用 `row_number` |
| 輸出 | `write.mode("overwrite").partitionBy(低基數欄).parquet(...)` |
| 分區策略 | 選**基數適中、常過濾**的欄;避免高基數 → small files(第 16 課) |
| 驗證 | 對筆數、看目錄結構、`explain()` 確認 partition pruning、抽查聚合 |

## 📖 延伸閱讀
- Data Sources(讀寫各格式):https://spark.apache.org/docs/latest/sql-data-sources.html
- 你完成了階段 1!接下來 **階段 2**:`06_catalyst_tungsten_explain` —— 深入 Catalyst 優化器與 `explain()`,把「為什麼快/慢」看得更透。
""")

nb.save("../notebooks/05_project_nyc_taxi.ipynb")
