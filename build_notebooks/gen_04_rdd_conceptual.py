from nbhelper import NB

nb = NB(title="第 04 課:RDD 概念性理解")

nb.md("""
# 第 04 課:RDD 概念性理解 🧬

現代 Spark 幾乎都用 DataFrame,你**很少會直接寫 RDD**。那為什麼還要學?
因為 **RDD 是 Spark 的地基**:DataFrame、Dataset、Structured Streaming 全都建在它之上。
懂 RDD,你才真正理解 partition、lineage、shuffle 這些詞在「底層」到底指什麼,
也才答得出面試最愛問的「**為什麼建議用 DataFrame 而不是 RDD?**」。

> 定位:這一課「**觀念優先**」——會寫少量 RDD 程式體會手感,但重點是**理解**,不是要你以後用 RDD 開發。
""")

nb.md("""
## 學習目標
- 說得出 **RDD 是什麼**,以及它的**五大特性**。
- 理解 **DataFrame = RDD + schema + Catalyst 優化**,並說得出為何 DataFrame 通常比手寫 RDD 快。
- 會用少量 RDD 操作:`parallelize`、`map`、`flatMap`、`filter`、`reduceByKey`、`groupByKey`。
- 說得出 **`reduceByKey` 為何優於 `groupByKey`**(map 端合併)。
- 會做 **DataFrame ↔ RDD 互轉**。
- 判斷「**何時才真的需要 RDD**」。
""")

nb.md("""
## 先修 / 前置
- 已完成 **第 01–03 課**(partition、shuffle、DataFrame 基本操作)。
- 理解 narrow vs wide、`Exchange` = shuffle。
- 本課用 `spark.sparkContext`(簡稱 `sc`)操作 RDD;資料用 `../data/transactions.csv` 與自造小資料。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("SparkNotes-第04課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
sc = spark.sparkContext           # RDD 的入口是 SparkContext
sc.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", sc.uiWebUrl)
""")

nb.divider("一、RDD 是什麼")

nb.md("""
## 1. RDD:Resilient Distributed Dataset(彈性分散式資料集)

拆開這三個字:
- **Resilient(彈性/容錯)**:靠 **lineage** 記錄「怎麼算出來的」,某個 partition 遺失可**重算**還原(第 02 課)。
- **Distributed(分散式)**:資料切成多個 **partition**,分散在叢集各 executor 上平行處理。
- **Dataset(資料集)**:一個**不可變(immutable)** 的分散式物件集合。

關鍵性質:
- **immutable**:RDD 不能就地修改;每個 transformation 產生**新的 RDD**。
- **lazy**:transformation 只建 lineage,**action 才觸發**(和 DataFrame 一樣)。
- **無 schema、無型別最佳化**:RDD 眼中每筆就是一個 Python/JVM 物件,Spark **看不進去內容**,因此無法像 DataFrame 那樣做欄裁剪、pushdown 等優化。
""")

nb.md("""
## 2. RDD 的五大特性(面試會問)

每個 RDD 由這五項定義(前三個必有,後兩個可選):

| # | 特性 | 意義 | 對應到什麼 |
|---|------|------|-----------|
| 1 | **partitions** | 資料被切成哪些分片 | 平行度(一 partition → 一 task) |
| 2 | **compute** | 給定一個 partition,如何算出它的資料 | 實際運算邏輯 |
| 3 | **dependencies** | 依賴哪些父 RDD(narrow / wide) | lineage、stage 切分 |
| 4 | **partitioner**(可選) | key-value RDD 如何分派 key(如 HashPartitioner) | 決定 shuffle 怎麼分 |
| 5 | **preferred locations**(可選) | 每個 partition「最好在哪台機器算」 | **data locality**(把運算送到資料旁邊) |

> 這五項正好解釋了前幾課所有名詞:partition=平行度、dependencies=lineage/stage、preferred locations=為何 Spark 盡量「移動運算而非移動資料」。
""")

nb.code("""
# 觀察特性 1(partitions)與特性 2(compute):parallelize 造 RDD,glom 看分片內容
rdd = sc.parallelize(range(0, 20), numSlices=4)     # numSlices = partition 數
print("partition 數(特性1):", rdd.getNumPartitions())
print("每個 partition 的內容(compute 出來的資料):")
for i, part in enumerate(rdd.glom().collect()):
    print(f"  partition {i}: {part}")
""")

nb.code("""
# 觀察特性 3(dependencies / lineage):toDebugString 印出 RDD 的血緣
lineage = (sc.parallelize(range(100), 4)
           .filter(lambda x: x % 2 == 0)     # narrow
           .map(lambda x: (x % 5, x))         # narrow
           .reduceByKey(lambda a, b: a + b))  # wide → shuffle(會看到 ShuffledRDD)
print(lineage.toDebugString().decode())
print("\\n看到 'ShuffledRDD' 與縮排變化 → 那裡就是 shuffle / stage 邊界")
""")

nb.divider("二、少量 RDD 操作")

nb.md("""
## 3. 基本 RDD 操作:map / flatMap / filter

- `map(f)`:每筆套用 `f`,一進一出。
- `flatMap(f)`:每筆套用 `f` 後**攤平**(一進多出),常用於斷詞。
- `filter(f)`:留下 `f` 為 True 的筆。
這些都是 **narrow transformation**(無 shuffle)。
""")

nb.code("""
lines = sc.parallelize([
    "spark is fast",
    "spark runs on jvm",
    "rdd is the core of spark",
])

# map:每行 → 該行的字數
print("map(每行字數):", lines.map(lambda s: len(s.split())).collect())

# flatMap:每行 → 拆成多個字,攤平成一個大 list
words = lines.flatMap(lambda s: s.split())
print("flatMap(所有字):", words.collect())

# filter:只留長度 > 3 的字
print("filter(len>3):", words.filter(lambda w: len(w) > 3).collect())
""")

nb.md("""
## 4. key-value RDD:reduceByKey vs groupByKey(重點!)

經典 word count。重點在比較兩種「依 key 聚合」的做法,理解**為什麼 `reduceByKey` 幾乎總是比 `groupByKey` 好**。
""")

nb.code("""
# word count 用 reduceByKey:先在「map 端」局部合併,再 shuffle → 傳輸量小
pairs = words.map(lambda w: (w, 1))          # (word, 1)
wc_reduce = pairs.reduceByKey(lambda a, b: a + b)
print("reduceByKey 結果:", sorted(wc_reduce.collect()))
""")

nb.code("""
# 同樣結果用 groupByKey:把「同 key 的所有值」整包 shuffle 過去,再在下游 sum
wc_group = pairs.groupByKey().mapValues(lambda vals: sum(vals))
print("groupByKey 結果:", sorted(wc_group.collect()))
print("結果一樣,但過程的 shuffle 量差很多 —— 見下方說明")
""")

nb.md("""
### 為什麼 `reduceByKey` 優於 `groupByKey`?(面試高頻)

```
reduceByKey：  [map 端先局部合併] ──小量── shuffle ──> [下游最終合併]
               ("spark",1)("spark",1) → 本地先併成 ("spark",2) 才傳

groupByKey：   [不合併,整包送] ──大量── shuffle ──> [下游才 sum]
               ("spark",1)("spark",1)... 每個 1 都各自傳過網路
```

- **`reduceByKey`** 有 **map-side combine(map 端預聚合)**:在 shuffle **之前**先於各 partition 本地合併,
  大幅減少要走網路的資料量。
- **`groupByKey`** **不做** map 端合併:把同 key 的**所有原始值**都搬過網路,不但慢,還可能因為某個 key 的值太多而 **OOM**。
- 結論:**能用 `reduceByKey` / `aggregateByKey` 就別用 `groupByKey`。**
  (在 DataFrame 世界,`groupBy().agg()` 已經自動幫你做 map 端 partial aggregation,不用煩惱這個。)
""")

nb.code("""
# 用 toDebugString 對照兩者的 lineage(都會 shuffle,差別在「shuffle 前是否已合併」)
print("=== reduceByKey lineage ===")
print(wc_reduce.toDebugString().decode())
print("\\n=== groupByKey lineage ===")
print(pairs.groupByKey().toDebugString().decode())
""")

nb.divider("三、DataFrame 與 RDD 的關係")

nb.md("""
## 5. DataFrame 底層就是 RDD + schema + Catalyst

一句話:**DataFrame = RDD(of `InternalRow`) + schema + Catalyst/Tungsten 優化**。

- DataFrame 執行時,Catalyst 會把它**編譯成一連串 RDD 運算**(你可以透過 `df.rdd` 看到底層)。
- 差別在於 DataFrame **多了「結構資訊(schema)」**,於是 Catalyst 能看懂你要做什麼,進而優化。

### 為什麼 DataFrame 通常比手寫 RDD 快?

| 面向 | DataFrame | 手寫 RDD |
|------|-----------|----------|
| **Catalyst 優化** | 有:謂詞下推、欄裁剪、常數摺疊、join 重排… | 無:你寫什麼就跑什麼 |
| **Tungsten** | 有:堆外二進位記憶體格式、cache-friendly、whole-stage codegen | 無:一般 JVM 物件,GC 壓力大 |
| **PySpark 序列化** | 內建函數在 **JVM 內**執行,**不需** Python↔JVM 來回 | Python lambda 要把每筆資料**序列化進 Python** 再回傳,超慢 |
| **可讀性/維護** | 高(宣告式) | 低(命令式) |

> 重點:對 **PySpark** 而言,DataFrame 的內建函數(`F.*`)完全在 JVM 執行;
> 而 RDD 的 Python lambda 會觸發 **Python worker 與 JVM 之間的資料序列化**,這是 PySpark RDD 慢的主因。
""")

nb.code("""
# 看 DataFrame 底層真的是 RDD:df.rdd 拿得到底層 RDD(每筆是一個 Row)
df = spark.range(0, 6).withColumn("sq", F.col("id") * F.col("id"))
print("df.rdd 的型別:", type(df.rdd).__name__)
print("底層 RDD 的前幾筆(每筆是一個 Row 物件):")
for row in df.rdd.take(3):
    print("  ", row)
print("底層 partition 數:", df.rdd.getNumPartitions())
""")

nb.md("""
## 6. DataFrame ↔ RDD 互轉
- **DataFrame → RDD**:`df.rdd`(得到 `RDD[Row]`)。
- **RDD → DataFrame**:`rdd.toDF([欄名...])`,或 `spark.createDataFrame(rdd, schema)`。
""")

nb.code("""
# RDD → DataFrame
rdd_pairs = sc.parallelize([(1, "a"), (2, "b"), (3, "c")])
df_from_rdd = rdd_pairs.toDF(["id", "letter"])     # 給欄名
df_from_rdd.show()
df_from_rdd.printSchema()

# DataFrame → RDD → 再轉回來(示範互通)
back = df_from_rdd.rdd.map(lambda r: (r["id"], r["letter"].upper())).toDF(["id", "letter_upper"])
back.show()
""")

nb.divider("四、何時才需要 RDD")

nb.md("""
## 7. 何時「才」需要碰 RDD?

**絕大多數情況都該用 DataFrame / Spark SQL。** 只有這些少數場景才考慮 RDD:

1. **非結構化資料的低階處理**:資料完全沒有表格結構(如自訂格式的原始文字流),
   在轉成 DataFrame 前需要逐筆解析。
2. **需要自訂 partition 邏輯**:要精細控制 `partitionBy` / 自訂 `Partitioner`(DataFrame 較難做到這麼細)。
3. **極低階控制**:直接操作 partition(`mapPartitions`)、需要 RDD 才有的特定運算子。
4. **維護舊程式**:接手 legacy RDD codebase。

反過來說,只要資料有結構、能表格化,**一律 DataFrame**——你會自動得到 Catalyst/Tungsten 的所有好處。

> 現代建議:即使原始資料是非結構化的,通常「**盡早**用 RDD/文字讀取解析 → **馬上轉成 DataFrame**」,
> 讓後面所有分析都跑在優化過的引擎上。
""")

nb.md("""
## 8. 踩坑:PySpark 用 RDD + Python function 的序列化開銷

> ⚠️ 在 **PySpark** 裡對 RDD 用 Python lambda(`map`/`filter`…),每一筆資料都要:
> **JVM → 序列化 → 送到 Python worker → 執行你的 lambda → 序列化 → 送回 JVM**。
> 這個來回成本極高,大資料上比等價的 DataFrame 慢**好幾倍**。

下面示範同一件事,DataFrame 版通常明顯較快(單機小資料差距可能不明顯,但**趨勢一致**;去 UI 對照 stage 也能看出 DataFrame 計畫更精簡)。
""")

nb.code("""
import time

# 任務:算 transactions 每個 category 的總金額
raw = sc.textFile("../data/transactions.csv")
header = raw.first()

# --- RDD 版(Python lambda:每筆都要 Python↔JVM 序列化) ---
t0 = time.time()
rdd_result = (raw.filter(lambda line: line != header)
              .map(lambda line: line.split(","))
              .map(lambda c: (c[3], float(c[4])))     # (category, amount)
              .reduceByKey(lambda a, b: a + b)
              .collect())
t1 = time.time()
print(f"RDD 版耗時:{t1 - t0:.3f} 秒")
print("  ", sorted(rdd_result))
""")

nb.code("""
# --- DataFrame 版(內建函數全在 JVM 執行,無 Python 序列化) ---
t2 = time.time()
df_result = (spark.read.option("header", True).option("inferSchema", True)
             .csv("../data/transactions.csv")
             .groupBy("category").agg(F.sum("amount").alias("total"))
             .collect())
t3 = time.time()
print(f"DataFrame 版耗時:{t3 - t2:.3f} 秒  ← 通常較快,且資料越大差距越明顯")
print("  ", sorted([(r['category'], round(r['total'], 2)) for r in df_result]))
""")

nb.md("""
### 看懂結果
- 單機、資料不算大時,兩者時間可能相近甚至 RDD 偶爾更快(JVM 暖機、schema inference 成本等雜訊)。
- 但**趨勢**是明確的:資料越大、運算越複雜,DataFrame 的 Catalyst/Tungsten 優勢越明顯,而 PySpark RDD 的**序列化稅**會持續累積。
- 更重要的是:DataFrame 版**更短、更好讀、更好維護**,還能享受 pushdown/欄裁剪。這就是「預設用 DataFrame」的原因。
""")

nb.divider("面試點")

nb.md("""
## 9. 面試常問

> **Q1:`groupByKey` vs `reduceByKey`?**
> `reduceByKey` 有 **map 端合併(combine)**,shuffle 前先本地聚合 → 傳輸量小、較快、較不會 OOM;
> `groupByKey` 把同 key 全部原始值搬過網路 → 慢、可能 OOM。**能用 reduceByKey 就別用 groupByKey。**

> **Q2:為什麼建議用 DataFrame 而非 RDD?**
> DataFrame 有 **schema** → Catalyst 能做優化(pushdown、欄裁剪、join 重排),
> Tungsten 提供高效二進位記憶體與 whole-stage codegen;PySpark 下更避免了 RDD 的 **Python↔JVM 序列化開銷**。
> RDD 只在需要低階控制/非結構化/自訂分割時才用。

> **Q3:DataFrame 和 RDD 是取代關係嗎?**
> 不是。DataFrame **建在 RDD 之上**(執行時編譯成 RDD 運算)。RDD 是地基,DataFrame 是蓋在上面、附帶優化器的高階 API。

> **Q4:RDD 的五大特性?**
> partitions、compute、dependencies、(可選)partitioner、(可選)preferred locations。
""")

nb.divider("練習")

nb.exercise("""
**練習 1(RDD word count)**

用 `sc.textFile` 讀任一文字(可自己 `parallelize` 幾句話),用 `flatMap` + `map` + `reduceByKey`
做 word count,取出出現次數前 5 名的字。
""", starter="""text = sc.parallelize([
    "spark spark spark", "rdd dataframe spark", "shuffle shuffle join",
])
# 你的作答:flatMap 斷詞 → (word,1) → reduceByKey → 取 top 5
""")

nb.exercise("""
**練習 2(reduceByKey vs groupByKey)**

同一份 (key, value) 資料,分別用 `reduceByKey` 與 `groupByKey`+`mapValues(sum)` 算總和,
用 `toDebugString()` 印出兩者 lineage,指出差異,並用一句話解釋為何 `reduceByKey` 較好。
""", starter="""pairs = sc.parallelize([("a", 1), ("b", 2), ("a", 3), ("b", 4), ("a", 5)])
# 你的作答
""")

nb.exercise("""
**練習 3(互轉)**

把 `../data/transactions.csv` 讀成 DataFrame,用 `.rdd` 轉成 RDD,
用 RDD 算「每個 user 的交易筆數」,再 `toDF` 轉回 DataFrame 並排序。
接著用純 DataFrame API 做同一件事,比較程式長度與可讀性。
""", starter="# 你的作答\n")

nb.note("把「RDD 五大特性」「reduceByKey 為何優於 groupByKey(map 端合併)」「PySpark RDD 的序列化稅」「何時才用 RDD」用自己的話寫下來。")

nb.md("""
## 📋 本課小抄

| 概念 | 重點 |
|------|------|
| RDD | 彈性(lineage 容錯)、分散式(partition)、不可變、lazy |
| 五大特性 | partitions / compute / dependencies /(partitioner)/(preferred locations) |
| 基本操作 | `parallelize` / `map` / `flatMap` / `filter` |
| key-value | `reduceByKey`(**有 map 端合併**)優於 `groupByKey`(整包 shuffle) |
| DataFrame 本質 | RDD + schema + Catalyst/Tungsten;`df.rdd` 可見底層 |
| DataFrame 較快 | Catalyst 優化 + Tungsten + 避免 PySpark 序列化 |
| 互轉 | `df.rdd` / `rdd.toDF([...])` / `spark.createDataFrame` |
| 何時用 RDD | 非結構化 / 自訂分割 / 低階控制 / 舊程式;否則一律 DataFrame |
| PySpark 雷 | RDD + Python lambda → Python↔JVM 序列化開銷大 |

## 📖 延伸閱讀
- RDD Programming Guide:https://spark.apache.org/docs/latest/rdd-programming-guide.html
- SQL/DataFrame 與 RDD 的關係:https://spark.apache.org/docs/latest/sql-programming-guide.html
- 下一課:`05_project_nyc_taxi` —— 用學到的一切做一個端到端的清洗 + 分析 + 輸出專案。
""")

nb.save("../notebooks/04_rdd_conceptual.ipynb")
