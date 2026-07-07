from nbhelper import NB

nb = NB(title="第 01 課:分散式運算與資料格式")

nb.md("""
# 第 01 課:分散式運算與資料格式 🌐

在寫更多 Spark 程式之前,先建立**正確的心智模型**。很多人 Spark 學不好,不是語法問題,
而是不理解「資料被切開、分散在很多台機器上平行處理」這件事帶來的所有後果 —— 尤其是 **shuffle**。
這一課用最小的程式,把這些骨架觀念打進你腦裡。
""")

nb.md("""
## 學習目標
- 說得出「為什麼需要分散式運算」以及它的代價。
- 理解 **partition(分片)** 是 Spark 平行度的基本單位。
- 理解 **shuffle** 是什麼、為什麼它是效能的頭號敵人。
- 分辨 **narrow vs wide transformation**。
- 說得出 Parquet / ORC / Avro / JSON / CSV 的差異與適用場景,並知道為何分析要用 **列式(columnar)** 格式。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("SparkNotes-第01課")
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
## 1. 為什麼需要分散式運算?

當資料量 > 單機記憶體、或單機算太慢時,只有兩條路:
- **Scale up(垂直)**:買更大的機器 —— 有物理上限、貴、單點故障。
- **Scale out(水平)**:用一群普通機器一起算 —— Spark 走這條。

**代價**(記住這些,調校時全都會回來找你):
1. 資料要**切片**分到各機器 → 產生 partition。
2. 有些運算(如 groupBy、join)需要把相同 key 的資料**搬到同一台** → 這就是 **shuffle**,要走網路+磁碟,很貴。
3. 機器會**故障** → 需要容錯(Spark 用 lineage 重算遺失的 partition)。
4. 出錯難 debug → 所以要會看 log 與 UI(第 5 階段)。
""")

nb.md("""
## 2. Partition:平行度的基本單位

一個 DataFrame/RDD 在底層是**很多個 partition**,每個 partition 是一段資料,由**一個 task** 處理,
task 跑在 executor 的**一個 core** 上。所以:

```
平行度 ≈ min(partition 數, 總可用 core 數)
```

- partition 太少 → core 閒置、單一 task 太大可能 OOM。
- partition 太多 → 排程開銷大、產生一堆小檔。
""")

nb.code("""
# 觀察 partition:同一份資料,不同 partition 數
df = spark.range(0, 20)
print("預設 partition 數:", df.rdd.getNumPartitions())

# glom() 把每個 partition 的內容收成一個 list,看資料怎麼被切開
print("各 partition 內容:")
for i, part in enumerate(df.rdd.glom().collect()):
    print(f"  partition {i}: {part}")
""")

nb.code("""
# repartition 改變 partition 數(這會觸發 shuffle!後面說明)
df4 = df.repartition(4)
print("repartition(4) 後:", df4.rdd.getNumPartitions())
""")

nb.md("""
## 3. Shuffle:效能的頭號敵人 🐢

**Shuffle** = 為了把「相同 key 的資料聚在一起」,在 executor 之間重新分配資料。
它會:寫入磁碟(shuffle write)→ 透過網路傳輸 → 被下游讀取(shuffle read)。
這是 Spark 裡**最慢、最容易出問題**的環節(fetch failure、OOM、資料傾斜都在這)。

### Narrow vs Wide transformation
- **Narrow**(窄依賴):每個輸出 partition 只依賴少數輸入 partition,**不需 shuffle**。
  例:`select`、`filter`、`withColumn`、`map`。→ 可以在同一台機器連續做完(pipeline)。
- **Wide**(寬依賴):輸出 partition 依賴**所有**輸入 partition,**需要 shuffle**。
  例:`groupBy`、`join`、`distinct`、`repartition`、`orderBy`。→ 會切出新的 **stage**。

> 💡 一句話記住:**看到 wide transformation,就知道有 shuffle,就知道會慢、會切 stage。**
""")

nb.code("""
# 用 explain() 看:filter(narrow)不產生 Exchange;groupBy(wide)會有 Exchange(=shuffle)
narrow = spark.range(100).filter("id > 10").select("id")
print("=== narrow(filter/select):應該沒有 Exchange ===")
narrow.explain()

wide = spark.range(100).groupBy(F.col("id") % 5).count()
print("\\n=== wide(groupBy):注意計畫裡的 'Exchange hashpartitioning' 就是 shuffle ===")
wide.explain()
""")

nb.md("""
### 看懂上面的輸出
- 在 `explain()` 的計畫中,**`Exchange`** 這個字就是 shuffle 的記號。
- narrow 的計畫是一條直線(沒有 Exchange);wide 的計畫中間插了 `Exchange hashpartitioning(...)`。
- 之後每次懷疑「為什麼慢」,第一件事就是 `explain()` 數一數有幾個 `Exchange`。
""")

nb.code("""
# 實際跑一個 wide 運算,然後去 Spark UI 的 SQL 分頁看它畫出來的圖(有 Exchange 節點)
result = (spark.range(0, 1_000_000)
          .withColumn("bucket", F.col("id") % 10)
          .groupBy("bucket").count()
          .orderBy("bucket"))
result.show()
print("去 UI 的 SQL/DataFrame 分頁看這個查詢:", spark.sparkContext.uiWebUrl)
""")

nb.md("""
## 4. 資料格式:分析為什麼要用列式(columnar)?

| 格式 | 型態 | 壓縮 | Schema | 適用場景 | 備註 |
|------|------|------|--------|----------|------|
| **CSV** | 文字/列式 | 差 | 無(要自己給/推斷) | 交換、人看 | 沒型別、易出錯、慢 |
| **JSON** | 文字/列式 | 差 | 半結構 | API、巢狀資料、log | 體積大、解析慢 |
| **Avro** | 二進位/**列式(row)** | 好 | 內嵌、支援演進 | **串流/寫入密集**、Kafka | 適合逐列寫、schema evolution 強 |
| **ORC** | 二進位/**欄式(columnar)** | 很好 | 內嵌 | 分析(Hive 生態) | 內建索引、統計 |
| **Parquet** | 二進位/**欄式(columnar)** | 很好 | 內嵌 | **分析預設首選** | Spark 生態標配、Delta/Iceberg 底層 |

### 為什麼分析要用欄式(Parquet/ORC)?
1. **只讀需要的欄**(column pruning):查 3 欄就只讀 3 欄的資料,不用整列掃。
2. **壓縮率高**:同一欄型別相同,壓縮效果好。
3. **predicate pushdown**:利用每個 row group 的 min/max 統計,直接跳過不符合條件的區塊(第 16 課深入)。

> 經驗法則:**落地做分析 → Parquet(或其上的 Delta/Iceberg)**;**串流逐列寫、重視 schema 演進 → Avro**;
> CSV/JSON 只當**輸入/交換**格式,進來後盡快轉 Parquet。
""")

nb.code("""
# 親手比較:同一份資料寫成 CSV vs Parquet,看檔案大小與讀取行為差異
import os, glob

df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
print("交易筆數:", df.count())

df.write.mode("overwrite").csv("/tmp/txn_csv")
df.write.mode("overwrite").parquet("/tmp/txn_parquet")

def dir_size(path):
    return sum(os.path.getsize(f) for f in glob.glob(path + "/**", recursive=True) if os.path.isfile(f))

print(f"CSV 大小:     {dir_size('/tmp/txn_csv')/1e6:.2f} MB")
print(f"Parquet 大小: {dir_size('/tmp/txn_parquet')/1e6:.2f} MB  ← 通常小很多")
""")

nb.code("""
# column pruning 示範:只選一欄時,Parquet 只讀那一欄
# 看 explain 裡的 ReadSchema —— Parquet 只列出你要的欄
print("=== Parquet:只讀 amount 一欄 ===")
spark.read.parquet("/tmp/txn_parquet").select("amount").explain()
""")

nb.divider("練習")

nb.exercise("""
**練習 1:數 Exchange**

對 `../data/transactions.csv` 做:「依 `category` 分組,算每組平均 `amount`,再依平均值排序」。
用 `.explain()` 看看這個查詢有幾個 `Exchange`?為什麼會有這個數量?
""", starter="""df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
# 你的查詢 + .explain()
""")

nb.exercise("""
**練習 2:partition 與 shuffle**

用 `df.rdd.getNumPartitions()` 看讀進來的 transactions 有幾個 partition。
接著 `groupBy("category").count()` 後,結果又有幾個 partition?
(提示:和 `spark.sql.shuffle.partitions` 有關)想一想為什麼。
""", starter="# 你的作答\n")

nb.note("把「narrow vs wide」「Exchange = shuffle」「Parquet vs CSV 差多少」這些用你自己的話寫下來。")

nb.md("""
## 📋 本課小抄
| 概念 | 重點 |
|------|------|
| Partition | 平行度單位;一個 partition → 一個 task → 一個 core |
| Shuffle | 跨 executor 重分配資料,走網路+磁碟,**最貴** |
| Narrow transf. | select/filter/withColumn,**無** shuffle |
| Wide transf. | groupBy/join/distinct/orderBy/repartition,**有** shuffle → 切 stage |
| 找 shuffle | `explain()` 裡數 **`Exchange`** |
| 分析格式首選 | **Parquet**(欄式、壓縮、pushdown) |
| 串流/演進 | Avro(列式) |
| 交換格式 | CSV/JSON,進來後盡快轉 Parquet |

## 📖 延伸閱讀
- Parquet 格式:https://parquet.apache.org/docs/
- 下一課:`02_spark_architecture` —— Driver/Executor 怎麼分工、Job→Stage→Task 怎麼切。
""")

nb.save("../notebooks/01_distributed_concepts.ipynb")
