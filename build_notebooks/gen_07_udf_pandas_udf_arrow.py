from nbhelper import NB

nb = NB(title="第 07 課:UDF、Pandas UDF 與 Arrow 向量化")

nb.md("""
# 第 07 課:UDF、Pandas UDF 與 Arrow 向量化 ⚙️

上一課我們看到:**UDF 是 Catalyst 的黑箱**。這一課把「為什麼優先用內建函式、什麼時候真的需要 UDF、
要用就怎麼用得快」講透。核心衝突是:Spark 引擎跑在 JVM,而你的 Python UDF 跑在 Python——
每一列都要在兩個世界之間**序列化來回搬運**,慢的根源就在這裡。

解法是 **Pandas UDF + Apache Arrow**:用 Arrow 這個跨語言的欄式記憶體格式,把資料**成批(batch)**、
**零拷貝**地送進 Python,一次處理一整個向量,而不是一列一列爬。
""")

nb.md("""
## 學習目標
- 說得出為什麼**優先用 `pyspark.sql.functions` 內建函式**(可被 Catalyst 優化、JVM 執行、無序列化開銷)。
- 會寫 Python UDF(`udf` 函式 / 裝飾器 / 指定回傳型別),並用 `explain()` 認出 `BatchEvalPython` 節點與它的成本。
- 會寫各種 **Pandas UDF**:Series→Series、Iterator、grouped map(`applyInPandas`)、grouped agg。
- 開得起 Arrow(`spark.sql.execution.arrow.pyspark.enabled`),並實測「內建 vs Python UDF vs Pandas UDF」的效能差。
- 認識 Spark 4.x 的 **SQL UDF**(可被優化,連第 08 課)與 **Arrow-optimized Python UDF**。
- 懂 `toPandas()` 的 Arrow 加速與「把資料拉回 driver」的風險。
- 掌握 UDF 的 null 處理、回傳型別對應、以及「UDF 讓計畫無法 pushdown」的坑。
""")

nb.md("""
## 先修 / 前置
- 第 06 課:Catalyst / `explain()` / pushdown(本課用來對照 UDF 破壞優化)。
- 資料檔:`../data/transactions.csv`(20 萬列,拿來做效能實測)。
- 套件:`pandas`、`pyarrow`(第 00 課已裝;Pandas UDF 與 `toPandas()` 的 Arrow 加速需要 `pyarrow`)。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第07課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.execution.arrow.pyspark.enabled", "true")  # 開啟 Arrow:Pandas UDF / toPandas() 的加速關鍵
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("為什麼優先用內建函式")

nb.md("""
## 1. 先建立正確順位:內建函式 > Pandas UDF > Python UDF

當你要對欄位做運算,選擇的優先順序永遠是:

```
1. pyspark.sql.functions 內建函式   ← 幾乎總是首選
2. 內建函式組合 / expr / when-otherwise
3. Pandas UDF(向量化,Arrow)        ← 內建做不到,但能向量化的自訂邏輯
4. Python UDF(逐列)                 ← 最後手段
```

**為什麼內建函式贏麻了:**
- **可被 Catalyst 優化**:它是計畫裡的原生運算式,能 constant folding、能被 pushdown、能 codegen。
- **在 JVM 裡執行**:資料完全不離開 JVM,**沒有 Python↔JVM 序列化開銷**。
- **會 whole-stage codegen**:融進 Tungsten 產生的緊湊迴圈(見第 06 課的 `*`)。

`pyspark.sql.functions` 涵蓋的比你想的多:字串(`upper`、`regexp_replace`、`split`)、日期
(`to_date`、`date_add`、`datediff`)、數學、條件(`when`、`coalesce`)、陣列/map、`from_json`、
window 函式……**動手寫 UDF 前,先花兩分鐘查一下有沒有現成的。**
""")

nb.code("""
# 同一個需求「amount 打 9 折後無條件進位到整數,並標記是否 > 200」用內建函式做——完全不需要 UDF
txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

builtin = txn.select(
    "txn_id", "amount",
    F.ceil(F.col("amount") * 0.9).alias("discounted"),          # 內建數學函式
    F.when(F.col("amount") > 200, "big").otherwise("small").alias("size"),  # 內建條件
    F.upper(F.col("category")).alias("cat_upper"),               # 內建字串
)
builtin.show(5)
print("=== explain:全部是原生運算式,會 codegen,沒有 BatchEvalPython ===")
builtin.explain()
""")

nb.divider("Python UDF:能用但要懂代價")

nb.md("""
## 2. Python UDF:語法、回傳型別,以及它為什麼慢

Python UDF 讓你用純 Python 寫欄位運算。三種寫法:
""")

nb.code("""
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType, DoubleType

# 寫法 A:用 udf() 包一個函式,並「明確指定回傳型別」(強烈建議,別靠推斷)
def bucketize(amount):
    if amount is None:            # ⚠️ null 處理:欄位可能是 None,不處理會炸
        return "unknown"
    if amount > 200:
        return "big"
    elif amount > 100:
        return "mid"
    return "small"

bucket_udf = udf(bucketize, StringType())

# 寫法 B:裝飾器語法(等價)
@udf(returnType=DoubleType())
def with_tax(amount):
    return None if amount is None else float(amount) * 1.05

out = txn.select("txn_id", "amount",
                 bucket_udf(F.col("amount")).alias("bucket"),
                 with_tax(F.col("amount")).alias("with_tax"))
out.show(5)
""")

nb.code("""
# 用 explain 看 Python UDF 的代價:出現 BatchEvalPython 節點(資料要送去 Python 逐批評估)
print("=== 注意 'BatchEvalPython' 節點——這是 Python↔JVM 的邊界 ===")
out.explain()
""")

nb.md("""
### Python UDF 慢在哪(三宗罪)
1. **逐列序列化**:每一列的資料要從 JVM 序列化 → 丟給 Python worker 進程 → 算完再序列化回 JVM。
   資料量大時,光是搬運就佔掉大部分時間。
2. **無法向量化**:一次一列,吃不到 CPU 的批次/向量化好處。
3. **Catalyst 黑箱**:如第 06 課所說,`BatchEvalPython` 上游的 filter **無法 pushdown 穿過它**,
   也不會 constant folding、不會 codegen。

> ⚠️ **回傳型別一定要對。** `udf(f, DoubleType())` 但你回傳 int 或字串,結果會變 `null` 或報錯。
> Python 的 `int` 要對應 Spark 的 `LongType`/`IntegerType`,`float` 對應 `DoubleType`,`str` 對應 `StringType`。
> 型別不符是 UDF 最常見的「結果整欄變 null」原因。

> ⚠️ **null 處理是你的責任。** UDF 收到的可能是 `None`;內建函式對 null 有一致語意(通常 null 進 null 出),
> 但你的 Python 函式沒處理 `None` 就會丟例外,整個 task 掛掉。
""")

nb.code("""
# 示範「UDF 擋住 pushdown」:同樣是過濾,內建版能 pushdown,UDF 版不行
# (a) 內建過濾:條件會下推
txn_p = txn  # CSV pushdown 有限,這裡重點看「有沒有 BatchEvalPython 卡住」
builtin_filter = txn_p.filter(F.col("amount") > 150).select("txn_id")

# (b) UDF 過濾:Catalyst 看不懂 UDF,過濾被卡在 BatchEvalPython 上面
@udf(returnType=T.BooleanType())
def is_big(a):
    return a is not None and a > 150
udf_filter = txn_p.filter(is_big(F.col("amount"))).select("txn_id")

print("=== 內建過濾(乾淨)===")
builtin_filter.explain()
print("\\n=== UDF 過濾(多了 BatchEvalPython,過濾發生在 Python 側)===")
udf_filter.explain()
""")

nb.divider("Pandas UDF:向量化 + Arrow 加速")

nb.md("""
## 3. Pandas UDF:一次處理一整批(向量化)

**Pandas UDF**(又叫 vectorized UDF)不再逐列,而是**成批**把資料以 **Arrow** 格式送進 Python,
你的函式收到的是 **`pandas.Series`**(一整批的欄),回傳也是 `Series`。好處:
- Arrow 是**欄式、零拷貝**的跨語言格式,序列化成本遠低於逐列 pickle。
- 你可以用 pandas / numpy 的**向量化運算**(底層是 C),而不是 Python for 迴圈。

四種類型(用 `pandas_udf` 或 `applyInPandas` / `groupBy().agg`):

| 類型 | 輸入 → 輸出 | 用途 |
|------|-------------|------|
| **Series → Series** | `pd.Series` → `pd.Series`(等長) | 最常見:對一欄做向量化轉換 |
| **Iterator** | `Iterator[Series]` → `Iterator[Series]` | 批次間需共用昂貴初始化(如載模型一次) |
| **Grouped Map** | `applyInPandas`:整組 `DataFrame` → `DataFrame` | 每組做複雜處理(如組內標準化) |
| **Grouped Agg** | `Series` → 純量 | 自訂聚合函式 |
""")

nb.md("""
> ⚠️ **兩個一定要注意的前置條件**(否則 Pandas UDF 會報錯):
> 1. **先 `import pandas as pd`(在定義 UDF 之前)**,而且**用真正的型別標註 `pd.Series`,不要用字串 `"pd.Series"`**。
>    Spark 靠函式的型別標註判斷 Pandas UDF 種類;寫成字串會被判為 `UNSUPPORTED_SIGNATURE`。
> 2. **Spark 的 Python worker 必須用「有裝 pandas/pyarrow 的同一個 Python」**。本課程的 `.venv`
>    已透過 `PYSPARK_PYTHON` 自動設定好;若你在別的環境看到 worker 端
>    `ModuleNotFoundError: No module named 'pandas'`,就是 worker 用到別的 Python —— 設定
>    `os.environ["PYSPARK_PYTHON"] = sys.executable` 即可。
""")

nb.code("""
import pandas as pd                       # 必須在定義 pandas_udf 之前 import
from typing import Iterator
from pyspark.sql.functions import pandas_udf

# (1) Series → Series:向量化版的 with_tax。用「真正的」型別標註 pd.Series(不要加引號)。
@pandas_udf(T.DoubleType())
def with_tax_vec(amount: pd.Series) -> pd.Series:
    return amount * 1.05          # 整個 Series 一次算(向量化),pandas 會自動處理 NaN

res = txn.select("txn_id", "amount", with_tax_vec(F.col("amount")).alias("with_tax"))
res.show(5)
print("=== explain:節點是 ArrowEvalPython(不是 BatchEvalPython)——走 Arrow 批次 ===")
res.explain()
""")

nb.code("""
# (2) Iterator[Series] -> Iterator[Series]:適合「每個 Python worker 只想初始化一次昂貴資源」
@pandas_udf(T.DoubleType())
def with_tax_iter(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
    # 這裡可以放「只做一次」的昂貴初始化,例如載入模型、建立連線
    rate = 1.05                   # 假裝這是昂貴初始化的結果
    for s in batches:             # 每次拿到一批(一個 Series)
        yield s * rate

txn.select("txn_id", with_tax_iter(F.col("amount")).alias("t")).show(5)
""")

nb.code("""
# (3) Grouped Map:applyInPandas —— 每個 group 收到一整個 pandas DataFrame,回傳 DataFrame
# 例:把每個 category 內的 amount 做 z-score 標準化(組內減平均除標準差)
schema = T.StructType(txn.schema.fields + [T.StructField("amount_z", T.DoubleType())])

def zscore(pdf: pd.DataFrame) -> pd.DataFrame:
    m, s = pdf["amount"].mean(), pdf["amount"].std()
    pdf = pdf.copy()
    pdf["amount_z"] = (pdf["amount"] - m) / (s if s and s > 0 else 1.0)
    return pdf

zs = txn.groupBy("category").applyInPandas(zscore, schema=schema)
zs.select("txn_id", "category", "amount", "amount_z").show(5)
""")

nb.code("""
# (4) Grouped Agg:pandas_udf 當聚合函式用(Series -> 純量),放進 groupBy().agg()
@pandas_udf(T.DoubleType())
def geo_mean(v: pd.Series) -> float:
    import numpy as np
    v = v[v > 0]                      # 幾何平均要正數
    return float(np.exp(np.log(v).mean())) if len(v) else float("nan")

txn.groupBy("category").agg(geo_mean(F.col("amount")).alias("geo_mean_amount")).show()
""")

nb.divider("效能實測:內建 vs Python UDF vs Pandas UDF")

nb.md("""
## 4. 效能實測(重點!)

同一個運算 `amount * 1.05`,三種寫法計時比較。為了避免惰性求值騙我們,每次都用 `count()` 這種
會實際掃過所有資料的 action 觸發完整計算。
""")

nb.code("""
import time

def timeit(label, build_df, n=3):
    # 跑 n 次取最短(避免 JIT 暖機、GC 干擾),用 count() 強制完整執行
    best = float("inf")
    for _ in range(n):
        t0 = time.perf_counter()
        build_df().count()
        best = min(best, time.perf_counter() - t0)
    print(f"{label:28s}: {best*1000:8.1f} ms")
    return best

# 準備:Python UDF、Pandas UDF
py_tax = udf(lambda a: None if a is None else float(a) * 1.05, T.DoubleType())

# 為了放大差異,把資料放大 5 倍(union 自己幾次)
big = txn
for _ in range(2):
    big = big.unionAll(big)      # 20萬 -> 80萬
big = big.cache(); big.count()   # 先 cache 並物化,排除讀檔干擾
print("測試資料筆數:", big.count())

timeit("內建 (F.col * 1.05)",  lambda: big.select((F.col("amount") * 1.05).alias("t")))
timeit("Python UDF (逐列)",    lambda: big.select(py_tax(F.col("amount")).alias("t")))
timeit("Pandas UDF (向量化)",  lambda: big.select(with_tax_vec(F.col("amount")).alias("t")))
""")

nb.md("""
### 怎麼解讀這個結果
你通常會看到:**內建 < Pandas UDF < Python UDF**(內建最快,Python UDF 最慢,常慢好幾倍)。
- 內建最快:純 JVM、codegen、零跨語言序列化。
- Pandas UDF 居中:有 Arrow 批次序列化成本,但向量化 + 零拷貝,遠優於逐列。
- Python UDF 最慢:逐列 pickle 來回 + Python 迴圈。

> 實際倍數會因機器、資料量、運算複雜度而異;運算越簡單、資料越大,內建的優勢越明顯。
> **結論不變:能不寫 UDF 就不寫;非寫不可,優先 Pandas UDF。**

> 💡 這裡 `cache()` 是為了公平比較(排除每次重讀 CSV)。cache 的細節在第 3 階段講。
""")

nb.divider("Spark 4.x 的新選擇與 toPandas()")

nb.md("""
## 5. Spark 4.x:SQL UDF 與 Arrow-optimized Python UDF

### SQL UDF(可被 Catalyst 優化!)—— 連第 08 課
Spark 4.0 支援用 SQL 定義函式:`CREATE FUNCTION ... RETURN <expr>`。因為函式體是**SQL 運算式**,
Catalyst **看得懂、能 inline、能優化**——不像 Python UDF 是黑箱。適合「純運算式邏輯」的自訂函式。
""")

nb.code("""
# SQL UDF:用 SQL 運算式定義,可被 Catalyst 內聯優化(Spark 4.x)
spark.sql(\"\"\"
CREATE OR REPLACE TEMPORARY FUNCTION amount_bucket(a DOUBLE)
RETURNS STRING
RETURN CASE WHEN a > 200 THEN 'big' WHEN a > 100 THEN 'mid' ELSE 'small' END
\"\"\")

txn.createOrReplaceTempView("txn")
spark.sql("SELECT txn_id, amount, amount_bucket(amount) AS bucket FROM txn LIMIT 5").show()

print("=== explain:SQL UDF 被展開成原生 CASE WHEN,沒有 BatchEvalPython ===")
spark.sql("SELECT amount_bucket(amount) AS b FROM txn WHERE amount > 100").explain()
""")

nb.md("""
### Arrow-optimized Python UDF(Spark 4.x)
Spark 4.x 讓「一般 Python UDF」也能走 Arrow 序列化,不必改寫成 Pandas UDF——
用 `udf(..., useArrow=True)`(或設 `spark.sql.execution.pythonUDF.arrow.enabled=true`)。
它保留逐列 UDF 的寫法,但用 Arrow 傳輸,通常比傳統 Python UDF 快。**但仍是 Catalyst 黑箱**,
只是「傳輸」變快,優化能力沒變——所以優先順位還是排在內建與 Pandas UDF 之後。
""")

nb.code("""
# Arrow-optimized Python UDF:寫法和一般 UDF 一樣,只加 useArrow=True
try:
    arrow_udf = udf(lambda a: None if a is None else float(a) * 1.05, T.DoubleType(), useArrow=True)
    txn.select(arrow_udf(F.col("amount")).alias("t")).show(3)
    print("useArrow=True 可用(Spark 4.x)")
except Exception as e:
    print("[視版本] 這個 Spark 版本的 udf() 不支援 useArrow 參數;觀念同上:讓逐列 UDF 走 Arrow 傳輸")
    print("  詳細:", type(e).__name__, str(e)[:120])
""")

nb.md("""
## 6. `toPandas()`:Arrow 加速與「拉回 driver」的風險

`df.toPandas()` 把 Spark DataFrame 轉成本機 `pandas.DataFrame`。開了
`spark.sql.execution.arrow.pyspark.enabled`(本課有開)後,它用 Arrow 傳輸,**快很多**。

> ⚠️ **最大的坑:`toPandas()` 會把「所有資料」collect 回 driver 的記憶體。** 對大表這會直接 OOM 打爆 driver。
> 它只適合「已經彙總 / 過濾到很小」的結果(例如要畫圖、要餵給 scikit-learn 的小資料)。
> **絕不要對原始大表 `toPandas()`。**
""")

nb.code("""
# 正確用法:先在 Spark 端彙總到很小,再 toPandas() 回來(例如給畫圖用)
small = txn.groupBy("category").agg(F.avg("amount").alias("avg_amount")).orderBy("category")
pdf = small.toPandas()          # 只有幾列,安全
print(type(pdf))
print(pdf)
""")

nb.divider("踩坑與面試點")

nb.md("""
## 7. 踩坑總表與「何時真的需要 UDF」

> ⚠️ **回傳型別不符 → 整欄變 null 或報錯。** Python `int`↔`LongType`、`float`↔`DoubleType`、`str`↔`StringType`。
> Pandas UDF 回傳的 `Series` dtype 也要對得上宣告的 Spark 型別。

> ⚠️ **null / NaN。** Python UDF 要自己判 `None`;Pandas UDF 裡 null 會變成 `NaN`(numeric)或 `None`(object),
> 向量化運算多半能自動處理,但要小心 `NaN` 汙染(如 `int` 欄有 null 會被 pandas 轉成 float)。

> ⚠️ **UDF 讓計畫無法 pushdown。** filter 卡在 `BatchEvalPython`/`ArrowEvalPython` 上面下不去,
> 資料源會多讀很多。**盡量先用內建條件過濾,再對「已經變小」的資料套 UDF。**

> ⚠️ **Pandas UDF 的 batch 大小。** 由 `spark.sql.execution.arrow.maxRecordsPerBatch`(預設 10000)控制。
> 每個 group / batch 若太大,可能在 Python 端 OOM(尤其 `applyInPandas` 一組要塞進記憶體)。

### 什麼時候「真的」需要 UDF?
- 邏輯**無法**用內建函式與其組合表達(例如呼叫外部 Python 函式庫、跑 ML 推論、複雜狀態計算)。
- 這種情況:**優先 Pandas UDF**(能向量化就向量化);要載昂貴資源用 **Iterator** 版;
  純運算式邏輯改用 **SQL UDF**。Python 逐列 UDF 是最後手段。

### 面試會問
- **Q:為什麼 Python UDF 慢?** A:逐列在 JVM↔Python 之間序列化、無法向量化、且是 Catalyst 黑箱
  (無 pushdown / codegen)。計畫裡是 `BatchEvalPython`。
- **Q:Pandas UDF 為什麼快?** A:用 Arrow 欄式零拷貝**成批**傳輸,Python 端用向量化(numpy/pandas, C 實作)處理,
  計畫裡是 `ArrowEvalPython`。
- **Q:內建函式 vs UDF 怎麼選?** A:永遠先找內建;內建做不到才 Pandas UDF;純運算式可用 SQL UDF;逐列 Python UDF 最後。
- **Q:`toPandas()` 有什麼風險?** A:把全部資料 collect 回 driver,大表會 OOM;只對已彙總的小結果用。
""")

nb.divider("練習")

nb.exercise("""
**練習 1(核心):把 Python UDF 改寫成內建函式 / Pandas UDF,並比較計畫與時間**

給定需求:對 transactions 算 `label = 'VIP' if amount*quantity > 500 else 'normal'`。
(a) 先用 **Python UDF** 實作,`explain()` 找出 `BatchEvalPython`,並計時。
(b) 改用**內建** `F.when(...).otherwise(...)` 實作,`explain()` 確認沒有 Python 節點,並計時。
(c) 再用 **Pandas UDF(Series→Series)** 實作,`explain()` 找 `ArrowEvalPython`,並計時。
比較三者的計畫與時間,寫下結論。
""", starter="""import time
# (a) Python UDF  (b) 內建  (c) Pandas UDF —— 三種都 explain + 計時
""")

nb.exercise("""
**練習 2:pushdown 被 UDF 擋住**

寫一個 UDF `flag(cat)` 回傳 `cat == 'electronics'`。
用它過濾 transactions 並 `explain()`;再用內建 `F.col("category") == 'electronics'` 過濾並 `explain()`。
指出兩份計畫中「過濾」發生的位置差異,說明為什麼 UDF 版讀的資料更多。
""", starter="# 你的作答\n")

nb.exercise("""
**練習 3:grouped agg 自訂聚合**

用 grouped-agg Pandas UDF 寫一個「截尾平均(trimmed mean)」:去掉每組 amount 最高與最低各 10% 後的平均。
套用在 `groupBy("category")` 上,和內建 `F.avg("amount")` 的結果對照。
""", starter="""from pyspark.sql.functions import pandas_udf
# @pandas_udf(...) def trimmed_mean(...): ...
""")

nb.note("寫下:BatchEvalPython vs ArrowEvalPython 的差別、你實測到的三種寫法時間比、以及你自己的「何時才寫 UDF」判準。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 優先順位 | 內建函式 > SQL UDF(運算式) > Pandas UDF > Arrow Python UDF > Python UDF |
| Python UDF | `udf(f, ReturnType)` / `@udf(...)`;計畫 `BatchEvalPython`;逐列、慢、黑箱 |
| Pandas UDF 類型 | Series→Series、Iterator、grouped map(`applyInPandas`)、grouped agg;計畫 `ArrowEvalPython` |
| 開 Arrow | `spark.sql.execution.arrow.pyspark.enabled=true` |
| SQL UDF | `CREATE [TEMPORARY] FUNCTION ... RETURN <expr>`;**可被 Catalyst 優化**(4.x) |
| Arrow Python UDF | `udf(..., useArrow=True)`;傳輸走 Arrow(4.x),但仍是黑箱 |
| `toPandas()` | Arrow 加速;⚠️ 把全部資料拉回 driver → 只對小結果用 |
| 回傳型別 | int→Long、float→Double、str→String;不符會變 null |
| null | Python UDF 自己判 `None`;Pandas UDF 注意 NaN |
| batch 大小 | `spark.sql.execution.arrow.maxRecordsPerBatch`(預設 10000) |

## 📖 延伸閱讀
- PySpark:Pandas UDFs & Arrow：https://spark.apache.org/docs/latest/api/python/user_guide/sql/arrow_pandas.html
- 內建函式全表:https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html
- SQL CREATE FUNCTION:https://spark.apache.org/docs/latest/sql-ref-syntax-ddl-create-function.html
- 下一課:`08_spark4_features` —— ANSI mode、VARIANT、SQL UDF、session variables、pipe syntax、collation。
""")

nb.save("../notebooks/07_udf_pandas_udf_arrow.ipynb")
