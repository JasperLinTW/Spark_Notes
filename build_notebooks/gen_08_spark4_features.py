from nbhelper import NB

nb = NB(title="第 08 課:Spark 4.x 新特性")

nb.md("""
# 第 08 課:Spark 4.x 新特性 🚀

Spark 4.0 是一次「語意層級」的大改版,不只是加功能,還**改了預設行為**——最重要的就是 **ANSI mode 預設開啟**,
這會讓很多在 3.x 靜靜回傳 `NULL` 的錯誤,在 4.x 直接**報錯**。這是升級最大的踩坑點,也是本課的重頭戲。

其餘新特性(VARIANT、SQL UDF、session variables、SQL pipe syntax、collation)則是讓 Spark SQL
更有表達力、更好處理半結構化資料。每個特性我們都用「解決什麼痛點 → 範例 → 版本註記」的節奏講,
而且對本機版本可能不支援的,一律用 `try/except` 包起來或標 **[視版本]**,保證整份 notebook 不會卡死。
""")

nb.md("""
## 學習目標
- 理解 **ANSI mode(4.0 預設開啟)**:嚴格型別轉換、算術溢位/除零報錯、字串轉數字失敗行為,以及對舊程式的升級衝擊。
- 會用 **VARIANT** 型別處理半結構化資料(`parse_json`、`variant_get`、`to_variant`),並說得出相對 `from_json + schema` 的優勢。
- 會用 **SQL UDF**(`CREATE FUNCTION ... RETURN`),知道它為何能被 Catalyst 優化。
- 會用 **session variables**(`DECLARE` / `SET VAR`)在 SQL 中帶變數。
- 認識 **SQL pipe syntax(`|>`)** 與 **collation**(大小寫不敏感比較)。
- 對每個特性都能講出「它解決什麼痛點」,並知道哪些是 [視版本] 才有。
""")

nb.md("""
## 先修 / 前置
- 第 06 課(Catalyst)、第 07 課(UDF;本課的 SQL UDF 接續)。
- 資料檔:`../data/events.jsonl`(巢狀半結構化事件,3 萬列)、`../data/transactions.csv`。
- 版本:以 **Spark 4.x** 為基準。你本機若是較舊的 4.0.0 或 3.x,部分語法會 [視版本] 用 try/except 顯示訊息並給等價做法。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第08課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
# 印出目前 ANSI 設定(4.0 預設應為 true)
print("ANSI mode 目前:", spark.conf.get("spark.sql.ansi.enabled"))
""")

nb.divider("ANSI mode(4.0 預設開啟,升級重點)")

nb.md("""
## 1. ANSI mode:從「悄悄給 NULL」到「明確報錯」

**痛點:** 在 Spark 3.x(ANSI 預設**關**),很多錯誤會被「吞掉」——除以零得到 `NULL`、整數溢位靜靜繞回、
把 `'abc'` 轉成數字得到 `NULL`。資料錯了你卻沒收到任何警告,結果 dashboard 數字是錯的還不知道。

**Spark 4.0 把 `spark.sql.ansi.enabled` 預設改成 `true`**,遵循 SQL 標準:這些情況**直接丟例外**,
逼你正視問題。這對資料正確性是好事,但**升級舊程式時會大量「突然報錯」**——這正是要提前演練的地方。

三類會改變行為的情況:
1. **算術溢位**:`INT` 相加超過上限 → 4.x 報 `ARITHMETIC_OVERFLOW`,3.x 靜靜繞回。
2. **除以零**:`x / 0` → 4.x 報 `DIVIDE_BY_ZERO`,3.x 給 `NULL`。
3. **無效轉型**:`CAST('abc' AS INT)` → 4.x 報 `CAST_INVALID_INPUT`,3.x 給 `NULL`。

我們用 `spark.conf` 開關,對照「前後行為差異」,並用 `try/except` 把錯誤印出來看清楚。
""")

nb.code("""
def show_behavior(sql_expr, label):
    # 在目前 ANSI 設定下執行一段 SQL,印出結果或攔截到的錯誤類型
    try:
        v = spark.sql(f"SELECT {sql_expr} AS r").collect()[0]["r"]
        print(f"  [{label}] 結果 = {v}")
    except Exception as e:
        msg = str(e).splitlines()[0]
        print(f"  [{label}] 報錯 -> {msg[:110]}")

for expr in ["CAST('abc' AS INT)", "1 / 0", "CAST(100000 AS TINYINT)"]:
    print(f"運算式:{expr}")
    spark.conf.set("spark.sql.ansi.enabled", True)   # 4.0 預設:嚴格
    show_behavior(expr, "ANSI=ON  (4.0 預設)")
    spark.conf.set("spark.sql.ansi.enabled", False)  # 模擬 3.x 的寬鬆行為
    show_behavior(expr, "ANSI=OFF (舊行為)")
    print()

spark.conf.set("spark.sql.ansi.enabled", True)       # 還原成 4.0 預設
""")

nb.md("""
### 解讀
- ANSI=ON:三個運算式都**報錯**(`CAST_INVALID_INPUT`、`DIVIDE_BY_ZERO`、`ARITHMETIC_OVERFLOW` 之類的錯誤類別)。
- ANSI=OFF:分別得到 `NULL`、`NULL`、以及溢位繞回的怪值。

> ⚠️ **升級衝擊(務必記住):** 從 3.x 升到 4.0,原本「跑得過、只是偶爾出 NULL」的 pipeline 可能開始**整批失敗**。
> 常見肇因:CSV 裡有髒字串被 `CAST` 成數字、金額欄有 `x/0`、彙總時 `SUM` 溢位。
> **正確做法**不是把 ANSI 關掉逃避,而是:
> - 用 **`try_cast(...)`**、**`try_divide(a, b)`**、**`try_add/try_multiply`** 這類「try_ 版本」函式,失敗時回 `NULL` 而不炸,
>   讓你**顯式**選擇容錯的地方。
> - 或先清洗/驗證資料。
""")

nb.code("""
# 正解:用 try_ 系列函式,在你「明確想容錯」的地方安全回 NULL(即使 ANSI=ON)
spark.sql(\"\"\"
SELECT
  try_cast('abc' AS INT)      AS bad_cast,   -- NULL,不報錯
  try_divide(1, 0)            AS div0,        -- NULL,不報錯
  try_cast('123' AS INT)      AS good_cast    -- 123
\"\"\").show()
""")

nb.code("""
# 實務情境:transactions 若有髒 amount,ANSI 下直接 cast 會炸;用 try_cast 安全處理並找出髒列
txn = spark.read.option("header", True).csv("../data/transactions.csv")  # 全當字串讀進來
cleaned = txn.select(
    "txn_id",
    F.expr("try_cast(amount AS DOUBLE)").alias("amount_num"),
)
bad_rows = cleaned.filter(F.col("amount_num").isNull())
print("轉型失敗(髒)的列數:", bad_rows.count())   # 用 try_cast 把「無法轉的」標成 null 再處理
cleaned.show(3)
""")

nb.divider("VARIANT:半結構化資料的新型別")

nb.md("""
## 2. VARIANT 型別:免預先定 schema 的半結構化資料

**痛點:** 傳統上處理 JSON 要嘛整欄當字串(不能查詢),要嘛用 `from_json` **事先寫死一份 schema**——
但真實的事件 JSON 常常**每種事件欄位都不一樣**(`purchase` 有 `sku/price`,`click` 有 `x/y`,`signup` 是空的)。
硬要定一份大 schema 又醜又脆,來源多一個欄位就要改 schema。

**VARIANT**(Spark 4.0 新型別,借鑑 Snowflake / Parquet Variant)把半結構化資料存成一種
**可高效查詢的二進位格式**,**不用預先定 schema**,查詢時再用 `variant_get` 動態取值。

相關函式:
- `parse_json(str)`:把 JSON 字串 → VARIANT。
- `variant_get(v, '$.path', 'type')`:從 VARIANT 取出某路徑的值並轉型。
- `try_variant_get(...)`:取不到/轉不動時回 NULL(不炸)。
- `to_variant(...)` / `to_json(v)`:互轉。

我們的 `events.jsonl` 每列長這樣:
`{"event_id":2,"type":"purchase","ts":"...","user":{"id":2204,"device":"web"},"props":{"sku":"SKU-516","price":226.08,"items":3}}`
——`props` 的內容隨 `type` 而不同,正是 VARIANT 的好戰場。
""")

nb.code("""
# 先把每一行 JSON 讀成「一整欄字串」,再 parse_json 成 VARIANT(視版本)
raw = spark.read.text("../data/events.jsonl").toDF("json_str")

try:
    v = raw.select(F.expr("parse_json(json_str)").alias("v"))
    # 用 variant_get 動態取值:不同 type 的 props 欄位不同,也不用預先定 schema
    parsed = v.select(
        F.expr("variant_get(v, '$.event_id', 'int')").alias("event_id"),
        F.expr("variant_get(v, '$.type', 'string')").alias("type"),
        F.expr("variant_get(v, '$.user.device', 'string')").alias("device"),
        # 下面兩個只有某些 type 有;取不到自動是 null(用 try_ 版更保險)
        F.expr("try_variant_get(v, '$.props.price', 'double')").alias("price"),
        F.expr("try_variant_get(v, '$.props.code', 'int')").alias("err_code"),
    )
    parsed.show(8, truncate=False)
    print("VARIANT 可用 ✅")
    _VARIANT_OK = True
except Exception as e:
    print("[視版本] 這個 Spark 版本可能不支援 VARIANT:", str(e).splitlines()[0][:120])
    print("→ 下一個 cell 提供等價的 from_json + schema 做法")
    _VARIANT_OK = False
""")

nb.code("""
# 等價 / 對照做法:傳統 from_json + 事先定義 schema(VARIANT 不支援時也能跑)
# 注意:schema 要「把所有 type 可能出現的欄位」都列出來,這正是 VARIANT 想省掉的麻煩
props_schema = T.StructType([
    T.StructField("sku", T.StringType()),
    T.StructField("price", T.DoubleType()),
    T.StructField("items", T.IntegerType()),
    T.StructField("code", T.IntegerType()),
    T.StructField("msg", T.StringType()),
    T.StructField("x", T.IntegerType()),
    T.StructField("y", T.IntegerType()),
])
event_schema = T.StructType([
    T.StructField("event_id", T.IntegerType()),
    T.StructField("type", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("user", T.StructType([
        T.StructField("id", T.IntegerType()),
        T.StructField("device", T.StringType()),
    ])),
    T.StructField("props", props_schema),
])

fj = raw.select(F.from_json("json_str", event_schema).alias("e"))
fj.select("e.event_id", "e.type", "e.user.device", "e.props.price", "e.props.code").show(8, truncate=False)
""")

nb.md("""
### VARIANT vs `from_json + schema`:優劣對照

| | VARIANT | from_json + schema |
|---|---------|--------------------|
| 要先定 schema? | **不用** | 要,且要涵蓋所有可能欄位 |
| 來源多欄位 | 自動容納,查詢時再取 | 沒定到就讀不到,得改 schema |
| 查詢彈性 | 高(`variant_get` 動態路徑) | 固定在 schema 結構上 |
| 型別安全 | 查詢時才轉型 | 讀取時就定型 |
| 適用 | 欄位多變、探索性、log/事件 | 結構穩定、已知 schema |

> 💡 心法:**結構穩定 → from_json + schema(型別明確);結構多變 / 探索 → VARIANT(免 schema、查詢彈性)。**
""")

nb.divider("SQL UDF、session variables")

nb.md("""
## 3. SQL UDF:可被 Catalyst 優化的自訂函式(接續第 07 課)

**痛點:** Python UDF 是 Catalyst 黑箱(第 07 課),但有時你只是想封裝一段**SQL 運算式**重複使用。
Spark 4.0 的 **SQL UDF** 用 `CREATE FUNCTION ... RETURN <SQL 運算式>` 定義,函式體是 SQL,
Catalyst **看得懂、能內聯(inline)、能一起優化**——效能等同直接寫該運算式,又有函式的可讀性與重用。
""")

nb.code("""
# SQL UDF:定義一個把金額分級的函式,函式體是純 SQL 運算式
spark.sql(\"\"\"
CREATE OR REPLACE TEMPORARY FUNCTION amount_tier(a DOUBLE)
RETURNS STRING
RETURN CASE WHEN a >= 300 THEN 'high'
            WHEN a >= 100 THEN 'mid'
            ELSE 'low' END
\"\"\")

txn = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
txn.createOrReplaceTempView("txn")
spark.sql("SELECT txn_id, amount, amount_tier(amount) AS tier FROM txn LIMIT 5").show()

# 關鍵:explain 顯示函式被展開成原生 CASE WHEN(沒有 BatchEvalPython),可被優化
print("=== SQL UDF 被 inline 成原生運算式 ===")
spark.sql("SELECT amount_tier(amount) t FROM txn WHERE amount > 100").explain()
""")

nb.md("""
## 4. Session variables:`DECLARE` / `SET VAR`

**痛點:** 想在一連串 SQL 中共用一個「參數」(門檻值、日期、國家清單),以前只能在 Python 端字串拼接,
容易出錯又難讀。Spark 4.0 支援**真正的 SQL session 變數**:`DECLARE` 宣告、`SET VAR` 賦值,SQL 中直接引用。
""")

nb.code("""
try:
    spark.sql("DECLARE OR REPLACE min_amount DOUBLE")          # 宣告變數
    spark.sql("SET VAR min_amount = 250")                       # 賦值
    spark.sql("SELECT COUNT(*) AS big_txns FROM txn WHERE amount > min_amount").show()
    # 變數可再改,不必改查詢字串
    spark.sql("SET VAR min_amount = 100")
    spark.sql("SELECT COUNT(*) AS big_txns FROM txn WHERE amount > min_amount").show()
    print("session variables 可用 ✅")
except Exception as e:
    print("[視版本] 此版本可能不支援 DECLARE/SET VAR:", str(e).splitlines()[0][:120])
    print("→ 等價做法:用 Python 變數 + f-string 或 spark.sql(..., args=...) 參數化查詢")
""")

nb.divider("SQL pipe syntax 與 collation")

nb.md("""
## 5. SQL pipe syntax(`|>`):把 SQL 寫成「一步接一步」

**痛點:** 傳統 SQL 的語法順序(`SELECT ... FROM ... WHERE ... GROUP BY ...`)和**執行順序**不一致,
巢狀子查詢一多就很難讀。Spark 4.x 引入 **pipe syntax(`|>`)**:從 `FROM` 開始,像資料流一樣
一段段 `|> WHERE`、`|> AGGREGATE`、`|> SELECT` 往下接,讀起來就是「資料實際流過的順序」,
很像 DataFrame 的 method chaining。**[視版本]** 這是較新的功能。
""")

nb.code("""
# pipe syntax:FROM ... |> WHERE ... |> AGGREGATE ...(視版本)
pipe_sql = \"\"\"
FROM txn
|> WHERE amount > 100
|> AGGREGATE COUNT(*) AS cnt, ROUND(AVG(amount), 2) AS avg_amount
   GROUP BY category
|> ORDER BY cnt DESC
\"\"\"
try:
    spark.sql(pipe_sql).show()
    print("pipe syntax 可用 ✅")
except Exception as e:
    print("[視版本] 此版本可能不支援 pipe syntax(|>):", str(e).splitlines()[0][:120])
    print("→ 等價的傳統 SQL 如下:")
    spark.sql(\"\"\"
        SELECT category, COUNT(*) AS cnt, ROUND(AVG(amount),2) AS avg_amount
        FROM txn WHERE amount > 100
        GROUP BY category ORDER BY cnt DESC
    \"\"\").show()
""")

nb.md("""
## 6. Collation:字串定序與大小寫不敏感比較

**痛點:** 「`'TW'` 要不要等於 `'tw'`?」「排序要不要區分大小寫/口音?」以前都得自己 `lower()` / `upper()`
到處包,容易漏。Spark 4.0 支援 **collation**:直接對字串欄位指定定序規則(如 `UTF8_LCASE` 大小寫不敏感),
比較與排序自動照規則走。**[視版本]**。
""")

nb.code("""
# collation:用 COLLATE 做大小寫不敏感比較(視版本)
try:
    r = spark.sql(\"\"\"
        SELECT 'TW' = 'tw'                              AS default_eq,   -- 一般:false
               'TW' COLLATE UTF8_LCASE = 'tw'           AS lcase_eq      -- 大小寫不敏感:true
    \"\"\").collect()[0]
    print("預設比較 'TW'='tw':", r["default_eq"], " | 大小寫不敏感:", r["lcase_eq"])
    print("collation 可用 ✅")
except Exception as e:
    print("[視版本] 此版本可能不支援 COLLATE:", str(e).splitlines()[0][:120])
    print("→ 等價做法:用 lower()/upper() 兩邊統一,例如 lower(country) = lower('tw')")
    spark.sql("SELECT lower('TW') = lower('tw') AS eq").show()
""")

nb.divider("踩坑與面試點")

nb.md("""
## 7. 踩坑與最佳實務

> ⚠️ **升級到 4.0 最大的雷就是 ANSI mode。** 別因為「舊 pipeline 開始報錯」就無腦
> `spark.sql.ansi.enabled=false` 關掉——那是把資料正確性問題掃到地毯下。正解:找出報錯的 cast/除法,
> 換成 `try_cast` / `try_divide` 等 try_ 函式,或修資料。把「哪裡容許失敗」變成**你的顯式決定**。

> ⚠️ **VARIANT / pipe syntax / collation / session variables 都有版本門檻。** 不同 4.x 修訂版支援度不同,
> 生產環境用之前先在目標版本上驗證。本課全部用 `try/except` 或 [視版本] 標記,確保 notebook 不會整份掛掉。

> ⚠️ **VARIANT 不是萬靈丹。** 它犧牲了「讀取時型別檢查」;結構穩定的資料用明確 schema 反而更安全、更好維護。

> ⚠️ **SQL UDF vs Python UDF 別搞混。** SQL UDF(函式體是 SQL 運算式)可被優化;Python UDF 是黑箱(第 07 課)。
> 能用 SQL 運算式表達的邏輯,優先寫成 SQL UDF。

### 面試會問
- **Q:Spark 4.0 ANSI mode 預設開啟帶來什麼影響?** A:除零、無效 cast、算術溢位從「回 NULL/繞回」變成「報錯」,
  提升資料正確性,但升級舊程式可能大量失敗;用 `try_*` 函式在需要處顯式容錯。
- **Q:VARIANT 解決什麼問題?和 from_json 差在哪?** A:免預先定 schema 存半結構化資料,查詢時 `variant_get` 動態取值;
  適合欄位多變的事件/log;from_json 需固定 schema、適合穩定結構。
- **Q:SQL UDF 為何比 Python UDF 好?** A:函式體是 SQL 運算式,Catalyst 能 inline 與優化,無跨語言序列化,不是黑箱。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:ANSI mode 前後對照 + try_ 修正**

`../data/transactions.csv` 用「全欄字串」讀進來(不 inferSchema)。在 ANSI=ON 下,直接
`CAST(amount AS DOUBLE)` 若遇到髒值會怎樣?用 `try_cast` 找出所有無法轉成數字的列並計數。
再開關 `spark.sql.ansi.enabled` 觀察 `SELECT 10 / (quantity - quantity)`(除以零)在 ON/OFF 的差別。
""", starter="""raw = spark.read.option("header", True).csv("../data/transactions.csv")
raw.createOrReplaceTempView("t")
# 你的作答:try_cast、開關 ANSI、對照
""")

nb.exercise("""
**練習 2:VARIANT / from_json 取值**

從 `../data/events.jsonl` 算出「每種 device 的 purchase 事件平均 price」。
若你的版本支援 VARIANT,用 `parse_json` + `variant_get`;否則用 `from_json` + schema。
(提示:只有 `type='purchase'` 的列有 `props.price`。)
""", starter="""raw = spark.read.text("../data/events.jsonl").toDF("json_str")
# 你的作答
""")

nb.exercise("""
**練習 3:SQL UDF + session variable**

定義一個 SQL UDF `is_big(a DOUBLE, thr DOUBLE) RETURNS BOOLEAN`,回傳 `a > thr`。
用 `DECLARE`/`SET VAR` 宣告一個門檻變數,查出 transactions 中 `is_big(amount, 門檻)` 為真的筆數。
`explain()` 確認 SQL UDF 被 inline(沒有 Python 節點)。若版本不支援 session variable,改用參數化查詢。
""", starter="# 你的作答\n")

nb.note("寫下:ANSI mode 讓你哪些舊寫法會炸、對應的 try_ 函式;VARIANT vs from_json 你會怎麼選;哪些特性在你本機版本標了 [視版本]。")

nb.md("""
## 📋 本課小抄

| 特性 | 重點 / 語法 | 版本 |
|------|-------------|------|
| ANSI mode | `spark.sql.ansi.enabled`(**4.0 預設 true**);除零/溢位/無效 cast → 報錯 | 4.0 |
| 容錯函式 | `try_cast`、`try_divide`、`try_add`、`try_multiply`、`try_variant_get` | — |
| VARIANT | `parse_json`、`variant_get(v,'$.path','type')`、`try_variant_get`、`to_variant`、`to_json` | 4.0 [視版本] |
| from_json | `from_json(col, schema)`;結構穩定時用 | 通用 |
| SQL UDF | `CREATE [TEMPORARY] FUNCTION f(...) RETURNS t RETURN <expr>`;可被 inline 優化 | 4.0 |
| Session var | `DECLARE x t` / `SET VAR x = ...`;SQL 中直接引用 | 4.0 [視版本] |
| Pipe syntax | `FROM t |> WHERE ... |> AGGREGATE ... GROUP BY ... |> ORDER BY ...` | 4.x [視版本] |
| Collation | `col COLLATE UTF8_LCASE`;大小寫/口音不敏感比較與排序 | 4.0 [視版本] |

## 📖 延伸閱讀
- Spark 4.0 Release Notes / Migration Guide:https://spark.apache.org/docs/latest/sql-migration-guide.html
- ANSI Compliance:https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html
- VARIANT data type:https://spark.apache.org/docs/latest/sql-ref-datatypes.html
- SQL pipe syntax / CREATE FUNCTION:官方 SQL Reference
- 下一課:`09_spark_connect` —— client-server 架構,讓你從任意 IDE 輕量遠端連叢集。
""")

nb.save("../notebooks/08_spark4_features.ipynb")
