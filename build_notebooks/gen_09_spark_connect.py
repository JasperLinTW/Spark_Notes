from nbhelper import NB

nb = NB(title="第 09 課:Spark Connect")

nb.md("""
# 第 09 課:Spark Connect 🔌

過去要用 Spark,你的程式(driver)必須**把整個 Spark 引擎塞進自己的行程**——JVM、一堆相依套件、
和叢集綁死的版本。想從筆電、IDE、或一個輕量 web 服務連上遠端叢集?很痛苦。

**Spark Connect**(Spark 3.4 引入,Spark 4.0 成熟、成為推薦的連線方式)把架構改成 **client-server**:
你的 client 只負責把查詢變成一份 **unresolved logical plan**,透過 **gRPC** 送到 server,
server 端才真正跑 Catalyst / Tungsten / 排程。client 因此可以非常輕薄,還能跨語言、跨版本。

> ℹ️ 本課大量內容是**架構觀念 + 指令示範**。真正「啟動 server、遠端連線」需要你本機裝好 Spark,
> 這些 cell 會標 **[不需執行 / 需已安裝]**。就算不跑,你也要能講清楚它怎麼運作、和傳統模式差在哪。
""")

nb.md("""
## 學習目標
- 說得出 Spark Connect 是什麼:**client-server + gRPC + 送 unresolved logical plan**。
- 用文字圖解對比 **傳統 driver 模式** vs **Connect 模式** 的架構差異。
- 講得出好處:輕量 client、多語言、版本解耦、穩定性(client 崩潰不影響 server)、適合互動與應用嵌入。
- 知道限制:部分 RDD / `SparkContext` 低階 API 在 Connect 下不支援。
- 會用 `start-connect-server.sh` 啟動 server、用 `SparkSession.builder.remote("sc://...")` 連線(最小步驟)。
- 理解 **Databricks Connect / Databricks Free Edition** 是 Spark Connect 的應用。
- 懂踩坑:`remote()` 與 `master()` 互斥;哪些 API 不可用。
""")

nb.md("""
## 先修 / 前置
- 第 00 課(SparkSession)、第 02 課(Driver / Executor 架構)。
- 本課「連線」相關 cell 需要本機已安裝 `pyspark==4.x`;沒有也沒關係,觀念與指令照樣讀得懂。
- 不需要任何 `../data/` 檔案(有連上 server 的話,範例查詢用 `spark.range()` 即可)。
""")

nb.md("""
## 1. 傳統 driver 模式 vs Spark Connect 模式(架構對比)

### 傳統模式(monolithic driver)
```
┌──────────────────────────────────────────────┐
│  你的應用行程 = Driver(胖!)                    │
│   ├─ 你的 Python/Scala 程式碼                   │
│   ├─ 完整的 Spark 引擎(JVM、Catalyst、排程器)   │  ← 全部塞在同一個行程
│   └─ 透過 Py4J 在同機和 JVM 溝通                 │
└───────────────┬──────────────────────────────┘
                │ 直接指揮
        ┌───────┴────────┐
     Executor         Executor        (在叢集上)
```
問題:client 和引擎綁死同一行程 → 相依沉重、和叢集版本強耦合、client 一崩整個 app 掛、
難以嵌入一般應用或多使用者共享。

### Spark Connect 模式(client-server)
```
┌─────────────────────────┐        gRPC        ┌──────────────────────────────┐
│  輕量 Client(瘦!)       │  (送 unresolved    │  Spark Connect Server         │
│   ├─ 你的程式碼           │   logical plan,     │   ├─ 完整 Spark 引擎(Driver)  │
│   ├─ DataFrame API 門面   │───   protobuf   ──▶│   ├─ Catalyst / Tungsten      │
│   └─ gRPC client          │◀── 回傳 Arrow 批次 ─│   └─ 排程 Executors           │
│   (幾乎不含 Spark 引擎)   │                     └───────────────┬──────────────┘
└─────────────────────────┘                              ┌───────┴────────┐
                                                       Executor        Executor
```
- client 端呼叫 `df.filter(...).groupBy(...)` 時,**不執行**,只是把它組成一份 **unresolved logical plan**
  (用 protobuf 序列化)。
- 透過 **gRPC** 送到 server;server 端做 analyze → optimize → 執行,把結果以 **Arrow** 批次串流回來。
- client 因此**不需要完整 Spark、不需要 JVM**(Python client 只要 `pyspark` 的 connect 部分 + gRPC)。
""")

nb.md("""
## 2. 為什麼要這樣改?(好處)

| 好處 | 說明 |
|------|------|
| **輕量 client** | client 不含完整引擎,可裝在筆電、IDE、CI、輕量服務,甚至瀏覽器後端 |
| **多語言** | 協定是語言中立的 gRPC/protobuf;Python、Scala、Go、Rust… 都能寫 client |
| **版本解耦** | client 與 server 版本可不同,升級叢集不必同步改所有 client |
| **穩定性 / 隔離** | client 崩潰**不影響** server;一個 server 可服務多個 client,彼此隔離 |
| **互動與嵌入** | 適合 notebook、IDE 即時開發,以及把 Spark 能力嵌進一般應用程式 |
| **可觀測 / 安全** | server 是明確的服務邊界,便於做認證、資源控管、監控 |

> 💡 一句話:**把「寫查詢的地方」和「跑查詢的地方」拆開**,client 只送計畫、server 專心算。
""")

nb.md("""
## 3. 限制:哪些 API 在 Connect 下不能用

Spark Connect 的 client 只操作 **DataFrame / SQL 這類「高階、可序列化成 logical plan」的 API**。
因此**低階、需要直接觸碰引擎內部的 API 不支援**:

- **`SparkContext`**:Connect 的 `SparkSession` **沒有** `sparkContext`。凡是 `spark.sparkContext.xxx`(如
  `setLogLevel`、`parallelize`、`accumulator`、`broadcast` 低階版)都不能用。
- **RDD API**:`df.rdd`、`sc.parallelize(...)`、`rdd.map/reduce` 等 RDD 操作不支援(Connect 是 DataFrame-first)。
- 依賴 driver JVM 內部物件的東西(某些 `_jvm` / `_jsc` 的 hack)。

> 大多數「正常」的 DataFrame / Spark SQL / 內建函式 / Pandas UDF 都**照常可用**——這也是為什麼
> 官方鼓勵大家早點改用 DataFrame API 而非 RDD:未來(含 Connect)都以 DataFrame 為主。
""")

nb.code("""
# [不需執行 / 需已安裝] 啟動 Spark Connect Server —— 這是 shell 指令,不是 Python
# 在終端機執行(需已安裝 Spark 4.x,含 sbin/start-connect-server.sh):
#
#   $SPARK_HOME/sbin/start-connect-server.sh \\
#     --packages org.apache.spark:spark-connect_2.13:4.0.0
#
# 說明:
#  - start-connect-server.sh 會在本機起一個 Connect server,預設監聽 gRPC 埠 15002。
#  - --packages 指定 spark-connect 套件(版本要對上你的 Spark 與 Scala 版本,如 2.13)。
#  - 停止:$SPARK_HOME/sbin/stop-connect-server.sh
#
# 若你是 pip 安裝的 pyspark,也可用內建腳本;找不到 $SPARK_HOME 時:
#   python -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))"   # 這底下有 sbin/
print("這個 cell 是指令示範,標 [不需執行]。要玩真的請在終端機依上面步驟啟動 server。")
""")

nb.code("""
# [不需執行 / 需已安裝] 連線到 Connect Server —— client 端程式碼
# 重點:用 .remote("sc://host:port") 而不是 .master(...)
from pyspark.sql import SparkSession

spark_remote = (
    SparkSession.builder
    .remote("sc://localhost:15002")   # sc:// 就是 Spark Connect 協定;連本機剛起的 server
    .getOrCreate()
)
print(spark_remote.range(5).toPandas())   # client 送 plan、server 算、Arrow 回傳結果
""")

nb.md("""
### 「連上之後,程式碼幾乎一模一樣」——這是重點
Spark Connect 的設計目標就是 **client API 與傳統模式幾乎相同**。你在本課程前幾課學的
DataFrame / SQL 寫法,連上 Connect 後**原封不動**都能用:

```python
# 不管是傳統 spark 還是 connect 的 spark_remote,下面這段長得一樣:
df = spark.read.parquet("/data/txn")           # 讀資料
res = (df.filter("amount > 100")
         .groupBy("category")
         .count()
         .orderBy("count", ascending=False))
res.show()
res.explain()                                   # explain 也能用(server 端產生計畫回傳)
```

唯一要改的通常只有**建立 session 的那一行**(`.master(...)` → `.remote("sc://...")`),
以及**別再用 `sparkContext` / RDD**。這就是「版本解耦、多語言、輕量 client」能成立的原因:
協定層抽象掉了引擎。
""")

nb.code("""
# 在「目前這個(可能是本機傳統模式)」session 上,示範怎麼判斷自己是不是 Connect session
# 這段可以實際跑:沒有 Connect 也能安全執行
try:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("SparkNotes-第09課").master("local[*]") \\
        .config("spark.ui.showConsoleProgress", "false").getOrCreate()
    # Connect session 沒有 sparkContext;傳統 session 有。用這點判斷。
    is_connect = not hasattr(spark, "sparkContext")
    print("這是 Connect session 嗎?", is_connect)
    print("Spark 版本:", spark.version)
    spark.range(3).show()   # DataFrame API 在兩種模式下都一樣
except Exception as e:
    print("(本機沒有可用的 Spark 也沒關係,這是觀念課)", str(e).splitlines()[0][:120])
""")

nb.md("""
## 3.5 Py4J vs gRPC:溝通機制的本質差異

傳統模式和 Connect 模式「Python 怎麼跟引擎講話」是完全不同的機制,這是理解 Connect 的關鍵:

| | 傳統模式(Py4J) | Connect 模式(gRPC) |
|---|-----------------|----------------------|
| 溝通對象 | **同一台機器**上的 JVM | **可跨網路**的遠端 server |
| 傳什麼 | Python 直接呼叫 JVM 物件方法(RPC-to-JVM) | 序列化後的 **logical plan(protobuf)** |
| 綁定程度 | client 與 JVM 綁在同行程/同機 | client 與 server 鬆耦合、可異地 |
| 語言 | 主要 Python↔JVM | 語言中立(任何 gRPC client) |
| 結果傳回 | 透過 Py4J 物件參照 | **Arrow** 批次串流 |

> 💡 Py4J 是「同機兩個行程間的橋」;gRPC 是「網路上兩個服務間的協定」。這一步之差,
> 就是為什麼 Connect 能做到遠端、輕量、跨語言。
""")

nb.md("""
## 3.6 DataFrame 是惰性的 —— 這正是 Connect 能成立的前提

Connect 之所以可行,根本原因是 **DataFrame API 本來就是惰性(lazy)的**:你寫 `df.filter().select()`
時**什麼都沒算**,只是在累積一份「要做什麼」的描述(logical plan)。直到遇到 action(`show`、`count`、
`collect`、`toPandas`)才觸發執行。

- 傳統模式:action 觸發時,本機 JVM 引擎執行那份 plan。
- Connect 模式:action 觸發時,client 把累積的 plan 用 protobuf 序列化、gRPC 送到 server 執行。

所以「送 unresolved logical plan」不是什麼魔法——它就是把「本來就會被建出來的那份 plan」搬到別台機器解析執行而已。
""")

nb.code("""
# 驗證 DataFrame 的惰性:定義一長串 transformation 不會觸發任何運算(秒回),action 才會
import time
try:
    from pyspark.sql import functions as F
    t0 = time.perf_counter()
    lazy = (spark.range(0, 10_000_000)
            .filter("id % 2 = 0")
            .withColumn("x", F.col("id") * 3)
            .groupBy(F.col("id") % 5).count())          # 只是「描述」,還沒算
    t1 = time.perf_counter()
    print(f"建立 transformation(未執行)耗時:{(t1-t0)*1000:.2f} ms  ← 幾乎瞬間")
    lazy.count()                                          # action:這行才真的送 plan 去執行
    t2 = time.perf_counter()
    print(f"觸發 action 執行耗時:      {(t2-t1)*1000:.2f} ms  ← 這裡才做事")
    print("→ 在 Connect 下,就是這個「action 觸發」時把 plan 用 gRPC 送到 server")
except Exception as e:
    print("(本機無 Spark 亦可,觀念如上)", str(e).splitlines()[0][:120])
""")

nb.md("""
## 4. Databricks Connect / Databricks Free Edition

Spark Connect 不只是開源 Spark 的功能,它也是雲端平台「遠端連線」的底層:

- **Databricks Connect**(新版)**就是建構在 Spark Connect 協定之上**:你在本機 IDE / notebook 寫 PySpark,
  實際在 Databricks 叢集上跑。等於「輕量 client + 遠端強大 server」的商業化版本。
- **Databricks Free Edition**(免費版)讓你不用自建叢集就能練 Spark,背後同樣靠這種 client-server 連線。
- 概念一致:**你的程式碼在本機,運算在遠端**;connection string / 認證方式不同而已。

> 這對學習的意義:你在本課程學到的 DataFrame API,不論在本機 `local[*]`、開源 Connect server、
> 還是 Databricks,寫法都通用。**API 穩定、後端可換**,正是 Connect 帶來的價值。
""")

nb.divider("踩坑與面試點")

nb.md("""
## 5. 踩坑與最佳實務

> ⚠️ **`.remote()` 與 `.master()` 互斥。** 一個 session 要嘛連 Connect server(`.remote("sc://...")`),
> 要嘛本機/叢集 driver 模式(`.master("local[*]")` / `yarn` / `k8s`),**不能同時給**,否則會報錯。
> 也可用環境變數 `SPARK_REMOTE=sc://host:15002` 或 `pyspark --remote sc://...` 指定。

> ⚠️ **Connect session 沒有 `sparkContext`。** 想 `spark.sparkContext.setLogLevel(...)`、`parallelize(...)`、
> 用 RDD 的程式碼,在 Connect 下全部會壞。改用 DataFrame API;log 等級改在 server 端設定。

> ⚠️ **RDD / 低階 API 不支援。** `df.rdd`、`rdd.map/flatMap`、`mapPartitions(RDD 版)` 等在 Connect 不可用。
> 遷移時把這些改寫成 DataFrame 運算或 Pandas UDF(第 07 課)。

> ⚠️ **版本 / 套件對齊。** `--packages` 的 `spark-connect` 版本要對上 Spark 與 Scala(如 `_2.13:4.0.0`);
> client 與 server 主版本盡量相容。埠預設 15002,注意防火牆。

### 面試會問
- **Q:Spark Connect 是什麼、解決什麼問題?** A:client-server 架構,client 用 gRPC 送 unresolved logical plan、
  server 執行並用 Arrow 回傳結果;讓 client 輕量、多語言、與 server 版本解耦、崩潰隔離,適合 IDE/應用嵌入。
- **Q:傳統模式和 Connect 差在哪?** A:傳統 driver 把完整引擎塞進 app 行程(Py4J 同機溝通、和叢集綁死);
  Connect 把「組計畫的 client」和「執行的 server」拆開,協定是語言中立的 gRPC。
- **Q:Connect 有什麼限制?** A:不支援 `SparkContext` / RDD 等低階 API,只走 DataFrame / SQL;`remote()` 與 `master()` 互斥。
- **Q:Databricks Connect 和它的關係?** A:Databricks Connect(新版)就建構在 Spark Connect 協定之上。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:畫出兩種架構(觀念題)**

不看上面的圖,自己用文字畫出「傳統 driver 模式」與「Spark Connect 模式」的資料流,
標出:client 送什麼(unresolved logical plan)、用什麼協定(gRPC)、server 做什麼、結果怎麼回來(Arrow)。
再寫下「client 崩潰時,兩種模式各會發生什麼」。
""", starter="# 這題用 Markdown 作答:在下面的筆記區或新增 md cell 寫你的架構圖與說明\n")

nb.exercise("""
**練習 2:找出無法在 Connect 下執行的程式碼**

下面這段程式在傳統模式能跑,但搬到 Spark Connect 會壞。找出所有「不相容」的行並改寫成 Connect 相容版本:
```python
sc = spark.sparkContext
rdd = sc.parallelize([1, 2, 3, 4])
doubled = rdd.map(lambda x: x * 2).collect()
n = spark.range(100).rdd.getNumPartitions()
spark.sparkContext.setLogLevel("WARN")
```
(提示:parallelize/rdd/sparkContext 都不行;想想 DataFrame 等價寫法。)
""", starter="# 寫出哪幾行不相容、為什麼,以及 Connect 相容的改寫\n")

nb.exercise("""
**練習 3(需已安裝,選做):真的連一次**

若你本機有 Spark 4.x:依課文用 `start-connect-server.sh --packages ...` 啟動 server,
再用 `SparkSession.builder.remote("sc://localhost:15002").getOrCreate()` 連上,
跑 `spark.range(10).groupBy(spark.range(10).id % 3).count().show()`,並試 `spark.explain`。
觀察:同一段 DataFrame 程式碼,和本機 `local[*]` 模式的寫法有沒有任何差別?
""", starter="# [需已安裝] 先在終端機啟動 server,再在這裡 .remote(...) 連線\n")

nb.note("寫下:Connect 送的是什麼(unresolved logical plan)、用什麼協定(gRPC)、回傳格式(Arrow)、remote() 與 master() 互斥、哪些 API 不可用。")

nb.md("""
## 📋 本課小抄

| 項目 | 重點 |
|------|------|
| 是什麼 | client-server 架構;client 送 **unresolved logical plan**,server 執行 |
| 協定 | **gRPC + protobuf** 送計畫;**Arrow** 串流回結果 |
| 連線 | `SparkSession.builder.remote("sc://host:15002").getOrCreate()` |
| 啟動 server | `$SPARK_HOME/sbin/start-connect-server.sh --packages org.apache.spark:spark-connect_2.13:4.0.0` |
| 停止 server | `$SPARK_HOME/sbin/stop-connect-server.sh` |
| 好處 | 輕量 client、多語言、版本解耦、崩潰隔離、適合 IDE/嵌入 |
| 限制 | 無 `SparkContext`、不支援 RDD 低階 API;只走 DataFrame/SQL |
| 互斥 | `.remote()` 與 `.master()` **不能同時用** |
| 判斷是否 Connect | Connect session **沒有** `spark.sparkContext` |
| 雲端應用 | Databricks Connect / Free Edition 皆建構於 Spark Connect 之上 |
| 引入版本 | Spark 3.4 引入,4.0 成熟並成為推薦連線方式 |

## 📖 延伸閱讀
- Spark Connect Overview:https://spark.apache.org/docs/latest/spark-connect-overview.html
- Quickstart: Spark Connect:https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_connect.html
- Databricks Connect:https://docs.databricks.com/dev-tools/databricks-connect/
- 本階段完成 🎉。下一階段將進入效能調校(shuffle、AQE、data skew、join 策略、Spark UI 精讀)。
""")

nb.save("../notebooks/09_spark_connect.ipynb")
