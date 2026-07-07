from nbhelper import NB

nb = NB(title="第 27 課:讀原始碼、生態系與持續精進")

nb.md("""
# 第 27 課:讀原始碼、生態系與持續精進 🧭

恭喜你走到最後一課。到這裡,你已經會寫、會調、會排障 Spark。
但「精通」不是一個終點,而是一條**持續進行**的路。這一課不再教新語法,而是幫你規劃**後續路線**:

- 怎麼**讀 Spark 原始碼**(從 `explain()` 看到的節點反查程式碼)。
- 怎麼**跟上社群**(JIRA、release notes、SPIP、mailing list、Summit)。
- **認證**(Databricks)值不值得考、怎麼準備。
- **MLlib** —— 唯一能本機真的跑的部分,做一個完整的分類 Pipeline。
- 怎麼把 Spark **接進編排/現代資料堆疊**(Airflow、dbt)。
- **引擎選型**:Spark vs Flink vs DuckDB vs Trino vs Snowflake/BigQuery。
- 一份從「熟練」到「專家」的**路線圖**。

> ℹ️ 本課大部分是觀念、指令與比較表(標 `[不需執行]` 的 cell 是給你在真實環境跑的)。
> 只有 **MLlib 那一節是完整可本機執行**的,請務必動手跑。
""")

nb.md("""
## 學習目標
學完這一課,你能:
- 說出 Spark 原始碼的**模組結構**,並能從一個 `explain()` 節點反查到對應的 Scala 類別。
- 建立一套**持續追蹤新版本**的習慣(release notes / JIRA / SPIP / mailing list)。
- 判斷 Databricks 認證是否適合你,並知道準備方向。
- 用 `pyspark.ml` 的 **Transformer / Estimator / Pipeline** 抽象,做一個完整的分類流程(特徵工程 → 訓練 → 評估)。
- 說清楚 Spark 在 **Airflow / dbt / 現代資料堆疊**中的定位。
- 面對真實需求時,做出 **Spark vs Flink vs DuckDB vs Trino vs 雲倉**的技術選型判斷。
""")

nb.md("""
## 先修 / 前置
- 建議已完成第 00–26 課(尤其是 Catalyst 與執行計畫、`explain()`、Spark UI、調校)。
- MLlib 範例需要:`../data/users.csv`、`../data/transactions.csv`(本課程既有資料,不需下載)。
- 讀原始碼需要 Git、Scala 基礎與一個能開 Spark 專案的 IDE(IntelliJ IDEA 最順)。
""")

nb.divider("1. 讀原始碼入門:從 explain() 反查程式碼")

nb.md("""
## 1.1 為什麼要讀原始碼?

當你想搞懂「這個 optimizer rule 到底做了什麼」「為什麼我的 join 被改寫成這樣」「這個錯誤訊息從哪裡丟出來」,
**讀原始碼是唯一的權威答案**。文件會過時,原始碼不會騙你。而且 Spark 是**極高品質的分散式系統教材**,
Catalyst 的 rule-based/cost-based 優化器設計,本身就值得學。

好消息:你**不必**看懂整個專案。精通者的讀法是**目標導向**——從一個具體問題切進去,只讀相關的幾個檔案。

## 1.2 原始碼模組結構(記住這張地圖)

Repo:`https://github.com/apache/spark`。幾個最該認識的模組:

| 路徑 | 模組 | 裡面有什麼 |
|------|------|-----------|
| `core/` | Spark Core | RDD、排程(DAGScheduler、TaskScheduler)、shuffle、`SparkContext` |
| `sql/catalyst/` | **Catalyst** | 邏輯計畫、`Analyzer`、`Optimizer`、運算式、型別系統(**優化器的核心**) |
| `sql/core/` | Spark SQL 執行 | `SparkSession`、`Dataset`/`DataFrame`、物理計畫 `SparkPlan`、`SparkStrategies`、資料源 v2 |
| `sql/api/` | 共用 API | DataFrame / Column 的公開介面(Spark Connect 也共用) |
| `mllib/` | MLlib | Pipeline、Transformer/Estimator、演算法 |
| `streaming/` `connector/` | Structured Streaming / 連接器 | Kafka、檔案來源、state store |
| `python/pyspark/` | PySpark | Python 端門面(多數呼叫轉到 JVM) |

> 💡 心智模型:**SQL/DataFrame 的一生**就是
> `sql/catalyst`(分析 → 優化邏輯計畫)→ `sql/core`(轉物理計畫 → codegen → 執行)→ `core`(排程 → shuffle)。
""")

nb.md("""
## 1.3 最有效的切入點:從 `explain()` 反查

這是我最推薦的讀法。你在 notebook 看到的執行計畫節點,幾乎都能直接對應一個 Scala 類別:

| 你在 `explain()` 看到 | 對應原始碼(大致位置) |
|----------------------|----------------------|
| `Exchange hashpartitioning` | `sql/core` → `ShuffleExchangeExec` |
| `*(1) HashAggregate` | `sql/core` → `HashAggregateExec`(前面的 `*` 代表 whole-stage codegen) |
| `BroadcastHashJoin` | `sql/core` → `BroadcastHashJoinExec` + 策略 `SparkStrategies` |
| `SortMergeJoin` | `sql/core` → `SortMergeJoinExec` |
| `Filter` / `Project` | `sql/core` → `FilterExec` / `ProjectExec` |
| `Scan parquet` | `sql/core` → `FileSourceScanExec` + datasource v2 |
| 邏輯計畫裡的 `Aggregate`/`Join`/`Filter` | `sql/catalyst` → `plans/logical/*.scala` |

**練習方法**:對一個查詢 `df.explain(True)`(印出 parsed / analyzed / optimized / physical 四階段),
挑一個節點名字,去 GitHub repo 搜尋 `類別名Exec`,看它的 `doExecute()` / `doConsume()` 做了什麼。
""")

nb.md("""
## 1.4 Catalyst 的四個關鍵類別

想讀優化器,先認得這四位主角(都在 `sql/catalyst`,少數在 `sql/core`):

- **`Analyzer`**(`catalyst/analysis/Analyzer.scala`):把 parser 產出的「未解析」計畫,綁定資料表、欄位、函式、型別。
  一堆 `ResolveXxx` rule 都在這。ANSI 型別檢查也在分析期發生。
- **`Optimizer`**(`catalyst/optimizer/Optimizer.scala`):rule-based 邏輯優化。想看某條規則(如
  `PushDownPredicates`、`ColumnPruning`、`ConstantFolding`、`ReorderJoin`)就從這裡的 `batches` 清單找。
- **`SparkStrategies`**(`sql/core/.../execution/SparkStrategies.scala`):把**邏輯**計畫轉成**物理**計畫的策略,
  例如決定用 `BroadcastHashJoin` 還是 `SortMergeJoin`。
- **`SparkPlan`**(`sql/core/.../execution/SparkPlan.scala`):所有物理節點的基底,`doExecute()` 回傳 `RDD[InternalRow]`。

> 💡 讀規則的訣竅:每條 `Rule[LogicalPlan]` 都是 `def apply(plan): plan`,用 `transform`/`transformUp` 做樹的模式比對改寫。
> 讀懂一條(建議從 `ColumnPruning` 或 `ConstantFolding` 這種短的入門),其他都是同樣套路。
""")

nb.md("""
## 1.5 本機 build / debug(給想深入的人)

```bash
# 1) 取得原始碼
git clone https://github.com/apache/spark.git
cd spark

# 2) 用 Maven 或 SBT 編譯(第一次很久,會下載一堆依賴)
./build/mvn -DskipTests clean package          # Maven
# 或
./build/sbt compile                            # SBT

# 3) 跑單一測試(讀某功能時,對應的測試就是最好的「可執行文件」)
./build/sbt "sql/testOnly *ColumnPruningSuite"

# 4) 開一個能互動的 Scala shell,邊試邊看計畫
./bin/spark-shell
```

**debug 的高效方法**:
- 用 **IntelliJ IDEA** 匯入(它認得 Maven/SBT),在 `Optimizer` 某條 rule 的 `apply` 設中斷點,跑對應的 `*Suite` 測試。
- 想看某查詢最後長怎樣:`df.queryExecution.optimizedPlan` / `.executedPlan`(Scala 端)或 PySpark 的 `df.explain(True)`。
- **從測試讀起**:`XxxSuite.scala` 通常有最小可重現的範例,比從 `main` 硬啃好懂十倍。

> ⚠️ 別想「從頭讀到尾」。連 committer 都不會這樣。永遠帶著一個**具體問題**進去。
""")

nb.divider("2. 追蹤社群:怎麼持續跟上版本")

nb.md("""
## 2.1 官方訊息來源(由重到輕)

| 來源 | 網址 / 位置 | 用途 |
|------|------------|------|
| **Release Notes** | `spark.apache.org` → Documentation → Release Notes | 每個版本**新特性/行為變更/棄用**的權威清單,升級前必讀 |
| **JIRA** | `issues.apache.org/jira`(專案 `SPARK`) | 每個 bug/feature 的追蹤;錯誤訊息常能直接搜到對應 ticket |
| **SPIP** | JIRA 標籤 `SPIP` + wiki | Spark Project Improvement Proposal:重大功能的設計提案(如 Spark Connect、ANSI mode) |
| **Mailing list** | `dev@spark.apache.org`、`user@spark.apache.org` | dev 談設計與投票;user 問使用問題(先搜 archive) |
| **GitHub PR** | `github.com/apache/spark/pulls` | 看某功能怎麼被實作、review 討論 |
| **Data + AI Summit** | Databricks 每年大會(有錄影) | 新方向、最佳實務、真實案例 |

> 截至 2026 年,**Spark 4.2 preview** 已經釋出。養成習慣:新版一出,先掃過 release notes 的
> 「Behavior Changes」與「Deprecations」兩節——那才是會讓你**升級後炸掉**的地方。
""")

nb.md("""
## 2.2 怎麼「讀」release notes 抓新特性(方法論)

拿到一份 release notes,依這個順序看:

1. **Highlights / Major features**:這版的主打(如 4.0 的 ANSI 預設開啟、VARIANT、Spark Connect GA、String Collation)。
2. **Behavior Changes**:預設值、語意改變的地方——**這是升級風險的來源**。例如 4.0 把 ANSI mode 預設打開,
   原本靜默回傳 `null` 的溢位/型別錯誤,現在會直接丟例外。
3. **Deprecations / Removals**:被移除的 API(如舊的 `SparkContext` 慣用法、Java 8 支援),提早改。
4. **對照 JIRA 編號**:每條變更通常掛一個 `SPARK-xxxxx`,想知道「為什麼這樣改」就點進去看討論。

> 💡 實務流程:升級前,在**非正式環境**用新版跑一次現有 pipeline 的迴歸測試,對照 Behavior Changes 逐條確認。

## 2.3 建立你的「跟上版本」節奏
- **每季**:掃一次最新 release notes 的 highlights,把想試的新特性記進待辦。
- **遇錯先搜 JIRA**:把錯誤訊息關鍵字丟進 JIRA/Google,常常直接命中已知 issue 與 workaround。
- **追 1–2 位 committer / SPIP**:挑你在意的方向(串流、Connect、效能),長期跟。
- **看一場 Summit keynote/技術場**:一年一次,快速對齊社群方向。
""")

nb.divider("3. 認證(可選):Databricks Data Engineer")

nb.md("""
## 3.1 要不要考?

認證**不是精通的證明**,但有兩個實際用途:(1) 求職/接案時的信號;(2) 逼你系統性複習一次知識盲點。
如果你已完成本課程並實作過專案,考證主要是「補齊 Databricks 平台特定知識 + 熟悉題型」。

| 認證 | 定位 | 大致範圍 |
|------|------|---------|
| **Databricks Certified Associate Developer for Apache Spark** | 入門/中階,考 **Spark API 本身** | DataFrame API、transformation/action、Spark 架構、Spark SQL、UDF、基本調校 |
| **Databricks Certified Data Engineer Associate** | 資料工程入門 | Lakehouse、Delta Lake、ETL、Databricks 平台(Jobs、DLT/Declarative Pipelines)、基本治理 |
| **Databricks Certified Data Engineer Professional** | 進階資料工程 | 進階 Delta/效能調校、資料建模、串流、監控、CI/CD、安全治理 |

## 3.2 準備方向(簡述)
- **Associate Developer(Spark)**:本課程第 04–19 課基本覆蓋。重點練 DataFrame API 細節與「哪個操作會 shuffle」。
- **Data Engineer Associate/Professional**:偏 **Databricks 平台**(Delta Lake、Unity Catalog、Jobs、Declarative Pipelines),
  需要實際玩過 Databricks(有 Community/Free Edition 可練)。
- 官方提供**考試大綱(exam guide)+ 練習題**,務必以官網最新版為準(認證版本會隨 Spark/平台更新)。

> ⚠️ 認證版本會綁 Spark 版本(如以 Spark 3.x 或 4.x API 出題)。報名前確認**當前考的是哪個版本**。
""")

nb.divider("4. MLlib 實戰(這一節請動手跑)")

nb.md("""
## 4.1 核心抽象:Transformer / Estimator / Pipeline

`pyspark.ml`(DataFrame-based,**新 API**;舊的 RDD-based `pyspark.mllib` 已維護模式,別再用)圍繞三個抽象:

- **Transformer**:有 `.transform(df)`,把 DataFrame 轉成另一個 DataFrame(**不需學習**)。
  例:`VectorAssembler`、`StandardScaler`(fit 後的 model)、以及**訓練好的模型**(拿來預測)。
- **Estimator**:有 `.fit(df)`,吃資料**學出**一個 Transformer(model)。
  例:`StringIndexer`(要看資料才知道有哪些類別)、`StandardScaler`、`LogisticRegression`。
- **Pipeline**:把多個 stage(Transformer/Estimator)串成一條;`Pipeline` 本身是 Estimator,
  `.fit()` 後得到 `PipelineModel`(一個 Transformer)。

> 💡 為什麼要 Pipeline?因為**特徵工程的每一步都必須用「訓練集學到的參數」套到測試集**。
> 手動做很容易 data leakage(用到測試集資訊);Pipeline 幫你保證 fit/transform 的邊界正確。
""")

nb.md("""
## 4.2 常見特徵工程元件

| 元件 | 型別 | 做什麼 |
|------|------|--------|
| `StringIndexer` | Estimator | 類別字串 → 數字索引(依出現頻率) |
| `OneHotEncoder` | Estimator | 索引 → one-hot 稀疏向量(避免模型誤把索引當有序) |
| `VectorAssembler` | Transformer | 把多個欄位**組成一個 `features` 向量**(MLlib 模型只吃向量欄) |
| `StandardScaler` | Estimator | 標準化(減均值、除標準差),對距離/梯度類模型很重要 |
| `Bucketizer` / `QuantileDiscretizer` | Transformer/Estimator | 連續值分箱 |

我們接下來的任務:**用使用者屬性 + 消費行為,預測他是不是付費用戶(pro/enterprise)**——一個二元分類。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("SparkNotes-第27課")
    .master("local[*]")                            # 單機模擬;MLlib 本機小資料完全跑得動
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.code("""
# --- 準備資料:把「使用者屬性」和「消費行為」組成一張訓練表 ---
users = spark.read.option("header", True).option("inferSchema", True).csv("../data/users.csv")
txn   = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")

# 每個 user 的消費行為特徵:交易筆數、總金額、平均金額、平均件數
behavior = (txn.groupBy("user_id")
              .agg(F.count("*").alias("txn_count"),
                   F.sum("amount").alias("total_spend"),
                   F.avg("amount").alias("avg_amount"),
                   F.avg("quantity").alias("avg_qty")))

# left join:沒有任何交易的 user 也保留,行為特徵補 0
data = (users.join(behavior, "user_id", "left")
             .fillna(0, subset=["txn_count", "total_spend", "avg_amount", "avg_qty"])
             # 標籤:pro / enterprise 算「付費」(1),free 算 0
             .withColumn("label", F.when(F.col("tier").isin("pro", "enterprise"), 1.0).otherwise(0.0)))

data.select("user_id", "country", "age", "txn_count", "total_spend", "avg_amount", "tier", "label").show(5)
print("總筆數:", data.count())
data.groupBy("label").count().show()   # 看類別是否不平衡
""")

nb.md("""
## 4.3 組裝 Pipeline

我們的 Pipeline 有這些 stage:

1. `StringIndexer`:`country`(字串)→ `country_idx`。
2. `OneHotEncoder`:`country_idx` → `country_vec`(避免模型把索引當有序數值)。
3. `VectorAssembler`:把數值特徵組成 `num_features`。
4. `StandardScaler`:把 `num_features` 標準化成 `num_scaled`。
5. `VectorAssembler`:把 `num_scaled` + `country_vec` 併成最終的 `features`。
6. `LogisticRegression`:分類器。

注意:**先切 train/test,再 `pipeline.fit(train)`**——所有 Estimator(indexer/scaler/模型)都只從訓練集學參數。
""")

nb.code("""
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression

# 先分割資料(seed 固定以便重現)
train, test = data.randomSplit([0.8, 0.2], seed=42)
print("train:", train.count(), " test:", test.count())

num_cols = ["age", "txn_count", "total_spend", "avg_amount", "avg_qty"]

indexer = StringIndexer(inputCol="country", outputCol="country_idx", handleInvalid="keep")
encoder = OneHotEncoder(inputCol="country_idx", outputCol="country_vec")
num_asm = VectorAssembler(inputCols=num_cols, outputCol="num_features")
scaler  = StandardScaler(inputCol="num_features", outputCol="num_scaled", withMean=True, withStd=True)
feat_asm = VectorAssembler(inputCols=["num_scaled", "country_vec"], outputCol="features")
lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=50)

pipeline = Pipeline(stages=[indexer, encoder, num_asm, scaler, feat_asm, lr])
print("Pipeline stages:", [type(s).__name__ for s in pipeline.getStages()])
""")

nb.code("""
# --- 訓練:fit 只吃 train ---
model = pipeline.fit(train)          # 回傳 PipelineModel(一個 Transformer)

# --- 預測:transform 套到 test ---
pred = model.transform(test)
pred.select("user_id", "country", "label", "probability", "prediction").show(8, truncate=False)
""")

nb.code("""
# --- 評估 ---
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)
acc = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy").evaluate(pred)
f1  = MulticlassClassificationEvaluator(labelCol="label", metricName="f1").evaluate(pred)
print(f"AUC:      {auc:.4f}")
print(f"Accuracy: {acc:.4f}")
print(f"F1:       {f1:.4f}")

# 看混淆矩陣(付費 vs 免費本來就不平衡,accuracy 會虛高,AUC/F1 更誠實)
pred.groupBy("label", "prediction").count().orderBy("label", "prediction").show()
""")

nb.code("""
# --- 解讀模型:看邏輯回歸係數(哪些特徵對「付費」影響大) ---
lr_model = model.stages[-1]          # Pipeline 最後一個 stage 是訓練好的 LR
print("截距 intercept:", round(lr_model.intercept, 4))
print("係數 coefficients(對應標準化後的數值特徵 + one-hot 國家):")
for name, coef in zip(num_cols, lr_model.coefficients[:len(num_cols)]):
    print(f"  {name:12s}: {coef:+.4f}")
# 提示:係數是針對「標準化後」的特徵,可直接比較大小;正值=提高付費機率
""")

nb.md("""
## 4.4 和單機 sklearn 的差異(什麼時候該用 Spark ML?)

| 面向 | sklearn(單機) | Spark ML(分散式) |
|------|----------------|-------------------|
| 資料規模 | 記憶體裝得下(GB 級) | **超過單機記憶體**(TB 級)、資料已在 Spark/湖倉裡 |
| API 風格 | `fit`/`transform`(Pipeline 概念相近,好上手) | 幾乎一樣,但要先 `VectorAssembler` 組向量欄 |
| 演算法廣度 | **非常廣、深**(最新研究、GBDT 生態豐富) | 較窄,聚焦**能分散式化**的演算法 |
| 訓練成本 | 小資料**快、零通訊開銷** | 有 shuffle/通訊開銷;**小資料反而比 sklearn 慢** |
| 部署 | 單機/服務化 | 天然接 Spark 批次/串流打分(對整張表 `transform`) |

**選擇原則**:
- 資料**裝得進單機記憶體** → 用 **sklearn / XGBoost / LightGBM**,簡單又快。
- 資料**大到要分散式**,或特徵工程/打分要直接在湖倉大表上做 → 用 **Spark ML**。
- 想要 sklearn 的演算法又要 Spark 的規模?看 **分散式訓練框架**(如在 Spark 上跑 XGBoost、
  或用 `pandas UDF` + Ray/Horovod)——這是進階題。

> ⚠️ 常見誤用:資料只有幾十 MB 卻硬用 Spark ML,結果又慢又複雜。**先問資料多大**,再決定工具。
""")

nb.divider("5. 編排整合:Spark 在現代資料堆疊裡的位置")

nb.md("""
## 5.1 Spark 的定位

Spark 是**運算引擎(compute)**,不是排程器、不是儲存、不是建模層。真實 pipeline 裡它通常被這樣包起來:

```
  排程/觸發        轉換/建模              運算引擎          儲存(湖倉)
  Airflow    →    dbt / 自寫 job    →    Spark      →   Delta / Iceberg on S3/GCS
  (何時跑)        (SQL 模型與相依)      (真的算)        (資料落在哪)
```

Spark 負責「**把資料算出來**」;誰來**觸發**它、誰來**管相依與版本**,交給編排/建模工具。
""")

nb.md("""
## 5.2 Airflow 整合(觸發 Spark job)

Airflow 是最常見的排程器。兩種常見接法:

- **`SparkSubmitOperator`**:Airflow 直接 `spark-submit` 你的 job(適合 Airflow 與 Spark 同一叢集/有 gateway)。
- **透過 API 觸發**:呼叫 Databricks Jobs API / Livy / K8s SparkApplication,Airflow 只負責「按下按鈕 + 等結果」
  (更常見於雲端,職責更乾淨)。
""")

nb.code("""
# [不需執行] Airflow DAG 片段:用 SparkSubmitOperator 觸發一支 PySpark job
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import datetime as dt

with DAG(
    dag_id="daily_txn_etl",
    schedule="0 3 * * *",              # 每天 03:00
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
) as dag:
    etl = SparkSubmitOperator(
        task_id="run_txn_etl",
        application="/jobs/txn_etl.py",     # 你的 PySpark 腳本
        conn_id="spark_default",
        conf={
            "spark.sql.shuffle.partitions": "200",
            "spark.sql.adaptive.enabled": "true",
        },
        application_args=["--date", "{{ ds }}"],   # 把 Airflow 的執行日期傳進 job
    )
""")

nb.md("""
## 5.3 dbt 整合(用 SQL 把 Spark 模型化)

dbt(data build tool)讓你**用 SQL + Jinja 管理轉換邏輯**,自動處理模型相依、測試、文件。
透過 **`dbt-spark` adapter**,dbt 的每個 model 就是一條 Spark SQL,由 Spark(或 Databricks SQL Warehouse)執行。

- 定位:dbt 管**「轉換的相依關係、版本、測試」**;Spark 是底層**執行引擎**。
- 適合把大量 **SQL 轉換**組織成可維護、可測試的 DAG(取代一堆散落的 `spark.sql(...)`)。
""")

nb.code("""
# [不需執行] dbt profiles.yml:用 dbt-spark 連到 Spark / Databricks
# ~/.dbt/profiles.yml
my_project:
  target: dev
  outputs:
    dev:
      type: spark
      method: thrift           # 或 http(連 Databricks SQL Warehouse)
      host: localhost
      port: 10000
      schema: analytics
      threads: 4
""")

nb.code("""
-- [不需執行] dbt model:models/txn_daily.sql
-- dbt 會把它編譯成一張表/視圖,相依 {{ ref(...) }} 自動排序
{{ config(materialized='table', file_format='delta') }}

select
    date(ts)            as day,
    category,
    count(*)            as txn_count,
    sum(amount)         as revenue
from {{ ref('stg_transactions') }}      -- 相依另一個 dbt model,dbt 自動排先後
group by 1, 2
""")

nb.md("""
## 5.4 現代資料堆疊(modern data stack)裡 Spark 在哪?

- **攝取(ingestion)**:Fivetran / Airbyte / Kafka → 落到湖倉。
- **儲存(storage)**:物件儲存 + **開放表格式**(Delta / Iceberg / Hudi)= Lakehouse。
- **運算/轉換(transform)**:**Spark**(重量級批次/串流/ML)、dbt(SQL 建模)、有時 DuckDB/Trino(輕量查詢)。
- **編排(orchestration)**:Airflow / Dagster / Prefect。
- **服務/BI**:Trino / Snowflake / BigQuery / BI 工具。

> 一句話定位:**Spark 是 Lakehouse 上最通用的重量級運算引擎**——批次、串流、ML 一把抓;
> 但它不是唯一選擇,輕量互動查詢往往有更省事的工具(下一節)。
""")

nb.divider("6. 引擎選型:Spark vs Flink vs DuckDB vs Trino vs 雲倉")

nb.md("""
## 6.1 比較表

| 引擎 | 定位 | 執行模型 | 最適場景 | 弱項 |
|------|------|---------|---------|------|
| **Spark** | 通用分散式運算 | 批次 + micro-batch 串流 | 大規模 ETL、批次、ML、湖倉轉換 | 低延遲串流、單機小資料太重 |
| **Flink** | **串流原生**引擎 | **真・逐事件(event-at-a-time)** | 低延遲串流、複雜事件處理、精確 event-time + 狀態 | 批次生態不如 Spark 成熟、學習曲線陡 |
| **DuckDB** | **單機/嵌入式**分析 | 單機、向量化、in-process | 筆電上分析 GB 級資料、快速探索、嵌入應用 | 不分散式,超過單機就不行 |
| **Trino / Presto** | **互動式查詢引擎** | MPP、query-only(不落地 ETL) | 跨多資料源的**互動式 SQL**、BI、ad-hoc | 不是做重 ETL/寫入的工具、無自己的儲存 |
| **Snowflake / BigQuery** | 雲端資料倉儲(SaaS) | 託管 MPP,存算分離 | 免運維的 SQL 分析、BI、彈性擴縮 | 廠商綁定、成本需控管、非開放引擎 |

## 6.2 Spark vs Flink 的關鍵差異(最常被問)
- **Spark Structured Streaming = micro-batch**(4.x 也有 continuous / low-latency 模式,但生態核心是 micro-batch):
  把串流切成很多小批次,延遲通常**百毫秒~秒級**。
- **Flink = 真串流(event-at-a-time)**:每個事件來就處理,延遲可到**毫秒級**,event-time 與狀態管理更原生。
- 選擇:**要求極低延遲、複雜 event-time/CEP → Flink**;**批次為主、順便做串流、想一套引擎搞定 → Spark**。
""")

nb.md("""
## 6.3 選型建議(什麼場景用哪個)

- 資料**裝得進一台機器**(幾 GB~幾十 GB),要快速分析/探索 → **DuckDB**(甚至 pandas/Polars),別開 Spark。
- **大規模批次 ETL / ML / 湖倉轉換** → **Spark**。
- **毫秒級串流、複雜事件處理** → **Flink**。
- **跨多來源的互動式 SQL / BI 查詢**(不做重 ETL)→ **Trino/Presto**。
- **不想自己維運、要 SQL 分析與彈性擴縮** → **Snowflake / BigQuery**(用錢換省事)。
- 真實團隊常**混用**:Spark 做重 ETL 落 Iceberg,Trino 做互動查詢,DuckDB 做本機探索——**沒有一招打天下**。

> 💡 選型心法:先問三件事——**資料多大?延遲要求?團隊要不要維運?** 答案自然浮現。
> 「精通 Spark」的下一步,是知道**什麼時候不該用 Spark**。
""")

nb.divider("7. 持續精進路線圖:從熟練到專家")

nb.md("""
## 7.1 後續學習與實戰清單

你已經「會用」Spark,以下是通往「專家」的具體行動(挑幾個持續做,別只是讀):

1. **讀原始碼**:每次遇到不懂的計畫節點/行為,就去 `sql/catalyst`、`sql/core` 找對應類別,讀懂它。
   目標:能從 `explain()` 反查到 Scala 實作。
2. **貢獻社群**:從 JIRA 上標 `starter` / `good first issue` 的小 ticket 開始,修文件、補測試、修小 bug。
   一個被 merge 的 PR,勝過十篇部落格。
3. **寫 benchmark**:針對你關心的問題(broadcast vs SMJ、AQE 開關、不同 partition 數)寫可重現的量測,
   用**數據**支撐你的調校直覺,而不是憑感覺。
4. **調校真實 workload**:找一個**真的慢**的 job,用 Spark UI 找瓶頸(skew?spill?小檔?),
   實際改進並記錄「改了什麼、快了多少」。這是最值錢的能力。
5. **深入一種 Lakehouse 格式**:選 **Delta** 或 **Iceberg**,讀它的協議(transaction log / metadata、
   compaction、time travel、schema evolution),理解「表格式」到底解決什麼問題。
6. **擴散到生態**:把本課的 Airflow/dbt/Flink/Trino 各動手做一個小專案,建立**選型判斷力**。
7. **教別人 / 寫下來**:能把 shuffle、Catalyst、AQE 講清楚給新人,才是真的懂。

## 7.2 給自己的節奏建議
- 每個月挑**一個**主題深挖(讀原始碼 or benchmark or 一種格式),而不是什麼都碰一點。
- 保留一個**真實 workload** 當練功場,持續調它。
- 把學到的寫成筆記/文章——輸出會逼你補上理解的漏洞。

> 💡 別追求「學完」——生態一直在動。追求的是**每個月都比上個月更懂一點**的複利。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:改成多分類(預測 tier)**

把 4.3 的二元分類改成**三分類**:直接預測 `tier`(free / pro / enterprise)。
提示:
- 用 `StringIndexer` 把 `tier` 轉成 `label`(不要用 when/otherwise 手做二元)。
- `LogisticRegression` 天生支援多分類(softmax),不用改分類器。
- 評估改用 `MulticlassClassificationEvaluator` 的 `f1` / `accuracy`,並看每一類的表現。

思考:類別很不平衡(enterprise 只有幾百人),accuracy 為何會騙人?該看什麼指標?
""", starter="""from pyspark.ml.feature import StringIndexer
# label_indexer = StringIndexer(inputCol="tier", outputCol="label", handleInvalid="keep")
# 重新組 pipeline(把 label_indexer 放進 stages),fit / evaluate
""")

nb.exercise("""
**練習 2:從 explain() 反查原始碼**

對本課 MLlib 資料的 join 寫個查詢:
`users.join(behavior, "user_id").groupBy("country").count()`,呼叫 `.explain(True)`。
挑出計畫裡的**一個物理節點**(例如 `HashAggregate` 或 `Exchange` 或某種 `Join`),
去 `github.com/apache/spark` 搜尋對應的 `XxxExec` 類別,寫下它在哪個模組、`doExecute()` 大概做什麼。
""", starter="""# q = users.join(behavior, "user_id").groupBy("country").count()
# q.explain(True)
# 然後上 GitHub 搜對應的 *Exec 類別
""")

nb.note("把你的「後續精進路線」寫下來:接下來 3 個月,你要深挖哪一個主題?找哪個真實 workload 來調?為什麼選它?")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 原始碼模組 | `core`(排程/shuffle)、`sql/catalyst`(Analyzer/Optimizer)、`sql/core`(SparkPlan/SparkStrategies) |
| 讀碼切入 | 從 `explain()` 節點反查 `XxxExec`;從 `*Suite` 測試讀起;帶著具體問題進去 |
| Catalyst 主角 | `Analyzer` / `Optimizer` / `SparkStrategies` / `SparkPlan` |
| 追版本 | Release Notes(先看 Behavior Changes/Deprecations)→ JIRA → SPIP → mailing list;Spark 4.2 preview 已出 |
| 認證 | Databricks Associate Developer(考 Spark API)/ Data Engineer Associate·Professional(考平台) |
| MLlib 三抽象 | Transformer(`transform`)/ Estimator(`fit`)/ Pipeline(串起來,保證 fit/transform 邊界) |
| 特徵工程 | `StringIndexer`→`OneHotEncoder`→`VectorAssembler`→`StandardScaler`→模型 |
| 何時用 Spark ML | 資料超過單機記憶體、要在湖倉大表打分;小資料用 sklearn 更快 |
| 編排 | Airflow(觸發/`SparkSubmitOperator`)、dbt-spark(SQL 模型化);Spark 是運算引擎 |
| 選型 | 小資料→DuckDB;大批次/ML→Spark;毫秒串流→Flink;互動查詢→Trino;免維運 SQL→雲倉 |
| 精進 | 讀原始碼、貢獻 PR、寫 benchmark、調真實 workload、深入一種湖倉格式 |

## 📖 延伸閱讀
- Spark 原始碼:https://github.com/apache/spark
- Spark 文件與 Release Notes:https://spark.apache.org/docs/latest/
- JIRA(SPARK 專案):https://issues.apache.org/jira/projects/SPARK
- MLlib 指南:https://spark.apache.org/docs/latest/ml-guide.html
- dbt-spark:https://docs.getdbt.com/docs/core/connect-data-platform/spark-setup
- Apache Flink / DuckDB / Trino 官網,建立橫向比較的第一手認識。
""")

nb.md("""
## 🎓 課程總結:恭喜你完成整個 Spark 精通之路!

你從第 00 課的「裝 Java、跑第一個 SparkSession」,一路走到這裡。回顧這六個階段:

- **階段 1(00–03)基礎與心智模型**:分散式運算的本質、partition、shuffle、Driver/Executor 架構、資料格式。
- **階段 2(04–09)DataFrame 與 SQL**:transformation/action、join 策略、window、UDF、巢狀/半結構化資料。
- **階段 3(10–15)執行原理與調校**:Catalyst、執行計畫、AQE、Spark UI 排障、data skew、記憶體與 shuffle 調校。
- **階段 4(16–20)儲存與湖倉**:Parquet 深入、partitioning、Delta/Iceberg、小檔問題、pushdown。
- **階段 5(21–26)串流與部署**:Structured Streaming、state、Kafka、Spark Connect、K8s/YARN、生產化。
- **階段 6(27)深度與生態**:讀原始碼、追社群、MLlib、編排整合、引擎選型、持續精進。

你現在具備的不只是「會寫 Spark」,而是**能看 UI 找瓶頸、能讀計畫理解為什麼、能判斷什麼時候該用(或不用)Spark**。

> 🚀 但真正的精通來自**持續實作**。挑一個真實 workload、挑一個你好奇的原始碼角落、挑一個想貢獻的社群 issue——
> **今天就開始下一步。** 這條路沒有終點,而這正是它有趣的地方。祝你玩得開心,一路精進!
""")

nb.save("../notebooks/27_source_code_and_ecosystem.ipynb")
