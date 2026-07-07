from nbhelper import NB

nb = NB(title="第 20 課:Lakehouse — Delta Lake 與 Apache Iceberg")

nb.md("""
# 第 20 課:Lakehouse — Delta Lake 與 Apache Iceberg 🏞️

你已經知道分析要落地成 **Parquet**(第 01 課)。但「一堆 Parquet 檔放在 S3/HDFS 的資料夾裡」
——也就是傳統的 **data lake**——用久了會踩到一連串痛點:沒有交易、不能安全並行寫、
覆蓋就回不去、schema 一改就爆、小檔越積越多。

**Lakehouse 表格式(Delta Lake / Apache Iceberg)** 的核心點子只有一句:
**在那些 Parquet 檔之上,再加一層「交易日誌 / metadata」,讓一坨檔案表現得像一張真正的資料庫表。**
於是你同時擁有 data lake 的便宜與開放,以及 data warehouse 的 ACID 與可靠。
""")

nb.md("""
## 學習目標
- 說得出裸 Parquet data lake 的四大痛點,以及 lakehouse 如何用「交易日誌」解決。
- 理解兩者共通的核心能力:ACID、time travel、schema evolution、compaction/OPTIMIZE、MERGE/UPSERT、VACUUM。
- 會設定 **Delta Lake** 的 SparkSession,並操作 write/read、time travel、MERGE、schema evolution、OPTIMIZE、VACUUM。
- 會設定 **Apache Iceberg**,用 SQL 做 create/insert、time travel、snapshot、schema/partition evolution、compaction。
- 能做 **Delta vs Iceberg 選型**,說得出生態、引擎中立性、partition evolution 的差異。
""")

nb.md("""
## 先修 / 前置
- 建議先讀:第 01 課(Parquet / columnar)、第 03 課(DataFrame)、第 12 課(join / MERGE 觀念)。
- 資料檔:`../data/transactions.csv`(`txn_id,user_id,ts,category,amount,quantity`,約 20 萬列)。
- 環境:**裸 Parquet 痛點示範可直接在本機跑**;Delta / Iceberg 需要額外套件與 config(下方標註)。

> ℹ️ 本課混合了「可跑」與「需安裝套件」兩類 cell:
> - 標 **[需安裝 delta-spark 套件]** / **[需 iceberg runtime]** 的 cell,要先裝套件、用對應 config 重建
>   SparkSession 才能跑;沒裝的人請把它當**觀念 + 可直接複用的程式碼**閱讀。
> - 其餘(裸 Parquet 段)用標準 SparkSession 就能跑,先讓你親手體會「缺 ACID」的痛。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# 標準 SparkSession —— 裸 Parquet 痛點示範用這個就夠(不需任何額外套件)
spark = (
    SparkSession.builder
    .appName("SparkNotes-第20課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、為什麼需要 Lakehouse")

nb.md("""
## 1. 傳統 data lake(裸 Parquet)的四大痛點

想像 `s3://bucket/txn/` 底下就是一堆 `part-0000.parquet`。你會遇到:

1. **沒有 ACID 交易**:一個寫入任務寫到一半掛了 → 資料夾裡留下**半成品檔案**,讀取的人讀到殘缺資料。
   沒有「全有或全無」的保證。
2. **無法安全並行寫**:兩個 job 同時寫同一個目錄,互相覆蓋、產生垃圾檔,沒有衝突偵測。
3. **沒有 time travel**:`overwrite` 就是**就地覆蓋**,舊資料直接消失;想「查昨天的版本」或「回滾誤刪」做不到。
4. **schema 演進很痛**:多一欄、改型別,舊檔和新檔 schema 不一致,讀取行為難以預期;沒有統一的 schema 管理。

外加一個維運痛:**小檔問題**(第 15 課)——串流或頻繁寫入產生海量小檔,沒有機制自動合併。

## 2. Lakehouse 怎麼解:加一層交易日誌

```
傳統 data lake                     Lakehouse(Delta / Iceberg)
┌───────────────────┐             ┌──────────────────────────────────┐
│ part-0000.parquet │             │  交易日誌 / metadata layer          │
│ part-0001.parquet │             │  Delta: _delta_log/*.json (+checkpoint)
│ part-0002.parquet │   ──加上──▶ │  Iceberg: metadata.json + manifest │
│ ...(就一堆檔案)   │             ├──────────────────────────────────┤
└───────────────────┘             │  資料檔:一樣是 part-*.parquet      │
                                   └──────────────────────────────────┘
```

這層日誌記錄「**哪些檔案屬於哪個版本的表**」以及每次 commit 的動作(新增/刪除哪些檔、schema、統計)。
於是:
- **ACID**:寫入先產生檔案,最後**原子地**追加一筆 commit;沒 commit 成功的檔案不算數(讀者看不到半成品)。
- **Time travel**:每個版本對應日誌裡的一個 commit,要查舊版本就讀「那個 commit 當時指向的檔案集合」。
- **並行寫**:用**樂觀併發控制(optimistic concurrency)**——commit 時檢查有沒有衝突,有就 retry。
- **schema evolution**:schema 存在日誌裡,受控地演進。
""")

nb.divider("二、可跑的痛點示範(裸 Parquet)")

nb.md("""
## 3. 親手感受「缺 ACID」

下面用 `transactions.csv` 寫成裸 Parquet,然後示範:`overwrite` 就地覆蓋、回不到舊版本、沒有 upsert。
這幾個 cell **不需要任何額外套件**,先跑一遍體會痛,再看 Delta/Iceberg 怎麼把痛拿掉。
""")

nb.code("""
import shutil
BASE = "/tmp/spark_notes_20"
shutil.rmtree(BASE, ignore_errors=True)
PARQUET_PATH = BASE + "/txn_parquet"

txn = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("../data/transactions.csv")
)
print("原始交易筆數:", txn.count())
txn.printSchema()

# 第一版:全量寫出
txn.write.mode("overwrite").parquet(PARQUET_PATH)
print("v1 寫出完成,筆數:", spark.read.parquet(PARQUET_PATH).count())
""")

nb.code("""
# 痛點示範:overwrite 是「就地覆蓋」—— 舊資料直接消失,回不去
# 假設我們只想「更新」電子產品類別的資料,卻不小心用 overwrite 寫了一個過濾後的子集
only_electronics = txn.filter(F.col("category") == "electronics")
only_electronics.write.mode("overwrite").parquet(PARQUET_PATH)

after = spark.read.parquet(PARQUET_PATH)
print("覆蓋後筆數:", after.count(), "  ← 其他類別的資料全沒了,且【無法】time travel 回去")
after.groupBy("category").count().show()
""")

nb.md("""
剛剛發生了什麼?一個 `overwrite` 就把整張表變成只剩 electronics,**其餘資料永久消失**——
沒有版本歷史、沒有回滾。如果這是正式環境的誤操作,你只能祈禱有備份。

而且裸 Parquet **沒有 UPSERT**:想「有則更新、無則插入」,你得自己讀出全表 → join → 重寫全部,
既慢又危險(重寫過程掛掉 = 半成品)。這正是 lakehouse 的 `MERGE` 要解決的。

接下來看 Delta / Iceberg 如何讓同樣的操作變得安全、可回溯。
""")

nb.divider("三、共通核心能力")

nb.md("""
## 4. Delta 與 Iceberg 共通的核心能力

| 能力 | 說明 | Delta 作法 | Iceberg 作法 |
|------|------|-----------|--------------|
| **ACID 交易** | 全有或全無,讀者不見半成品 | `_delta_log` 原子 commit | metadata.json 原子換檔 |
| **Time travel** | 查/回滾到舊版本 | `versionAsOf` / `timestampAsOf` | `VERSION AS OF` / `TIMESTAMP AS OF` |
| **Schema evolution** | 安全地加欄、改欄 | `mergeSchema` / `ALTER TABLE` | `ALTER TABLE ADD/RENAME COLUMN`(用欄位 ID,最穩) |
| **Compaction** | 合併小檔 | `OPTIMIZE`(+ Z-ORDER) | `rewrite_data_files` 程序 |
| **MERGE / UPSERT** | 有則更新無則插入 | `DeltaTable.merge(...)` / SQL `MERGE INTO` | SQL `MERGE INTO` |
| **VACUUM** | 清理不再引用的舊檔 | `VACUUM`(預設保留 7 天) | `expire_snapshots` |
| **Partition evolution** | 不重寫就改分區策略 | ⚠️ 較弱(需重寫) | ✅ **強項**(hidden partitioning) |

下面兩節分別用 Delta 與 Iceberg 實作這些能力。
""")

nb.divider("四、Delta Lake 實作")

nb.md("""
## 5. Delta Lake:安裝與 SparkSession 設定  [需安裝 delta-spark 套件]

> ℹ️ 以下 Delta cell 需要 `delta-spark` 套件與對應 config。沒裝的人請當程式碼範本閱讀。

**安裝(在你的 venv 裡):**
```bash
# delta-spark 版本要對應你的 Spark 版本(Spark 4.0 → delta-spark 4.0.x)。
# 請到 https://docs.delta.io/latest/releases.html 查對應表。
pip install delta-spark==4.0.0
```

**建立支援 Delta 的 SparkSession**(兩種寫法,擇一):
```python
# 寫法 A:用 delta 官方 helper 自動帶入 jar 與 extensions(最省事)
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.appName("SparkNotes-第20課-Delta")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```
```python
# 寫法 B:直接指定 package(不用 helper),適合叢集/spark-submit
#   --packages io.delta:delta-spark_2.13:4.0.0
#   --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
#   --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
```
> 注意:`spark.jars.packages` 只能在 SparkSession **建立前**設定;已經 `getOrCreate()` 的 session
> 改不了 jar,要先 `spark.stop()` 再用上面的 builder 重建。
""")

nb.code("""
# [需安裝 delta-spark 套件] 建立支援 Delta 的 SparkSession(沒裝套件會落到 except,不影響其他 cell)
delta_ready = False
try:
    from delta import configure_spark_with_delta_pip
    spark.stop()   # 停掉前面的標準 session,改用帶 Delta extension 的
    builder = (
        SparkSession.builder.appName("SparkNotes-第20課-Delta")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    delta_ready = True
    print("Delta 就緒,Spark", spark.version)
except Exception as e:
    print("未安裝 delta-spark(或下載 jar 失敗),Delta cell 將略過:", type(e).__name__)
    print("→ 請 pip install delta-spark==<對應版本> 後重跑本 notebook。")
""")

nb.code("""
# [需安裝 delta-spark 套件] 寫出 Delta 表,並示範多版本
if delta_ready:
    from pyspark.sql import functions as F
    DELTA_PATH = "/tmp/spark_notes_20/txn_delta"
    import shutil; shutil.rmtree(DELTA_PATH, ignore_errors=True)

    txn = (spark.read.option("header", True).option("inferSchema", True)
           .csv("../data/transactions.csv"))

    # v0:全量寫入
    txn.write.format("delta").mode("overwrite").save(DELTA_PATH)
    print("v0 筆數:", spark.read.format("delta").load(DELTA_PATH).count())

    # v1:再 append 一批(這裡用 electronics 當「新到的資料」),表會產生新版本
    txn.filter(F.col("category") == "electronics").write.format("delta").mode("append").save(DELTA_PATH)
    print("v1 筆數(append 後):", spark.read.format("delta").load(DELTA_PATH).count())
else:
    print("跳過(Delta 未就緒)")
""")

nb.code("""
# [需安裝 delta-spark 套件] Time travel:查任意歷史版本(對照裸 Parquet 的「回不去」)
if delta_ready:
    DELTA_PATH = "/tmp/spark_notes_20/txn_delta"
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_PATH)
    v1 = spark.read.format("delta").option("versionAsOf", 1).load(DELTA_PATH)
    print("versionAsOf 0 筆數:", v0.count())
    print("versionAsOf 1 筆數:", v1.count(), " ← 舊版本仍在,可回溯 / 回滾")

    # 也可用時間戳:.option("timestampAsOf", "2024-01-01 00:00:00")
    # 查表的版本歷史:
    spark.sql(f"DESCRIBE HISTORY delta.`{DELTA_PATH}`").select(
        "version", "timestamp", "operation", "operationMetrics"
    ).show(truncate=False)
else:
    print("跳過(Delta 未就緒)")
""")

nb.code("""
# [需安裝 delta-spark 套件] MERGE / UPSERT:有則更新、無則插入(裸 Parquet 做不到的事)
if delta_ready:
    from delta.tables import DeltaTable
    DELTA_PATH = "/tmp/spark_notes_20/txn_delta"

    # 造一批「更新 + 新增」的資料:txn_id 1 更新金額,txn_id -1 是全新的一列
    updates = spark.createDataFrame(
        [(1, 999, "2024-05-01 00:00:00", "electronics", 111.11, 1),
         (-1, 888, "2024-05-02 00:00:00", "toys", 22.22, 2)],
        ["txn_id", "user_id", "ts", "category", "amount", "quantity"],
    )

    dt = DeltaTable.forPath(spark, DELTA_PATH)
    (dt.alias("t")
       .merge(updates.alias("s"), "t.txn_id = s.txn_id")
       .whenMatchedUpdateAll()        # 命中 → 全欄更新
       .whenNotMatchedInsertAll()     # 未命中 → 插入
       .execute())

    print("MERGE 後 txn_id=1 的金額:")
    spark.read.format("delta").load(DELTA_PATH).filter("txn_id = 1").show()
    print("MERGE 後 txn_id=-1(新插入):")
    spark.read.format("delta").load(DELTA_PATH).filter("txn_id = -1").show()
else:
    print("跳過(Delta 未就緒)")
""")

nb.code("""
# [需安裝 delta-spark 套件] Schema evolution:安全地多一欄
if delta_ready:
    from pyspark.sql import functions as F
    DELTA_PATH = "/tmp/spark_notes_20/txn_delta"

    # 新資料多了一欄 source;用 mergeSchema=true 讓表接受新欄位(舊列該欄為 null)
    new_batch = (spark.read.option("header", True).option("inferSchema", True)
                 .csv("../data/transactions.csv").limit(10)
                 .withColumn("source", F.lit("api")))

    (new_batch.write.format("delta").mode("append")
     .option("mergeSchema", "true")       # ← 允許 schema 演進
     .save(DELTA_PATH))

    print("演進後 schema(多了 source):")
    spark.read.format("delta").load(DELTA_PATH).printSchema()
else:
    print("跳過(Delta 未就緒)")
""")

nb.code("""
# [需安裝 delta-spark 套件] OPTIMIZE(合併小檔)與 VACUUM(清理舊檔)
if delta_ready:
    DELTA_PATH = "/tmp/spark_notes_20/txn_delta"

    # OPTIMIZE:把多個小檔壓成少數大檔;Z-ORDER 依常用過濾欄重排,加速 data skipping
    spark.sql(f"OPTIMIZE delta.`{DELTA_PATH}` ZORDER BY (category)")
    print("OPTIMIZE 完成")

    # VACUUM:刪掉「不再被任何版本引用、且超過保留期」的檔案
    # 預設保留 7 天(168 小時);示範用 0 小時要先關掉安全檢查(⚠️ 正式環境勿亂關)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql(f"VACUUM delta.`{DELTA_PATH}` RETAIN 0 HOURS")
    print("VACUUM 完成(注意:RETAIN 0 會讓舊版本 time travel 失效)")
else:
    print("跳過(Delta 未就緒)")
""")

nb.divider("五、Apache Iceberg 實作")

nb.md("""
## 6. Apache Iceberg:安裝與 SparkSession 設定  [需 iceberg runtime]

> ℹ️ 以下 Iceberg cell 需要 iceberg-spark-runtime jar 與 catalog config。沒裝的人當程式碼範本閱讀。

Iceberg 用 **catalog** 概念管理表(表有正式的三段式名稱 `catalog.db.table`)。最簡單的本機
catalog 是 `hadoop` 型別,直接把 metadata 寫到一個本機 warehouse 目錄。

**config(spark-submit / SparkSession 皆可):**
```bash
# runtime jar 版本要對應 Spark 版本;請到 https://iceberg.apache.org/releases/ 查對應表。
--packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.9.0
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtension
--conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog
--conf spark.sql.catalog.local.type=hadoop
--conf spark.sql.catalog.local.warehouse=/tmp/spark_notes_20/iceberg_wh
```
```python
# 對應的 SparkSession builder 寫法:
spark = (
    SparkSession.builder.appName("SparkNotes-第20課-Iceberg")
    .master("local[*]")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.9.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtension")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", "/tmp/spark_notes_20/iceberg_wh")
    .getOrCreate()
)
```
> 版本提醒:`iceberg-spark-runtime-<sparkversion>_<scala>` 的 `<sparkversion>` 要對得上你的 Spark
> (如 4.0)。版本不合會出現找不到類別 / NoSuchMethod 之類的錯。務必查官方對應表。
""")

nb.md("""
### Iceberg 核心 SQL(標 [需 iceberg runtime],用上面的 `local` catalog)

```sql
-- 建表(USING iceberg)
CREATE TABLE local.db.txn (
    txn_id BIGINT, user_id BIGINT, ts TIMESTAMP,
    category STRING, amount DOUBLE, quantity INT
) USING iceberg
PARTITIONED BY (category);

-- 從 DataFrame 寫入(PySpark):
-- df.writeTo("local.db.txn").append()
-- df.writeTo("local.db.txn").createOrReplace()

INSERT INTO local.db.txn SELECT * FROM source_view;

-- Time travel:用 snapshot 版本或時間戳
SELECT count(*) FROM local.db.txn VERSION AS OF 1234567890123456789;   -- snapshot id
SELECT count(*) FROM local.db.txn TIMESTAMP AS OF '2024-01-01 00:00:00';

-- 檢視 snapshot / 歷史(metadata 表):
SELECT * FROM local.db.txn.snapshots;
SELECT * FROM local.db.txn.history;
SELECT * FROM local.db.txn.files;      -- 每個資料檔的統計

-- MERGE / UPSERT:
MERGE INTO local.db.txn t
USING updates s ON t.txn_id = s.txn_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Schema evolution(Iceberg 用欄位 ID,rename/reorder 都安全):
ALTER TABLE local.db.txn ADD COLUMN source STRING;
ALTER TABLE local.db.txn RENAME COLUMN quantity TO qty;

-- Partition evolution(Iceberg 招牌:不用重寫舊資料就改分區策略):
ALTER TABLE local.db.txn ADD PARTITION FIELD bucket(16, user_id);
ALTER TABLE local.db.txn DROP PARTITION FIELD category;

-- Compaction(合併小檔)與清理過期 snapshot:用 stored procedures
CALL local.system.rewrite_data_files(table => 'db.txn');
CALL local.system.expire_snapshots(table => 'db.txn', older_than => TIMESTAMP '2024-01-01 00:00:00');
```
""")

nb.code("""
# [需 iceberg runtime] 偵測 Iceberg 是否就緒(沒裝就只印說明,不影響其他 cell)
def iceberg_available():
    try:
        # 若當前 session 有掛 iceberg extension,這個 catalog 會存在
        spark.sql("SHOW CATALOGS").show(truncate=False)
        cats = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
        return "local" in cats
    except Exception as e:
        print("Iceberg 未就緒:", type(e).__name__)
        return False

if iceberg_available():
    print("Iceberg catalog 'local' 就緒,可執行上面那格 SQL(把 source_view/updates 準備好)。")
else:
    print("→ 請用上面的 config 重建 SparkSession(加 iceberg-spark-runtime 與 catalog)後再跑 Iceberg SQL。")
    print("  觀念與 SQL 已完整列在前面的 markdown,能裝的人可直接複用。")
""")

nb.md("""
### Hidden partitioning + partition evolution:Iceberg 的真正殺手鐧

- **Hidden partitioning**:你查 `WHERE ts >= '2024-06-01'`,Iceberg 能自動用它內部的分區轉換
  (如 `days(ts)`)做檔案裁剪,**查詢者不需要知道分區欄位長怎樣**。Hive/裸 Parquet 得手動寫
  `WHERE dt='2024-06-01'` 這種「分區欄」,漏寫就全表掃。
- **Partition evolution**:業務長大想從「按 category 分」改成「按 category + 月份分」,Iceberg 只改
  metadata、**舊資料不用重寫**,新資料照新策略走。Delta 目前要改分區通常得重寫整表。
""")

nb.divider("六、Delta vs Iceberg 選型")

nb.md("""
## 7. Delta vs Iceberg 選型比較

| 面向 | Delta Lake | Apache Iceberg |
|------|-----------|----------------|
| **出身/生態** | Databricks 主導,與 Spark/Databricks 綁最緊 | Netflix 起家,Apache 頂級專案,治理中立 |
| **引擎中立性** | 以 Spark 為核心(近年開放 connector 增加) | **強**:Spark / Flink / Trino / Presto / Snowflake / BigQuery / Dremio 廣泛支援 |
| **Partition evolution** | 較弱(改分區多需重寫) | **強**:hidden partitioning + 免重寫演進 |
| **Time travel** | version / timestamp | snapshot id / timestamp,snapshot 概念更顯式 |
| **MERGE / schema evolution** | 成熟(mergeSchema、DeltaTable API) | 成熟,schema 用**欄位 ID**(rename/reorder 最穩) |
| **Catalog** | Hive metastore / Unity Catalog | Hive / Hadoop / **REST catalog**(廠商中立,近年主流) |
| **社群/多雲** | 強,但重心在 Databricks 平台 | 廠商中立,雲端與引擎選擇最多 |

### 怎麼選(實務建議)
- **重度用 Databricks / Spark 生態、要最省事** → **Delta**(平台整合、Unity Catalog、工具鏈成熟)。
- **要引擎中立、多引擎共用同一份表(Flink 寫、Trino 查、Snowflake 讀)、需要 partition evolution**
  → **Iceberg**。
- 兩者都是開放格式、都在快速演進;**組織的既有平台與團隊技能**往往比技術細節更決定選型。
""")

nb.divider("七、踩坑與面試點")

nb.md("""
## 常見踩坑

> ⚠️ **VACUUM / expire_snapshots 保留期太短**:`VACUUM ... RETAIN 0 HOURS` 會刪掉舊版本檔案,
> **time travel 直接失效**,還可能刪到正在被某個長查詢讀的檔。正式環境保留期至少覆蓋最長查詢時間
> (Delta 預設 7 天有其道理),別亂關 `retentionDurationCheck`。

> ⚠️ **小檔累積不 OPTIMIZE**:串流/頻繁 append 會產生海量小檔,查詢愈來愈慢。要**定期** OPTIMIZE
> (Delta)/ `rewrite_data_files`(Iceberg)。

> ⚠️ **並發寫衝突**:兩個 job 同時改同一張表,樂觀併發控制會讓其中一個 commit 失敗需 **retry**;
> 設計上盡量讓不同 job 寫不同分區,或接受 retry 邏輯,別假設「一定寫得進去」。

> ⚠️ **mergeSchema 濫用**:每批都開 mergeSchema 會讓 schema 悄悄長歪(打錯欄名變新欄)。
> 生產環境建議用受控的 `ALTER TABLE`,而非無腦 mergeSchema。

> ⚠️ **忘了套件 / config**:沒掛 extension 就 `format("delta")` / `USING iceberg` → 找不到 data source
> 或 catalog 的錯。jar 要在 session 建立**前**設定;版本要對應 Spark 版本。
""")

nb.md("""
## 面試會問

**Q:Delta / Iceberg 怎麼做到 ACID?**
A:在資料檔之上維護一層**交易日誌 / metadata**。寫入時先產生新的資料檔,最後**原子地**提交一筆
commit(Delta 追加 `_delta_log` JSON;Iceberg 原子替換 metadata 指標)。沒 commit 成功的檔案不被任何
版本引用,讀者永遠看不到半成品。並發寫用**樂觀併發控制**:commit 前檢查衝突,衝突就 retry。

**Q:Time travel 的原理?**
A:每個版本 = 日誌裡的一個 commit,記錄「該版本由哪些資料檔組成」。查舊版本就讀「那個 commit
當時指向的檔案集合」。所以舊資料檔只要沒被 VACUUM/expire 清掉,就能回溯或回滾。

**Q:為什麼要定期 OPTIMIZE?**
A:頻繁小批寫入產生大量小檔,增加 metadata 與 open file 開銷、破壞 data skipping 效率。OPTIMIZE /
compaction 把小檔合併成大檔(Delta 還能 Z-ORDER 依常用過濾欄重排,強化跳讀),讓查詢變快。

**Q:Delta 與 Iceberg 最大差異?**
A:Iceberg 更**引擎中立**(多引擎廣泛支援、REST catalog)、且有**partition evolution + hidden
partitioning**;Delta 與 Spark/Databricks 生態整合最緊、工具鏈最省事。選型常由既有平台決定。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:體會 ACID 的差別(裸 Parquet)**

用 `transactions.csv` 寫成 Parquet,然後寫一段「模擬更新」:讀出全表 → 把某 category 的 amount 打九折
→ `overwrite` 回去。想一想:如果 overwrite 寫到一半 kernel 掛掉,資料夾會是什麼狀態?
讀取的人會讀到什麼?(這就是缺 ACID 的風險)
""", starter="""df = spark.read.option("header", True).option("inferSchema", True).csv("../data/transactions.csv")
# 你的「讀-改-覆蓋」流程,並思考失敗情境
""")

nb.exercise("""
**練習 2:Delta time travel(需 delta-spark)**

若你已裝 delta-spark:對某張 Delta 表做 3 次寫入(overwrite → append → merge),
用 `DESCRIBE HISTORY` 看版本,再用 `versionAsOf` 分別讀回 v0/v1/v2 比較筆數。
沒裝套件的話,用文字寫出「你預期每個版本的筆數與差異」。
""", starter="""# delta_ready 為 True 時可跑;否則寫下你的預期
# spark.read.format("delta").option("versionAsOf", 0).load(DELTA_PATH).count()
""")

nb.exercise("""
**練習 3:選型情境題**

情境:公司用 Flink 做即時寫入、Trino 給分析師查詢、未來想接 Snowflake 直接讀同一份表,
且分區策略半年後可能要調整。你會選 Delta 還是 Iceberg?寫出 3 個理由。
""", starter="# 在下面 markdown/註解寫你的選型與理由\n")

nb.note("把「交易日誌 = ACID+time travel 的來源」「VACUUM 保留期別亂調」「Iceberg=引擎中立+partition evolution」記下來。")

nb.md("""
## 📋 本課小抄

| 項目 | Delta | Iceberg |
|------|-------|---------|
| 寫 | `df.write.format("delta").save(path)` | `df.writeTo("cat.db.t").append()` |
| 讀 | `spark.read.format("delta").load(path)` | `SELECT * FROM cat.db.t` |
| time travel | `.option("versionAsOf", n)` / `timestampAsOf` | `VERSION AS OF <snap>` / `TIMESTAMP AS OF` |
| 歷史 | `DESCRIBE HISTORY delta.\\`path\\`` | `SELECT * FROM cat.db.t.snapshots` |
| MERGE | `DeltaTable.forPath(...).merge(...)` | `MERGE INTO ... WHEN MATCHED ...` |
| schema evolution | `.option("mergeSchema","true")` / `ALTER TABLE` | `ALTER TABLE ADD/RENAME COLUMN`(欄位 ID) |
| compaction | `OPTIMIZE ... ZORDER BY (...)` | `CALL sys.rewrite_data_files(...)` |
| 清理 | `VACUUM ... RETAIN n HOURS`(預設 7 天) | `CALL sys.expire_snapshots(...)` |
| partition evolution | 弱(需重寫) | **強**(免重寫 + hidden partitioning) |
| 需要的 config | delta extension + DeltaCatalog | iceberg extension + SparkCatalog + warehouse |

## 📖 延伸閱讀
- Delta Lake docs:https://docs.delta.io/latest/index.html
- Apache Iceberg docs:https://iceberg.apache.org/docs/latest/
- 版本對應:Delta releases / Iceberg releases 頁面(務必對應你的 Spark 版本)
- 下一課:`21_declarative_pipelines` —— 用宣告式管線(SDP)把 bronze→silver→gold 交給框架管理。
""")

nb.save("../notebooks/20_lakehouse_delta_iceberg.ipynb")
