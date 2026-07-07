# 🔥 Spark 精通之路 — 動手做筆記課程

這是一套「邊做邊學、邊學邊記」的 Apache Spark(4.x)完整教材,以 Jupyter Notebook 呈現。
目標不是背語法,而是**能獨立解決疑難雜症、看懂執行計畫與 Spark UI、做效能調校與線上排障的專業人員**。

課程對應原始學習藍圖 [spark_learning_guide.md](spark_learning_guide.md),把六個階段展開成可執行的 notebook。
每份 notebook 都:概念先講原理 → 給可跑範例 → 解讀輸出 → 標註踩坑 → 練習題 + 你自己的筆記區。

---

## 🚀 快速開始

環境有兩條路線,**推薦用 Docker(零污染、可重現)**。詳細說明都在 [notebooks/00_setup_environment.ipynb](notebooks/00_setup_environment.ipynb)。

### 🅰️ 路線 A:Docker(推薦)
只要有 Docker Desktop:
```bash
cd docker
docker compose up --build          # 第一次:建置並啟動(JDK17 + PySpark 4.0 + JupyterLab 全備妥)
# 之後只要 docker compose up
```
- JupyterLab:**http://localhost:18888/lab?token=spark**
- Spark UI(跑 job 時):**http://localhost:4040**
- 想玩第 19 課 Kafka:`docker compose --profile kafka up --build`(notebook 內連 `kafka:9092`)
- 收工:`docker compose down`(你的 notebook / 筆記都存在本機,不會消失)

### 🅱️ 路線 B:本機安裝
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install "pyspark==4.0.*" jupyterlab pandas pyarrow delta-spark
# macOS 還需要 JDK 17:brew install openjdk@17,並設 JAVA_HOME(見第 00 課)
jupyter lab
```
> ⚠️ 本機路線有三個經典雷(kernel 選錯、JAVA_HOME 沒設、Spark worker 找不到 pandas),
> 第 00 課有完整說明與解法。

### 資料
資料集全部是**合成、可重現**的(seed 固定),**無需外部下載**;
包含刻意注入的髒資料與資料傾斜,專為練習設計。

> 📦 為保持 repo 輕量,`data/` 未納入版控。**clone 後請先執行下列指令產生資料**(seed 固定,任何人重跑結果一致):

```bash
python3 scripts/generate_data.py
```

從 `00` 開始依序往下。每份 notebook 都能獨立執行。

> ✅ **品質保證**:全部 28 份 notebook 都已在真實 Spark 4.0.3 上逐 cell 執行驗證通過
> (練習題的空白作答格、以及需要外部服務/額外套件的 cell 會清楚標註,不影響其餘內容執行)。

---

## 📚 課程地圖

### 階段 0:前置基礎
| # | Notebook | 你會學到 |
|---|----------|----------|
| 00 | `00_setup_environment` | 安裝 JDK/PySpark/Jupyter、建立第一個 SparkSession、venv、常見安裝雷 |
| 01 | `01_distributed_concepts` | 為何需要分散式、partition、shuffle、Parquet/ORC/Avro/JSON/CSV 差異與選型 |

### 階段 1:Spark 入門與核心概念
| # | Notebook | 你會學到 |
|---|----------|----------|
| 02 | `02_spark_architecture` | Driver/Executor/Cluster Manager、Job→Stage→Task、lazy evaluation、transformation vs action |
| 03 | `03_dataframe_basics` | 讀寫、select/filter/join/groupBy、window function、Spark SQL、schema |
| 04 | `04_rdd_conceptual` | RDD 是什麼、與 DataFrame 的關係、何時才需要碰 RDD |
| 05 | `05_project_nyc_taxi` | 綜合實作:清洗髒資料 → 聚合分析 → 輸出分區 Parquet |

### 階段 2:進階 API 與 Spark 4.x 新特性
| # | Notebook | 你會學到 |
|---|----------|----------|
| 06 | `06_catalyst_tungsten_explain` | Catalyst 優化器、Tungsten、看懂 `explain()` 各種模式的執行計畫 |
| 07 | `07_udf_pandas_udf_arrow` | 內建函數 vs UDF vs Pandas UDF(Arrow 加速)、效能與計畫差異 |
| 08 | `08_spark4_features` | ANSI mode、VARIANT、SQL UDF、session variables、pipe syntax、collation |
| 09 | `09_spark_connect` | Spark Connect client-server 架構、從任意 IDE 遠端連叢集 |

### 階段 3:效能調校(核心專業能力)
| # | Notebook | 你會學到 |
|---|----------|----------|
| 10 | `10_spark_ui_deep_dive` | Spark UI 逐頁精讀:Stage 時間線、Task 分佈、Shuffle、GC |
| 11 | `11_partitioning_aqe` | repartition vs coalesce、partition 數調校、AQE 自動優化 |
| 12 | `12_join_strategies` | Broadcast/Sort-Merge/Shuffle-Hash Join 的選擇與強制指定 |
| 13 | `13_data_skew` | 辨識傾斜、salting、AQE skew join(面試與實戰必考) |
| 14 | `14_memory_management_oom` | execution vs storage memory、OOM 成因與排查 |
| 15 | `15_cache_persist_checkpoint` | cache/persist 儲存層級選擇、checkpoint、何時該用 |
| 16 | `16_file_layout_problems` | small files problem、partition pruning、predicate pushdown |

### 階段 4:Structured Streaming 與資料湖
| # | Notebook | 你會學到 |
|---|----------|----------|
| 17 | `17_structured_streaming_basics` | micro-batch、watermark、output mode、exactly-once 語義 |
| 18 | `18_stateful_processing` | Spark 4.0 `transformWithState`、timer、TTL、狀態 schema 演進 |
| 19 | `19_kafka_integration` | Kafka 來源/去向整合、offset 管理、端到端 pipeline |
| 20 | `20_lakehouse_delta_iceberg` | Delta Lake / Iceberg:ACID、time travel、compaction、schema evolution |
| 21 | `21_declarative_pipelines` | Spark 4.1 Declarative Pipelines(SDP)宣告式管線 |

### 階段 5:部署、維運與疑難排解(專業分水嶺)
| # | Notebook | 你會學到 |
|---|----------|----------|
| 22 | `22_deployment_modes` | Spark on K8s/YARN/Standalone、client vs cluster mode |
| 23 | `23_resource_configuration` | executor 數/核心/記憶體計算公式、dynamic allocation |
| 24 | `24_troubleshooting` | 結構化 JSON logging、Error Class、OOM/shuffle fetch failure/序列化錯誤系統性排查 |
| 25 | `25_monitoring_history_server` | Event log、History Server、Prometheus/Grafana、關鍵 metrics |
| 26 | `26_cost_and_stability` | speculative execution、spot instance 容錯、external shuffle service |

### 階段 6:深度與生態(持續進行)
| # | Notebook | 你會學到 |
|---|----------|----------|
| 27 | `27_source_code_and_ecosystem` | 讀原始碼入門、MLlib、Airflow/dbt 編排、Flink/DuckDB/Trino 選型、認證 |

---

## 🗂️ 專案結構
```
Spark_Notes/
├── README.md                    ← 你在這裡
├── spark_learning_guide.md      ← 原始學習藍圖
├── notebooks/                   ← 28 份教學 notebook(依序學習,00 → 27)
├── data/                        ← 合成練習資料(未入庫;執行 generate_data.py 產生)
├── scripts/generate_data.py     ← 資料產生器(可重跑,seed 固定)
├── docker/                      ← Docker 環境(Dockerfile + compose,含選用 Kafka)
│   ├── Dockerfile
│   └── docker-compose.yml
└── build_notebooks/             ← 教材產生器與驗證工具(維護教材用,學習可略過)
    ├── nbhelper.py              ← notebook 產生器
    ├── validate_notebooks.py    ← 在真實 Spark 上逐 cell 執行驗證
    └── gen_*.py                 ← 每份 notebook 的產生器
```

> 💡 練習題採「先自己想、對照小抄」的設計:每份 notebook 結尾的**小抄**已涵蓋該課所有關鍵 API 與決策表,
> 練習的解法都能從中推導。卡關時先看小抄與 `explain()`/Spark UI,再回頭讀觀念。

## 💡 學習建議
- **一定要動手跑**每個 cell,並觀察 Spark UI(`http://localhost:4040`)。
- 每份的「📝 我的筆記」區請認真寫,把你踩到的坑記下來 —— 這才是精通的關鍵。
- 卡關時,先看 `explain()` 和 Spark UI,再回頭讀觀念,別急著 google 貼答案。
- 階段 3(效能)最重要,建議反覆練習到能「看 UI 就知道問題在哪」。
