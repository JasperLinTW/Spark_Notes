以下是由淺入深、以「能獨立解決疑難雜症的專業人員」為終點的學習清單,分成六個階段:

階段 0:前置基礎(1–2 週)

分散式系統基本概念:為什麼需要分散式運算、資料分片(partition)、shuffle 是什麼
語言基礎:Python(建議主力)或 Scala 擇一熟練;SQL 一定要好
Linux / Docker 基本操作(之後架環境、看 log 都用得到)
了解資料格式:Parquet、ORC、Avro、JSON、CSV 的差異與適用場景

階段 1:Spark 入門與核心概念(2–4 週)

安裝環境:本機 pip install pyspark 或 Docker 官方映像;順便試試 Databricks Free Edition
核心架構:Driver / Executor / Cluster Manager、Job → Stage → Task 的關係
DataFrame API 與 Spark SQL 基本操作(select、filter、join、groupBy、window function)
惰性求值(lazy evaluation)、transformation vs action
RDD 概念性理解即可(知道 DataFrame 底層是什麼),不用花大量時間寫 RDD 程式
實作:拿一份公開資料集(如 NYC Taxi)完成清洗、聚合、輸出 Parquet

階段 2:進階 API 與 Spark 4.x 新特性(3–4 週)

Catalyst 優化器與 Tungsten:看懂 explain() 的執行計畫
UDF vs 內建函數、Pandas UDF(Arrow 加速)
Spark 4.0 預設開啟 ANSI mode,會影響 NULL 處理與型別轉換 —— 這是升級踩坑重點 Medium
Spark 4.x 新功能:VARIANT 資料型別、SQL UDF、session variables、pipe syntax、collation 支援 Apache Spark
Spark Connect:client-server 架構,可從任何 IDE 遠端連 Spark 叢集 Medium
實作:用 VARIANT 處理半結構化 JSON;比較 UDF 與內建函數的執行計畫差異

階段 3:效能調校(核心專業能力,4–6 週)

Spark UI 深度解讀:Stage 時間線、Task 分佈、Shuffle Read/Write、GC 時間
Partition 調校:repartition vs coalesce、AQE(Adaptive Query Execution)如何自動處理
Join 策略:Broadcast Join、Sort-Merge Join、Shuffle Hash Join 的選擇與強制指定
資料傾斜(data skew):辨識與處理(salting、AQE skew join)—— 面試與實戰必考
記憶體模型:execution memory vs storage memory、OOM 的常見成因
Cache / Persist 策略與 checkpoint
檔案問題:small files problem、partition pruning、predicate pushdown
實作:故意製造一個傾斜的 join,再用不同手法修復並比較 Spark UI 差異

階段 4:Structured Streaming 與資料湖(3–5 週)

Structured Streaming 核心:micro-batch、watermark、output mode、exactly-once 語義
狀態管理:Spark 4.0 的 transformWithState(Arbitrary Stateful Processing v2),支援 timer、TTL、狀態 schema 演進;還能把 streaming state 當成 DataFrame 查詢來 debug Databricks
Kafka 整合(最常見的來源)
Lakehouse 表格式:Delta Lake / Apache Iceberg 至少精一個(ACID、time travel、compaction、schema evolution)
Spark 4.1 新增的 Spark Declarative Pipelines(SDP)宣告式管線框架值得關注 Apache Spark
實作:Kafka → Spark Streaming → Delta/Iceberg 的端到端 pipeline,含 late data 處理

階段 5:部署、維運與疑難排解(4–6 週,專業人員分水嶺)

部署模式:Spark on Kubernetes(現在主流)、YARN、Standalone;client vs cluster mode
資源配置:executor 數量/核心數/記憶體的計算公式與 trade-off、dynamic allocation
疑難排解方法論:

讀懂 driver/executor log、Spark 4.0 的結構化 JSON logging 與 Error Class Framework
常見錯誤系統性整理:OOM、shuffle fetch failure、task 不斷重試、序列化錯誤、慢查詢定位
Event log + Spark History Server 做事後分析


監控:Prometheus/Grafana 整合、關鍵 metrics
成本與穩定性:speculative execution、spot instance 容錯、shuffle service
實作:在 K8s(可用 minikube)部署 Spark,模擬 OOM 與 shuffle failure 並完成排障報告

階段 6:深度與生態(持續進行)

讀原始碼入門:從 Catalyst rule、物理計畫生成開始
追蹤社群:Spark JIRA、release notes(4.2 preview 已出)、Data + AI Summit 演講
認證(可選):Databricks Certified Associate/Professional Data Engineer
延伸:Spark MLlib、與 Airflow/dbt 的編排整合、跟其他引擎(Flink、DuckDB、Trino)的比較與選型