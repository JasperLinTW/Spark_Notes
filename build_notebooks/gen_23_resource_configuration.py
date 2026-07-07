from nbhelper import NB

nb = NB(title="第 23 課:資源配置(executor 數 / 核心 / 記憶體)")

nb.md("""
# 第 23 課:資源配置 — executor 要幾個、多少核心、多少記憶體 ⚙️

「我這個 job 該開幾個 executor?每個幾核幾 G?」—— 這是上線前最實際的問題,
也是面試最愛問的計算題。這一課把核心參數、**sizing 計算公式**、平行度、dynamic allocation
一次講清楚,並給你一個**可跑的 Python 函式**:輸入叢集規格,直接算出建議配置。

> ℹ️ 真正的 executor 數要在叢集上才生效。但**計算配置的邏輯是純數學**,所以本課的
> sizing 函式可以在這台機器上直接跑、直接玩。
""")

nb.md("""
## 學習目標
- 說得出每個核心資源參數(instances / cores / memory / memoryOverhead / driver / parallelism / shuffle.partitions)的意義。
- 掌握 executor sizing 的經驗法則,並用公式從「叢集總資源」反推 executor 配置。
- 用一個可跑的 Python 函式,為任意叢集規格算出建議配置。
- 分辨 **fat vs thin executor** 的取捨。
- 理解平行度如何匹配資源,以及 **dynamic allocation** 的用法、需求與風險。
""")

nb.md("""
## 先修 / 前置
- 第 01 課(partition = 平行度單位)、第 02 課(Driver/Executor/task)。
- 第 14 課(記憶體管理與 OOM)—— 本課的 memoryOverhead 踩坑會連到那裡。
- 第 22 課(部署模式)—— 這些參數就是 `spark-submit` 時送出去的。
- 本課無需資料檔;sizing 函式純 Python 可跑。
""")

nb.md("""
## 1. 核心資源參數逐一解釋

| 參數 | 意義 | 常見值 / 備註 |
|------|------|---------------|
| `spark.executor.instances` | executor **數量**(靜態配置時) | 由叢集資源反推,見下方公式 |
| `spark.executor.cores` | 每個 executor 的核心數 = **可同時跑幾個 task** | **建議 4~5**;太多 GC/IO 爭用差 |
| `spark.executor.memory` | 每個 executor 的 **JVM heap** | 如 `4g`、`8g` |
| `spark.executor.memoryOverhead` | heap **外**的記憶體(JVM 額外、netty buffer、PySpark 的 Python 行程) | 預設 `max(384MB, 0.1 × executor.memory)`;**PySpark/K8s 要調大** |
| `spark.driver.memory` / `spark.driver.cores` | driver 的記憶體 / 核心 | `collect()`、broadcast 建表都吃 driver 記憶體 |
| `spark.default.parallelism` | RDD 運算的預設分區數 | 通常設成 **總核心數 × 2~3** |
| `spark.sql.shuffle.partitions` | **DataFrame/SQL** shuffle 後的分區數 | 預設 200;要配合資料量與總核心數(AQE 會動態合併) |

> 💡 `executor.cores` 是最容易被誤解的:它不是「這個 executor 用幾核算一個 task」,
> 而是「這個 executor **同時能跑幾個 task**」。8 核的 executor 同一瞬間可以跑 8 個 task。
""")

nb.md("""
### executor 的記憶體到底怎麼被切?(連第 14 課)

```
一個 executor 容器實際跟叢集要的記憶體 =
    spark.executor.memory (JVM heap)
  + spark.executor.memoryOverhead (堆外:netty、Python 行程、JVM 本身)
  [ + spark.executor.pyspark.memory / offHeap 若有開 ]

heap 內部再切成:
    ├─ Reserved(固定保留 ~300MB)
    └─ Usable = (heap - 300MB)
         ├─ Unified Memory(execution + storage,可互借)= usable × spark.memory.fraction(預設 0.6)
         └─ User Memory(你的資料結構、UDF 物件)= usable × 0.4
```

> ⚠️ 叢集(YARN/K8s)看的是 **memory + memoryOverhead 的總和**。如果 overhead 給太小、
> 而 PySpark 的 Python 行程或 shuffle netty buffer 吃超過,容器會被 **kill**(YARN: "killed by YARN"、
> K8s: OOMKilled)。這類「明明 heap 沒滿卻被殺」的案例,九成是 overhead 太小。
""")

nb.md("""
## 2. executor sizing:經驗法則與公式

目標:把叢集資源**切成大小適中的 executor**,不浪費也不爆掉。

### 經驗法則
1. **每個 executor 4~5 核**:
   - 太多核(如 16):HDFS/S3 IO 與 GC 爭用嚴重,單一 JVM 的 GC pause 拖累所有 task。
   - 太少核(如 1):broadcast 變數、快取要在每個 executor 各存一份,重複佔記憶體,排程開銷大。
   - **5 核**是社群公認的甜蜜點(平衡 IO throughput 與 GC)。
2. **每台機器留給系統**:每個節點保留 **1 核 + 1GB** 給 OS 與 daemon(NodeManager/kubelet)。
3. **memoryOverhead 抓 ~10%**(至少 384MB);**PySpark 要抓更高(15~20%+)**。
4. 算出「每台可放幾個 executor」→ 乘以節點數 → 再 **扣掉 1 個給 driver / ApplicationMaster**。

### 計算流程(以每節點反推)
```
每節點可用核心 = 節點總核心 - 1(留系統)
每節點 executor 數 = 每節點可用核心 ÷ executor.cores(向下取整)
executor 總數 = 每節點 executor 數 × 節點數 - 1(留給 driver/AM)

每 executor 記憶體(含 overhead)= (節點總記憶體 - 1GB) ÷ 每節點 executor 數
executor.memory = 上面 × (1 - overhead 比例)
memoryOverhead  = 上面 × overhead 比例
```
""")

nb.code("""
# 【本機可跑】把上面的公式寫成函式:輸入叢集規格 → 印出建議配置。
import math

def size_spark_cluster(num_nodes, cores_per_node, mem_per_node_gb,
                       cores_per_executor=5, overhead_frac=0.10,
                       reserve_cores=1, reserve_mem_gb=1, pyspark=False):
    \"\"\"依經驗法則算 executor 配置。回傳 dict,可直接對照 spark-submit 參數。\"\"\"
    if pyspark:
        overhead_frac = max(overhead_frac, 0.18)   # PySpark 的 Python 行程吃堆外,overhead 要抓高

    usable_cores = cores_per_node - reserve_cores          # 每節點留 1 核給系統
    exec_per_node = usable_cores // cores_per_executor      # 每節點放得下幾個 executor
    if exec_per_node < 1:
        raise ValueError("cores_per_executor 太大,單節點放不下一個 executor")

    total_exec_raw = exec_per_node * num_nodes
    total_exec = total_exec_raw - 1                         # 扣 1 個給 driver / AM
    total_exec = max(total_exec, 1)

    usable_mem = mem_per_node_gb - reserve_mem_gb           # 每節點留 1GB 給系統
    mem_per_exec_total = usable_mem / exec_per_node         # 每個 executor 的「總」記憶體
    exec_mem = math.floor(mem_per_exec_total * (1 - overhead_frac))
    overhead_mb = int(mem_per_exec_total * overhead_frac * 1024)
    overhead_mb = max(overhead_mb, 384)                     # 下限 384MB

    total_cores = total_exec * cores_per_executor
    return {
        "spark.executor.instances": total_exec,
        "spark.executor.cores": cores_per_executor,
        "spark.executor.memory": f"{max(exec_mem,1)}g",
        "spark.executor.memoryOverhead": f"{overhead_mb}m",
        "(推導) 每節點 executor 數": exec_per_node,
        "(推導) 叢集總平行度(可同時跑的 task)": total_cores,
        "建議 spark.sql.shuffle.partitions": total_cores * 2,
        "建議 spark.default.parallelism": total_cores * 2,
    }

# 範例:6 節點 × 16 核 × 64GB(JVM/Scala 作業)
for k, v in size_spark_cluster(6, 16, 64).items():
    print(f"  {k:42} = {v}")
""")

nb.code("""
# 同一個叢集,若跑的是 PySpark(Python 行程吃堆外記憶體 → overhead 自動抓高)
print("=== PySpark 版本(overhead 抓 18%)===")
for k, v in size_spark_cluster(6, 16, 64, pyspark=True).items():
    print(f"  {k:42} = {v}")
""")

nb.md("""
### 手算對照(6 節點 × 16 核 × 64GB)
- 每節點留 1 核 → 15 核可用;÷ 5 核/executor = **3 個 executor/節點**。
- 3 × 6 = 18,扣 1 給 driver → **17 個 executor**。
- 每節點留 1GB → 63GB;÷ 3 = 21GB/executor;扣 10% overhead → **~18g heap + ~2.1g overhead**。
- 總平行度 = 17 × 5 = **85 個 task 可同時跑** → shuffle.partitions 設 ~170。

> 💡 這就是面試白板題的標準解法:**留系統 → 每 executor 5 核 → 算每節點幾個 → 扣 driver → 分記憶體 → 抓 overhead**。
> 記住流程,數字現場算。
""")

nb.md("""
### driver 要配多少?(別忘了 driver)

driver 不是「隨便給就好」,以下情況會吃 driver 記憶體,配太小直接 OOM:
- `collect()` / `toPandas()` 把結果拉回 driver。
- **broadcast join** 的小表要先在 driver 端收集再廣播(第 12 課)。
- 巨大的執行計畫 / 大量 partition 的 metadata。

經驗:一般批次 `spark.driver.memory` 給 `2g~4g` 起跳;會 collect 大結果或 broadcast 較大表時再往上加。
`spark.driver.cores` 通常 1~2 即可(driver 主要在排程,不做重運算)。

> ⚠️ cluster mode 下(第 22 課)driver 在叢集內,它的資源也要跟叢集要,別忘了把它算進總量。
""")

nb.code("""
# 【本機可跑】比較 fat vs thin:同樣 6 節點×16核×64GB,不同 cores_per_executor 的配置
print(f"{'每executor核心':>12} | {'executor數':>9} | {'每exec記憶體':>12} | {'總平行度':>8}")
print("-" * 55)
for c in [2, 5, 8, 15]:
    try:
        r = size_spark_cluster(6, 16, 64, cores_per_executor=c)
        print(f"{c:>12} | {r['spark.executor.instances']:>9} | "
              f"{r['spark.executor.memory']:>12} | {r['(推導) 叢集總平行度(可同時跑的 task)']:>8}")
    except ValueError as e:
        print(f"{c:>12} | 放不下:{e}")
print("\\n→ c=2(thin):executor 多、每個小,broadcast/cache 重複多份")
print("→ c=15(fat):executor 少、每個巨大,GC 地獄且掛一個損失大")
print("→ c=5:社群甜蜜點,平行度與 GC/IO 平衡最好")
""")

nb.md("""
### AQE 如何幫你「校正」shuffle.partitions(Spark 4.x 預設開)

你不用把 `spark.sql.shuffle.partitions` 調到完美 —— AQE 會在執行時看**實際資料量**做調整:
- **Coalesce shuffle partitions**:把太小的 shuffle 分區自動合併,避免一堆 1MB 小 task。
- **動態 join 策略**:執行時發現一邊其實很小,改用 broadcast join(第 12 課)。
- **skew join 處理**:偵測傾斜分區並切分(第 13 課)。

實務建議:**shuffle.partitions 設「偏大一點」**(如總核心數 × 3),讓 AQE 有空間往下合併;
設太小 AQE 幫不了你變多(它只合併、不拆分成更多來增加平行度)。
""")

nb.md("""
## 3. fat executor vs thin executor

| | **Fat(少而大)** | **Thin(多而小)** |
|--|------------------|-------------------|
| 配置 | 少數 executor、每個很多核/很多記憶體 | 很多 executor、每個 1~2 核 |
| 優點 | broadcast/快取只存少份;跨 task 共享記憶體 | 單一 executor 掛掉影響小;排程彈性 |
| 缺點 | **GC pause 長**、IO 爭用、掛一個損失大 | broadcast/快取重複存多份、排程開銷大、每 executor 固定開銷佔比高 |
| 極端反例 | 1 個 executor 吃整台機(GC 地獄) | 每 executor 1 核(浪費、重複快取) |

> 結論:**兩端都不好**,所以社群收斂在「每 executor ~5 核、中等記憶體」的折衷 —— 這就是上面公式的預設。
""")

nb.md("""
## 4. 平行度:讓 task 數匹配資源

```
task 數 = partition 數          (一個 partition → 一個 task)
可同時跑的 task 數 = executor 總核心數   (instances × cores)
```

- **partition 數 < 總核心數** → 有核心閒著,資源浪費。
- **partition 數 >> 總核心數** → 分成好幾「波(wave)」跑;適度多一點是好的(讓快 task 先做完的核心去撿慢的),
  但太多會有排程/小檔開銷。
- 經驗:**shuffle.partitions ≈ 總核心數 × 2~3**;讓每個 shuffle partition 落在 **~100~200MB** 資料量最理想。

> 💡 Spark 4.x 預設開 **AQE**,會在執行時把過小的 shuffle partition **自動合併**(coalesce),
> 所以 shuffle.partitions 設「偏大一點」比設太小安全 —— AQE 幫你收,但不會幫你變多。
""")

nb.code("""
# 【本機可跑】用一個小 SparkSession 觀察:平行度 vs 核心數 vs partition 數的關係
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("SparkNotes-第23課")
         .master("local[4]")                       # 故意設 4 核,模擬「總核心 = 4」
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

print("local[4] → 同時可跑的 task 數(核心數):", spark.sparkContext.defaultParallelism)
df = spark.range(0, 1000, numPartitions=16)         # 16 個 partition → 16 個 task,分 4 波跑
print("partition 數 (=task 數):", df.rdd.getNumPartitions())
print("→ 16 個 task 分成 16/4 = 4 波,在 4 個核心上輪流跑")
print("shuffle 後分區數(shuffle.partitions):",
      df.groupBy(df.id % 10).count().rdd.getNumPartitions())
""")

nb.md("""
## 5. Dynamic Allocation:讓 executor 數自動伸縮

靜態配置(`executor.instances=17`)的問題:job 有的階段忙、有的階段閒,固定 17 個很浪費。
**Dynamic allocation** 讓 Spark 依 pending task 量**自動加減 executor**。

```python
# > ℹ️ 這些是 conf,通常在 spark-submit 用 --conf 送出
spark.dynamicAllocation.enabled            true
spark.dynamicAllocation.minExecutors       2      # 下限(閒時也保留,避免冷啟動)
spark.dynamicAllocation.maxExecutors       50     # 上限(成本天花板)
spark.dynamicAllocation.initialExecutors   5      # 啟動時先要幾個
spark.dynamicAllocation.executorIdleTimeout 60s   # 閒置多久就釋放
```

### 關鍵前提:shuffle 資料怎麼辦?
executor 被釋放後,它先前寫的 **shuffle 檔會不見**,下游要重算。解法二選一:
- **External Shuffle Service(ESS)**:shuffle 資料由獨立服務保管,executor 走了資料還在。
  傳統 YARN/Standalone 上開 dynamic allocation 的**必要條件**(第 26 課深入)。
- **Shuffle Tracking**:`spark.dynamicAllocation.shuffleTracking.enabled=true`。K8s 上沒有 ESS 時用它 ——
  Spark 會**保留還持有 shuffle 資料的 executor**,不把它們回收,直到 shuffle 不再需要。

### 適用場景與風險
- **適合**:互動式/多變負載、共用叢集、成本敏感(尤其配 spot,第 26 課)。
- **風險**:頻繁伸縮造成 executor 冷啟動延遲;沒配好 shuffle 保護 → shuffle 重算風暴;
  min 設太低導致每次都要重新暖機。
""")

nb.md("""
## 6. 資源與成本 trade-off

- **更多/更大 executor → 更快,但更貴**。要問的是「快到的邊際效益值不值這個錢」。
- 資料量小卻開一大堆 executor:啟動與排程開銷反而拖慢,錢也白花。
- 生產調校的順序建議:**先讓它跑對 → 用第 24/25 課定位瓶頸 → 再針對性加資源**,
  而不是一開始就無腦開大。
- 雲上再疊 **spot/preemptible + autoscaling**(第 26 課)進一步壓成本。
""")

nb.md("""
## 7. 踩坑合輯(⚠️ 血淚)

> ⚠️ **memoryOverhead 太小被 kill**:最常見於 PySpark / K8s。症狀是容器被 OOMKilled 但 heap dump 看起來沒滿 ——
> 因為爆的是**堆外**(Python 行程、netty)。解法:調大 `spark.executor.memoryOverhead`(或 K8s 的 `pyspark.memory`)。

> ⚠️ **executor 核心太多 → GC 差**:16 核擠一個 JVM,一次 full GC 全部 task 停擺。收斂到 ~5 核。

> ⚠️ **executor 太大回收慢**:單個 executor 記憶體給到幾十 G,GC pause 動輒數秒,且掛掉損失大、
> dynamic allocation 下釋放也慢。

> ⚠️ **shuffle.partitions 沒配合資源**:總核心 200 卻只有 8 個 shuffle partition → 192 核閒置、
> 每個 task 資料超大易 OOM。反之設到 20000 → 一堆 1MB 小 task,排程開銷淹沒運算(AQE 能救合併但救不了太小)。
""")

nb.md("""
### 靜態 vs 動態:到底該用哪種配置?

| | 靜態(`executor.instances`) | 動態(dynamic allocation) |
|--|------------------------------|----------------------------|
| 適合 | 資源需求穩定、可預測的批次 | 負載時高時低、互動式、共用叢集、spot |
| 優點 | 簡單、可預測、無伸縮延遲 | 省資源/成本、閒時自動釋放 |
| 缺點 | 閒置階段浪費資源 | 需 ESS/shuffleTracking;伸縮有冷啟動延遲 |

> 決策:**先用上面的公式算出一個合理的靜態配置當基準**,跑穩之後,若觀察到明顯的忙閒波動、
> 或要用 spot 省錢,再切換到 dynamic allocation(並補上 shuffle 保護,第 26 課)。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:算配置(用你上面跑過的函式)**

叢集規格:**10 節點 × 32 核 × 128GB**,跑的是 **PySpark** 作業。
用 `size_spark_cluster(...)` 算出建議配置,並**手動驗算**一遍(留系統 → 每 executor 5 核 → …)。
再想:如果改成 `cores_per_executor=8`,executor 數與記憶體怎麼變?哪個比較好?
""", starter="""# 直接呼叫上面定義的 size_spark_cluster
res = size_spark_cluster(10, 32, 128, pyspark=True)
for k, v in res.items():
    print(f"{k:42} = {v}")
""")

nb.exercise("""
**練習 2:平行度診斷**

某 job 總核心數 = 100,但你發現 `spark.sql.shuffle.partitions` 被設成 20。
(a) 這會造成什麼問題?(b) 你會怎麼設?(c) 如果反過來設成 50000 又會怎樣?
把分析寫下來。
""", starter="# (a)(b)(c) 你的分析\n")

nb.exercise("""
**練習 3:dynamic allocation 設定**

你要在 K8s 上為一個負載時高時低的作業開 dynamic allocation。
寫出你會設的 `--conf` 清單(含 min/max/initial、idle timeout、以及 K8s 沒有 ESS 時該開什麼)。
""", starter="""confs = [
    # "spark.dynamicAllocation.enabled=true",
    # ...
]
print("\\n".join("--conf " + c for c in confs))
""")

nb.note("把 executor sizing 的「留系統 → 5 核 → 算每節點 → 扣 driver → 分記憶體 → 抓 overhead」流程默寫一遍;再記下你遇過的 overhead / GC / shuffle.partitions 調校經驗。")

nb.md("""
## 📋 本課小抄

| 項目 | 重點 |
|------|------|
| executor.cores | 建議 **4~5**;= 同時可跑的 task 數;太多 GC/IO 差 |
| executor.memory | JVM heap;叢集實際要的 = memory + **memoryOverhead** |
| memoryOverhead | ~10%(≥384MB);**PySpark/K8s 抓 15~20%**,不然被 kill |
| sizing 流程 | 留系統(1核+1G)→ 每 executor 5 核 → 每節點幾個 → 扣 1 給 driver → 分記憶體 |
| default.parallelism | RDD 預設分區;≈ 總核心 × 2~3 |
| sql.shuffle.partitions | DataFrame shuffle 分區;≈ 總核心 × 2~3;每分區 ~100~200MB;AQE 會自動合併 |
| task/平行度 | task 數 = partition 數;同時可跑 = 總核心數 |
| fat vs thin | 兩端都不好;收斂在「~5 核、中等記憶體」 |
| dynamic allocation | enabled + min/max/initial + idleTimeout;需 **ESS** 或 K8s **shuffleTracking** |

## 📖 延伸閱讀
- Configuration(全參數):https://spark.apache.org/docs/latest/configuration.html
- Dynamic Resource Allocation:https://spark.apache.org/docs/latest/job-scheduling.html#dynamic-resource-allocation
- Tuning Spark:https://spark.apache.org/docs/latest/tuning.html
- 下一課:`24_troubleshooting` —— 配好資源後,出事時的系統性排障方法論。
""")

nb.save("../notebooks/23_resource_configuration.ipynb")
