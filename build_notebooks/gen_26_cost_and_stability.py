from nbhelper import NB

nb = NB(title="第 26 課:成本與穩定性(speculation / spot / external shuffle service)")

nb.md("""
# 第 26 課:成本與穩定性 💰🛡️

階段 5 的收尾:如何讓 Spark 作業**又便宜又穩**。在雲上跑 Spark,最大的省錢手段是 **spot instance**
(隨時可能被收回的機器,便宜 60~90%),但它會逼你正視「executor 隨時消失」的容錯問題。
這一課把 **speculative execution、spot 容錯、external shuffle service、成本優化、穩定性最佳實務**
一次講齊,並整理面試最愛問的兩題。

> ℹ️ 本課全是叢集/雲層級的觀念與設定,無法在單機真的觸發 spot 回收或 ESS。做法:觀念 + 真實 conf + 決策原則。
""")

nb.md("""
## 學習目標
- 理解 speculative execution 如何處理 straggler(慢節點),以及它對**非冪等操作**的風險。
- 說得出 spot/preemptible instance 的容錯策略:graceful decommission、shuffle 資料遷移、checkpoint。
- 理解 external shuffle service 是什麼、為何在 dynamic allocation / spot 下重要,以及 K8s 上的替代方案。
- 掌握成本優化的完整清單與穩定性最佳實務。
- 答得出兩個面試題:spot 上跑 Spark 要注意什麼?speculative execution 何時該關?
""")

nb.md("""
## 先修 / 前置
- 第 13 課(傾斜)、第 15 課(cache/checkpoint)、第 23 課(資源/dynamic allocation)、
  第 17 課(streaming/checkpoint)。
- 本課無可跑 cell,全為觀念與設定;重點是**決策原則**,不是語法。
""")

nb.md("""
## 1. Speculative Execution:對付 straggler(拖後腿的慢 task)

一個 stage 要等**最慢的 task** 完成才算結束。如果某個 task 因為節點壞、磁碟慢、資料稍多而變成
**straggler**,整個 stage 就被它拖住。Speculative execution 的做法:偵測到明顯落後的 task,
就在**另一個 executor 上再跑一份**,誰先完成就用誰的,另一份殺掉。

```python
# > ℹ️ 相關 conf(用 --conf 送)
spark.speculation                 true     # 開關(預設 false)
spark.speculation.interval        100ms    # 多久檢查一次有沒有 straggler
spark.speculation.multiplier      1.5      # 比中位數慢幾倍才算 straggler
spark.speculation.quantile        0.75     # 至少要有這比例的 task 完成才開始判斷
```

### 原理與風險
- **原理**:用「多花一點運算」換「不被單一慢 task 拖垮」。適合節點效能不均、偶發慢節點的環境。
- ⚠️ **風險 —— 非冪等副作用**:同一個 task 被跑兩次!如果 task 有**副作用**(寫外部系統、送訊息、
  非冪等 sink),就會**重複寫入 / 重複送**。例如:每個 task 呼叫外部 API 扣款、或 append 到非冪等的目的地。
- ⚠️ 也會**放大資源用量**:對本來就資源吃緊的 job,speculation 反而讓情況更糟。
""")

nb.md("""
### speculative execution 何時該關?(面試題)
- **該關**:task 有**非冪等副作用**(寫外部 DB/API、非冪等 sink);或 straggler 的根因是**資料傾斜**
  (再跑一份一樣慢,純浪費 —— 傾斜要用第 13 課的方法解,不是 speculation)。
- **可開**:純運算 + 冪等寫入(如寫 Parquet 到新目錄,用 output committer 保證原子性)、
  且環境有偶發慢節點(異質硬體、雲上鄰居吵鬧、spot 混用)。

> 💡 一句話:**speculation 解「慢節點」,不解「慢資料(傾斜)」;有副作用就別開。**
""")

nb.md("""
### 怎麼在 UI 認出 straggler vs 傾斜?
兩者症狀像(都是「某 task 特別久」),但根因與解法完全不同,務必分清:

| 觀察(Spark UI → Stages → task 分佈) | 判斷 | 解法 |
|------|------|------|
| 慢 task 的 **input/shuffle 資料量與其他相近**,但就是慢 | **straggler**(慢節點/壞碟) | speculative execution |
| 慢 task 的 **資料量遠大於其他**(如 100 倍) | **資料傾斜**(某 key 過大) | salting / AQE skew join(第 13 課),speculation 沒用 |

> 開了 speculation 卻沒變快?先回頭看是不是傾斜 —— 再跑一份一樣大的資料,當然一樣慢。
""")

nb.md("""
## 2. Spot / Preemptible Instance 的容錯

spot(AWS)/ preemptible(GCP)/ spot VM(Azure)= 雲商把閒置產能便宜租你,但**隨時可能收回**
(通常有短暫預告,如 AWS 的 2 分鐘)。省錢巨大,但你的 executor 會**無預警消失**。

### executor 消失的代價
- 上面正在跑的 task → 重跑(靠 lineage,還好)。
- 上面已算好的 **shuffle 檔** → 不見 → 下游 `FetchFailedException` → **重算上游 stage**(這才痛,連第 24 課的連鎖)。
- 上面的 **cache** → 失效 → 重算。

### 提高容錯的手段
| 手段 | 做什麼 | 對應設定 / 概念 |
|------|--------|-----------------|
| **Graceful decommission** | 收到收回預告時,讓 executor **優雅退場**:先把 shuffle/cache 資料**遷移**到別的 executor,再關 | Spark 3.1+;`spark.decommission.enabled` |
| **shuffle/cache 資料遷移** | decommission 時把 shuffle 檔與 cached block 搬走,避免重算 | `spark.storage.decommission.enabled`、`...shuffleBlocks.enabled`、`...rddBlocks.enabled` |
| **External Shuffle Service** | shuffle 資料由獨立服務保管,executor 走了資料還在(見第 3 節) | `spark.shuffle.service.enabled` |
| **checkpoint** | 把長 lineage / streaming 狀態落地,避免整條重算 | 第 15/17 課;streaming 必備 |
| **只把 spot 用在 executor** | driver / 關鍵元件用 on-demand,executor 用 spot | 混合部署策略 |
| **增加副本 / 提高 max** | dynamic allocation 下拉高上限,補上被收回的量 | 第 23 課 |

```properties
# > ℹ️ [不需執行] graceful decommission 相關(Spark 3.1+)
spark.decommission.enabled                         true
spark.storage.decommission.enabled                 true
spark.storage.decommission.shuffleBlocks.enabled   true
spark.storage.decommission.rddBlocks.enabled       true
```

> 💡 **graceful decommission(Spark 3.1+)** 是 spot 時代的關鍵特性:executor 被收回前,
> 主動把它身上的 shuffle 與 cache 資料遷移到存活的 executor,大幅減少「executor 一走就重算風暴」。
""")

nb.md("""
### decommission 的時間線(理解它為什麼能救 spot)

```
雲商發出「2 分鐘後收回」預告
        │  (K8s 送出 SIGTERM / node drain;YARN 送 decommission 訊號)
        ▼
Spark 把該 executor 標記為 decommissioning
        ├─ 不再派新 task 給它
        ├─ 把它身上的 shuffle block / cached RDD block 遷移到其他 executor
        └─ 正在跑的 task 盡量收尾
        │
        ▼
executor 乾淨退場 → 下游讀 shuffle 時去「新位置」拿,不觸發重算
```

關鍵:decommission 要在**收回預告的時間窗內完成遷移**。若 shuffle 資料太大、時間窗太短,
仍可能來不及 —— 這時 ESS / 遠端 shuffle service(下一節)是更徹底的解。
""")

nb.md("""
## 3. External Shuffle Service(ESS)

### 是什麼
一個**獨立於 executor**、常駐在每個節點上的服務,專門**保管 executor 產生的 shuffle 檔**。
下游要讀 shuffle 資料時,是向 ESS 要,而不是向產生它的 executor 要。

```
【沒有 ESS】executor A 寫 shuffle → executor B 直接跟 A 要
             A 掛了 → shuffle 資料沒了 → 重算
【有 ESS】  executor A 寫 shuffle → 交給節點上的 ESS 保管
             A 走了 → B 仍能跟 ESS 拿到資料 → 不用重算
```

### 為什麼在 dynamic allocation / spot 下重要
- **dynamic allocation**(第 23 課):executor 閒置會被**回收**。沒有 ESS,回收的 executor 上的 shuffle 就沒了。
  所以傳統 YARN/Standalone 上,**開 dynamic allocation 幾乎必須先開 ESS**。
- **spot**:executor 隨時被收回,道理相同 —— ESS 讓 shuffle 資料在 executor 消失後仍可用。

```properties
# > ℹ️ [不需執行]
spark.shuffle.service.enabled     true
spark.dynamicAllocation.enabled   true    # 兩者常一起開
```

### K8s 上的替代方案
K8s 目前**沒有標準的 per-node ESS**。替代:
- **Shuffle tracking**(`spark.dynamicAllocation.shuffleTracking.enabled=true`):
  Spark **不回收還持有 shuffle 資料的 executor**,直到 shuffle 不再需要 —— 用「不回收」換「不丟資料」。
- **Graceful decommission**(上一節):被收回前遷移 shuffle。
- **遠端 / 分離式 shuffle service** 概念(如 Apache Celeborn、雲商的 remote shuffle service):
  把 shuffle 資料寫到**獨立的遠端服務/儲存**,徹底和 executor 生命週期解耦,是 K8s + spot 大規模場景的方向。
""")

nb.md("""
## 4. 成本優化清單

| 手段 | 說明 | 連結課 |
|------|------|--------|
| **合理 sizing** | 別無腦開大;用公式配 executor,避免閒置浪費 | 第 23 課 |
| **AQE** | 自動合併小分區、動態選 join、處理傾斜,減少人工調校與浪費 | 第 11/13 課 |
| **spot / preemptible** | executor 用便宜的 spot(配好容錯) | 本課第 2 節 |
| **避免不必要 shuffle** | 減少 wide transformation;broadcast 小表取代 shuffle join | 第 01/12 課 |
| **cache 避免重算** | 多次使用的中間結果 cache;但別過度快取吃記憶體 | 第 15 課 |
| **資料格式與分區** | 用 Parquet(欄式、壓縮、pushdown);合理分區與 compaction 避免小檔 | 第 01/16 課 |
| **選對 instance 型別** | 記憶體密集 vs 運算密集;避免超規格 | 雲平台知識 |
| **autoscaling** | dynamic allocation + 叢集節點 autoscaling,閒時縮、忙時擴 | 第 23 課 |

> 💡 成本優化的順序:**先讓它跑對且穩 → 定位真正的瓶頸(第 24/25 課)→ 針對性優化**。
> 最貴的往往不是機器,而是「一個沒人管、天天重算、還跑錯的 pipeline」。
""")

nb.code("""
# 【本機可跑】粗估 spot vs on-demand 的成本差,並把「重算風險」量化進去
# (純算術,幫你把「省多少」與「重算損失」放在同一個天平上看)
def estimate_cost(num_exec, hours_per_run, runs_per_month,
                  on_demand_price, spot_discount=0.7,
                  spot_interrupt_rate=0.05, recompute_overhead=0.30):
    \"\"\"回傳 on-demand 與 spot(含重算損耗)的月成本估算。\"\"\"
    exec_hours = num_exec * hours_per_run * runs_per_month
    on_demand = exec_hours * on_demand_price
    spot_price = on_demand_price * (1 - spot_discount)
    # spot:基礎便宜,但被中斷的比例會帶來額外重算時數
    spot_base = exec_hours * spot_price
    recompute_penalty = spot_base * spot_interrupt_rate * recompute_overhead
    spot_total = spot_base + recompute_penalty
    return {
        "on_demand 月成本": round(on_demand, 2),
        "spot 月成本(含重算)": round(spot_total, 2),
        "省下": round(on_demand - spot_total, 2),
        "省下比例": f"{(1 - spot_total/on_demand)*100:.1f}%",
    }

# 例:30 個 executor、每次跑 0.67 小時(40 分)、每月 30 次、on-demand 每小時 $0.5
for k, v in estimate_cost(30, 0.67, 30, 0.5).items():
    print(f"  {k:22} = {v}")
print("\\n→ 就算把 5% 中斷造成的重算成本算進去,spot 通常仍大幅便宜;但前提是容錯做好(第 2 節)")
""")

nb.md("""
### spot 適用度決策(不是所有作業都該上 spot)

| 作業特性 | 適合 spot? | 理由 |
|----------|-----------|------|
| shuffle 輕、可快速重算 | ✅ 很適合 | executor 被收回損失小 |
| shuffle 極重、stage 很長 | ⚠️ 要配好容錯 | 重算風暴風險高,需 decommission + ESS/shuffleTracking |
| 有嚴格 SLA 的即時作業 | ❌ 謹慎 | 大量中斷會拖過 deadline;driver 尤其別放 spot |
| 一次性 / 可容忍重跑的批次 | ✅ 最適合 | 便宜、失敗重跑即可 |
| streaming 7x24 | ⚠️ 混合 | executor 可 spot(配 checkpoint),但要能容忍 batch 抖動 |

> 💡 通用策略:**driver 與少量 executor 用 on-demand 打底,其餘 executor 用 spot**,
> 兼顧穩定與省錢。
""")

nb.md("""
## 5. 穩定性最佳實務清單

- **重試策略**:task/stage 重試(`spark.task.maxFailures`,預設 4);排程層(Airflow)也設作業級重試與告警。
- **冪等寫入**:寫入設計成可安全重跑 —— 覆寫分區(overwrite partition)、用具原子性的 committer、
  或 Delta/Iceberg 的交易保證(第 20 課)。這樣重試/speculation 才不會產生重複資料。
- **checkpoint**:長 lineage 用 checkpoint 截斷;streaming **必須**有 checkpoint(保存 offset 與狀態,第 17 課)。
- **監控告警**:第 25 課的關鍵 metrics + 告警(batch duration、失敗率、GC、記憶體)。
- **資源上限**:dynamic allocation 設 `maxExecutors`、driver/executor 記憶體上限,避免單一作業拖垮整個叢集。
- **隔離**:重要作業用獨立 queue/namespace,別和實驗性作業搶資源。
""")

nb.md("""
### 冪等寫入為什麼是穩定性的地基

重試、speculation、spot 中斷,都會導致**同一段運算被執行多次**。如果寫入不是冪等的,
每次重跑就多一份資料 → 資料重複、下游全錯。冪等寫入的幾種做法:

- **覆寫分區**:`df.write.mode("overwrite").partitionBy("dt")...` 只覆寫當天分區,重跑結果一致。
  搭配 `spark.sql.sources.partitionOverwriteMode=dynamic` 只動有資料的分區。
- **交易表(Delta / Iceberg,第 20 課)**:`MERGE`(upsert)以 key 為準,重跑不會重複;
  寫入具原子性,失敗不會留半套資料。
- **確定性 output committer**:寫檔用具原子性的 committer,task 重試不會殘留半寫檔案。

> ⚠️ 反例:對非交易表用 `append` + 開 speculation → task 跑兩份 → **同一批資料 append 兩次**。
""")

nb.md("""
### checkpoint:截斷 lineage、保住 streaming 狀態

- **批次**:超長的轉換鏈(iterative 演算法、反覆 join)lineage 很長,一旦某 partition 遺失要從頭重算。
  `df.checkpoint()` 把中間結果**物化到可靠儲存**並截斷 lineage(第 15 課)。
- **streaming**:`checkpointLocation` **必備** —— 保存 offset(讀到哪)與狀態(聚合/join 的中間態),
  作業重啟才能 exactly-once 續跑(第 17 課)。

> ⚠️ checkpoint 目錄務必放**共享可靠儲存**(HDFS/S3),別放會隨 pod/node 消失的本機碟,
> 否則節點一沒,checkpoint 也沒了,等於沒做。
""")

nb.md("""
### 穩定性 vs 成本:一張決策心法

```
先問:這作業允許失敗重跑嗎?
  ├─ 是(一次性/可重跑批次)   → 大膽上 spot + dynamic allocation,省錢優先
  └─ 否(有 SLA / 即時性)     → driver 與打底 executor 用 on-demand,
                                 spot 只當「加速的額外算力」,並備妥 checkpoint + 告警
接著問:shuffle 重不重?
  ├─ 輕  → 重算便宜,容錯要求低
  └─ 重  → 必須 decommission + ESS/shuffleTracking,否則中斷就重算風暴
```

> 記住:**穩定性不是「不出事」,而是「出事能自動、正確地恢復」** —— 冪等 + checkpoint + 重試 + 監控告警,四件套。
""")

nb.md("""
## 6. 踩坑合輯(⚠️)

> ⚠️ **speculation 遇上非冪等操作**:task 被跑兩份,若 sink 非冪等(寫外部 API、append 到非交易表),
> 資料重複。有副作用的作業**先關 speculation**,或把寫入改成冪等。

> ⚠️ **spot 中斷造成 shuffle 重算風暴**:大量 executor 同時被收回,shuffle 資料連鎖遺失,
> 整個 job 反覆重算,反而更慢更貴。解:開 graceful decommission、ESS/shuffle tracking、
> driver 與部分 executor 用 on-demand 打底。

> ⚠️ **沒有 ESS 就開 dynamic allocation**(傳統 YARN):executor 被回收後 shuffle 沒了 → FetchFailed 連鎖。
> 開 dynamic allocation 前先確認 ESS(或 K8s 的 shuffleTracking)已就緒。

> ⚠️ **checkpoint 目錄設在會消失的本機碟**:節點/pod 一沒,checkpoint 也沒了。要放共享儲存(HDFS/S3)。
""")

nb.md("""
### 重試的兩個層級(別搞混)

| 層級 | 誰負責 | 設定 | 處理什麼 |
|------|--------|------|----------|
| **Spark 內部 task/stage 重試** | Spark scheduler | `spark.task.maxFailures`(預設 4)、`spark.stage.maxConsecutiveAttempts` | 個別 task 因暫時性錯誤失敗(executor 掛、暫時 IO) |
| **作業級(job)重試** | 排程器(Airflow/K8s Job) | DAG 的 retries、`backoffLimit` | 整個 spark-submit 失敗後重新提交,搭配告警 |

> 💡 兩層都要有:Spark 層吸收「task 級」抖動;排程層兜底「整個作業掛掉」。
> 但**作業級重試的前提是冪等寫入** —— 否則重跑一次多一份資料。
""")

nb.md("""
## 面試點速記
- **「spot 上跑 Spark 要注意什麼?」** → executor 隨時被收回 → shuffle/cache 遺失 → 重算風暴。
  對策:**graceful decommission(Spark 3.1+)遷移 shuffle/cache、ESS 或 K8s shuffleTracking、
  checkpoint、driver 用 on-demand、只把 executor 放 spot、dynamic allocation 拉高上限**。
- **「speculative execution 何時該關?」** → 有**非冪等副作用**(寫外部系統/非冪等 sink)時關;
  straggler 根因是**資料傾斜**時開了也沒用(要用 salting/AQE 解)。純運算 + 冪等寫入 + 偶發慢節點才適合開。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:該不該開 speculation?**

三個作業,各判斷是否該開 speculative execution,並說明理由:
1. 讀 Parquet、做聚合、寫到新的 Parquet 目錄(冪等),叢集混用 spot 有偶發慢節點。
2. 每個 task 呼叫外部支付 API 做扣款。
3. 一個 stage 有 1 個 task 因為 `'HOT'` key 佔 70% 資料而超慢(其餘正常)。
""", starter="# 1.\n# 2.\n# 3.\n")

nb.exercise("""
**練習 2:設計 spot 容錯配置**

你要在 K8s 上用 spot node 跑一個大型 shuffle-heavy 批次作業。
列出你會開的設定與策略(至少涵蓋:decommission、shuffle 資料處理、driver 放哪、dynamic allocation)。
""", starter="""confs = [
    # "spark.decommission.enabled=true",
    # ...
]
# 策略說明:
""")

nb.exercise("""
**練習 3:成本 vs 穩定性取捨**

一個每天跑的報表作業,目前用全 on-demand、固定 30 executor、跑 40 分鐘、很穩但貴。
提出一個「更省」的方案,並說明你為了省錢會承擔哪些風險、又用什麼手段把風險壓下來。
""", starter="# 你的方案 / 風險 / 緩解手段\n")

nb.note("把「spot 容錯五件事」與「speculation 何時該關」默寫成一頁;記下你實際遇過的 spot 中斷 / 重算風暴 / 非冪等重複寫入案例。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| speculative execution | `spark.speculation=true`;對付 straggler;⚠️ 非冪等副作用會重複、傾斜時無效 |
| speculation 何時關 | 有副作用 / 非冪等 sink;straggler 因傾斜 |
| spot 風險 | executor 無預警消失 → shuffle/cache 遺失 → 重算風暴 |
| graceful decommission | Spark 3.1+;退場前遷移 shuffle/cache;`spark.decommission.enabled` 等 |
| External Shuffle Service | 獨立保管 shuffle;dynamic allocation / spot 下重要;`spark.shuffle.service.enabled` |
| K8s 替代 | `shuffleTracking`(不回收持 shuffle 的 executor)、遠端 shuffle(Celeborn) |
| 成本優化 | sizing、AQE、spot、少 shuffle、cache、Parquet、autoscaling |
| 穩定性 | 重試、冪等寫入、checkpoint(streaming 必備)、監控告警、資源上限 |

## 📖 延伸閱讀
- Job Scheduling(dynamic allocation / ESS):https://spark.apache.org/docs/latest/job-scheduling.html
- Graceful Decommission / Configuration:https://spark.apache.org/docs/latest/configuration.html
- Running on Kubernetes(shuffle 相關):https://spark.apache.org/docs/latest/running-on-kubernetes.html
- Apache Celeborn(remote shuffle service):https://celeborn.apache.org/
- 🎉 恭喜完成階段 5!你已具備部署、資源配置、排障、監控、成本與穩定性的完整維運能力。
""")

nb.save("../notebooks/26_cost_and_stability.ipynb")
