from nbhelper import NB

nb = NB(title="第 12 課:Join 實體策略的選擇與強制指定")

nb.md("""
# 第 12 課:Join 實體策略的選擇與強制指定 🔗

Join 是資料工程最常見、也最容易「跑很久」的運算。你寫 `a.join(b, "key")` 只是**邏輯**描述,
Spark 的 Catalyst 優化器會替你挑一個**實體(physical)join 策略**去真正執行——而挑錯策略
(該廣播卻走 sort-merge、或不該廣播卻硬廣播),就是查詢慢、甚至 OOM 的頭號來源之一。

這一課我們把四種實體 join 策略拆開講清楚:各自**原理、成本、觸發條件**,然後學會用
`explain()` **判斷** Spark 現在用哪一種,再學會用 `F.broadcast()` 與 SQL hint **強制指定**。
這是效能調校階段最實用的一課,務必動手跑、動手看 Spark UI。
""")

nb.md("""
## 學習目標
- 說得出 Spark 四種實體 join 策略:**Broadcast Hash Join、Sort-Merge Join、Shuffle Hash Join、
  Broadcast Nested Loop Join / Cartesian**,各自原理與適用條件。
- 看懂 `explain()`,判斷目前查詢用的是哪一種 join(認得 `BroadcastHashJoin`、`SortMergeJoin`、`Exchange`、`Sort`)。
- 用 `spark.sql.autoBroadcastJoinThreshold` 控制自動廣播,並用 `F.broadcast()` / SQL hint **強制**指定策略。
- 理解 **AQE** 如何在執行期把 sort-merge 動態換成 broadcast。
- 說得出 broadcast join 的**前提與風險**、為什麼 sort-merge **需要 sort**、join key 的 **null** 行為與**笛卡兒積**的警訊。
""")

nb.md("""
## 先修 / 前置
- **第 01 課(分散式概念)**:partition、shuffle、narrow vs wide、`Exchange` = shuffle。
- **第 02 課(架構)**:Driver / Executor 分工、Job→Stage→Task。
- **AQE(自適應查詢執行)**:本課會用到,先有個印象即可,第 13 課深入。
- **資料檔**(相對 `notebooks/` 的路徑):
  - `../data/zones.csv`(60 列小維度表)→ 適合 broadcast。
  - `../data/taxi_trips.csv`(約 6 萬列,`pickup_zone`/`dropoff_zone` 對應 `zones.zone_id`)。
  - `../data/users.csv`(5000)、`../data/transactions.csv`(20 萬,`user_id` 對應 `users.user_id`)→ 示範大對中/大對大。
- 全程請開著 **Spark UI(http://localhost:4040)**,尤其 **SQL / DataFrame** 分頁,看 join 節點類型。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第12課")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")       # 單機資料小,降低 shuffle 分區數
    .config("spark.sql.adaptive.enabled", "true")      # 開啟 AQE(本課會示範它換 join 策略)
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl)
""")

nb.divider("一、四種實體 Join 策略總覽")

nb.md("""
## 邏輯 join vs 實體 join

你寫的 `df1.join(df2, "key")` 是**邏輯運算**(logical join)。Catalyst 在產生實體計畫時,
會根據**表的大小估計、join 型別(等值/非等值)、hint、設定**,替這個邏輯 join 選一個**實體算子**:

| 實體策略 | 原理 | 需要 shuffle? | 成本 | 觸發條件(等值 join) |
|----------|------|:---:|------|------|
| **Broadcast Hash Join (BHJ)** | 把**小表**整份廣播到每個 executor,在本地建 hash table,大表逐列探測 | ❌ 大表不 shuffle | 最低(小表夠小時) | 一邊估計 < `autoBroadcastJoinThreshold`(預設 10MB),或有 `BROADCAST` hint |
| **Sort-Merge Join (SMJ)** | 兩表都依 key **shuffle** 到同分區,各自 **sort**,再像拉鍊般 merge | ✅ 兩邊都 shuffle+sort | 高(兩次 Exchange + 兩次 Sort) | 大對大、且 `preferSortMergeJoin=true`(預設)時的預設策略 |
| **Shuffle Hash Join (SHJ)** | 兩表都依 key shuffle,但**不 sort**;較小一邊在每個分區建 hash table | ✅ 兩邊都 shuffle(不 sort) | 中(省了 sort,但建 hash table 吃記憶體) | `preferSortMergeJoin=false`,或一邊夠小能建 hash、或有 `SHUFFLE_HASH` hint |
| **Broadcast Nested Loop Join (BNLJ) / Cartesian** | 巢狀雙迴圈逐對比對;無等值 key 時的退路 | 視情況 | **極高(O(n·m))** | **非等值** join、或**沒有 join 條件**(笛卡兒積) |

> 記住三句話:
> - **小表 + 大表 → Broadcast Hash Join**(避免大表 shuffle,最快)。
> - **大表 + 大表 → Sort-Merge Join**(預設、穩健)。
> - **非等值 / 無 key → Nested Loop / Cartesian**(要非常小心,通常是效能地雷)。
""")

nb.code("""
# 先把四份資料讀進來(CSV,推斷 schema)
def read_csv(path):
    return (spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(path))

zones = read_csv("../data/zones.csv")            # 60 列,小維度
trips = read_csv("../data/taxi_trips.csv")       # ~6 萬,pickup_zone/dropoff_zone -> zones.zone_id
users = read_csv("../data/users.csv")            # 5000
txns  = read_csv("../data/transactions.csv")     # 20 萬,user_id -> users.user_id

for name, df in [("zones", zones), ("trips", trips), ("users", users), ("txns", txns)]:
    print(f"{name:6s} rows={df.count():>7,}  cols={len(df.columns)}")
""")

nb.divider("二、Broadcast Hash Join:小表廣播,大表不動")

nb.md("""
## 2.1 原理

Broadcast Hash Join 的核心洞見:**shuffle 很貴,但如果一邊表夠小,乾脆整份複製給每個 executor**,
這樣大表的每個分區都能在**本地**完成 join,大表**完全不需要 shuffle**。

流程:
1. Driver 把小表 `collect` 回來(所以小表不能太大,否則 driver OOM)。
2. 透過 **BroadcastExchange** 把它送到每個 executor,在本地記憶體建成 hash table。
3. 大表**原地不動**,每個分區的每一列拿 key 去 hash table 探測(probe)。

在 `explain()` 裡你會看到 **`BroadcastHashJoin`** 加上一個 **`BroadcastExchange`**(小表那側),
而且**沒有**針對大表的 `Exchange`。這就是它快的原因。
""")

nb.md("""
## 2.2 `autoBroadcastJoinThreshold`:自動廣播的門檻

Spark 會**自動**把「估計大小 < 門檻」的一邊廣播。這個門檻由
`spark.sql.autoBroadcastJoinThreshold` 控制,**預設 10MB(= 10485760 bytes)**。

- 設為 `-1` 會**完全關閉**自動廣播(常用來示範/強迫走 sort-merge)。
- 注意「估計大小」很關鍵:CSV **沒有內建統計**,Spark 只能用檔案大小之類的粗估,常常**不準**——
  這是「autoBroadcast 沒生效」最常見的原因(踩坑那節會細講)。
""")

nb.code("""
# 印出目前的自動廣播門檻。注意:Spark 4.x 這個值回傳時會帶單位字尾(例如 '10485760b'),
# 所以「不能」直接 int(thr) —— 用 Spark 內建的 byteString 解析工具換算成 bytes 才安全。
thr = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
print("autoBroadcastJoinThreshold =", thr)
bytes_val = spark._jvm.org.apache.spark.network.util.JavaUtils.byteStringAsBytes(thr)
print("換算 =", bytes_val / 1024 / 1024, "MB")   # 預設 10.0 MB
print("preferSortMergeJoin =", spark.conf.get("spark.sql.join.preferSortMergeJoin"))
""")

nb.code("""
# 示範:小表 zones join 大表 trips。zones 很小,Spark 應該自動選 Broadcast Hash Join
joined = trips.join(zones, trips.pickup_zone == zones.zone_id, "inner")

print("=== explain():找 BroadcastHashJoin + BroadcastExchange,且大表(trips)沒有 Exchange ===")
joined.explain()   # 預設 mode 顯示實體計畫
""")

nb.md("""
### 看懂上面的計畫
- 出現 **`BroadcastHashJoin`** → 確認走的是廣播 join。
- 小表(`zones`)那一側上面會有 **`BroadcastExchange HashedRelationBroadcastMode`** → 這就是把小表送出去。
- 大表(`trips`)那一側**沒有 `Exchange`** → 它完全不 shuffle,原地被探測。
- 這是「小 join 大」的理想型態。去 **Spark UI → SQL 分頁**跑一次會看到 join 節點標成 `BroadcastHashJoin`。
""")

nb.code("""
# 用 F.broadcast() 明確強制廣播某一側(即使估計大小超過門檻,也會嘗試廣播)
# 這是最可靠的「我就是要廣播這張表」寫法,不依賴大小估計是否準確
forced = txns.join(F.broadcast(users), "user_id", "inner")

print("=== 用 F.broadcast(users) 強制廣播:users 這側應出現 BroadcastExchange ===")
forced.explain()
# 觸發一次執行,好去 UI 看
print("join 後筆數:", forced.count())
""")

nb.md("""
> 💡 `F.broadcast(df)` 是一個 **hint**,不是命令:如果那張表大到 driver 收不回來,Spark 仍可能放棄廣播。
> 但在絕大多數「我明知這是小維度表」的情況,它比依賴自動估計可靠得多。
""")

nb.divider("三、Sort-Merge Join:大對大的預設")

nb.md("""
## 3.1 原理:為什麼要 shuffle + sort?

當兩張表**都很大**、都無法廣播時,Spark 預設走 **Sort-Merge Join**:

1. **Shuffle(Exchange)**:兩張表都依 join key 做 hash 重分區,保證「相同 key 一定落在同一個分區」。
2. **Sort**:每個分區內,兩張表都依 key **排序**。
3. **Merge**:因為兩邊都排好序了,用兩個指標像拉鍊(zipper)一樣往下掃,key 相等就輸出。

**為什麼一定要 sort?** 因為 merge 階段靠「兩邊都有序」才能用單次線性掃描完成比對——
指標只往前走、不回頭,不需要把整個分區載入記憶體建 hash table。這讓 SMJ 對**大分區更穩健**
(不像 hash join 要把一邊整個塞進記憶體),代價就是多了排序成本。

在 `explain()` 裡的招牌組合是:**`SortMergeJoin`** + **兩個 `Exchange hashpartitioning`** + **兩個 `Sort`**。
""")

nb.code("""
# 關閉自動廣播(設 -1),強迫 users join transactions 走 sort-merge
# 用 spark.conf.set 動態調整,示範完再改回來
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
print("已關閉自動廣播:", spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))

smj = txns.join(users, "user_id", "inner")
print("\\n=== explain():應看到 SortMergeJoin + 兩個 Exchange + 兩個 Sort ===")
smj.explain()
""")

nb.code("""
# 實際執行一次,再去 Spark UI 的 SQL 分頁看:join 節點會標成 SortMergeJoin,
# 上游會有兩個 Exchange(shuffle)與兩個 Sort
print("sort-merge join 後筆數:", smj.count())
print("去 UI 看 SQL 分頁的 join 節點類型:", spark.sparkContext.uiWebUrl)
""")

nb.code("""
# 還原門檻,避免影響後續示範
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
print("已還原 autoBroadcastJoinThreshold =", spark.conf.get("spark.sql.autoBroadcastJoinThreshold"))
""")

nb.md("""
> ⚠️ **重點對照**:同樣是 `txns.join(users, ...)`,把門檻設 `-1` 就從 BHJ 變成 SMJ。
> 這證明「策略是可切換的」——你不是被動接受 Spark 的選擇,而是可以主導它。
""")

nb.divider("四、Shuffle Hash Join:何時被選中")

nb.md("""
## 4.1 原理與觸發條件

**Shuffle Hash Join** 介於前兩者之間:像 SMJ 一樣**兩邊都 shuffle**(依 key 重分區),
但**不做 sort**——而是在每個分區裡,拿**較小的一邊**建 hash table,較大的一邊探測。

- 省掉了 sort 的成本,理論上比 SMJ 快。
- 但要把一邊整個分區塞進記憶體建 hash table,**分區太大就容易 OOM**——這也是 Spark 預設
  偏好 SMJ 的原因(SMJ 更穩健)。

**什麼時候會被選中?**
- `spark.sql.join.preferSortMergeJoin` = `false`(預設 `true`,所以平常不會選它),**且**
- 一邊估計夠小(能安全建 hash table)、但又沒小到能廣播;
- 或你明確下 **`SHUFFLE_HASH`** hint。
""")

nb.code("""
# 用 SHUFFLE_HASH hint 強制走 shuffle hash join(DataFrame 的 .hint() 寫法)
# 注意:hint 是「建議」,若不滿足條件 Spark 仍可能改用別的策略
shj = txns.join(users.hint("SHUFFLE_HASH"), "user_id", "inner")
print("=== 帶 SHUFFLE_HASH hint 的 explain():留意是否出現 ShuffledHashJoin ===")
shj.explain()
""")

nb.md("""
> ℹ️ 在單機小資料上,Spark 有時仍會覆蓋 hint(例如發現可以廣播就直接廣播)。
> hint 的**優先順序**大致是:`BROADCAST` > `MERGE`(sort-merge) > `SHUFFLE_HASH` > `SHUFFLE_REPLICATE_NL`。
> 若同一 join 兩側都下了不同 hint,Spark 會依此順序取捨。
""")

nb.divider("五、判斷與強制指定:explain() 與 hint")

nb.md("""
## 5.1 如何用 `explain()` 判斷目前是哪種 join

把計畫裡的 join 節點名稱對應到策略:

| 計畫裡看到 | 實體策略 |
|------|------|
| `BroadcastHashJoin` + `BroadcastExchange` | Broadcast Hash Join |
| `SortMergeJoin` + 兩個 `Exchange` + 兩個 `Sort` | Sort-Merge Join |
| `ShuffledHashJoin` + 兩個 `Exchange`(無 `Sort`) | Shuffle Hash Join |
| `BroadcastNestedLoopJoin` 或 `CartesianProduct` | Nested Loop / 笛卡兒積(警訊!) |

`explain()` 可帶 mode:`explain("formatted")` 會分節列出每個節點細節(推薦排障用);
`explain(True)` 會印出 parsed / analyzed / optimized / physical 四種計畫。
""")

nb.code("""
# explain("formatted"):更清楚地列出每個實體節點,適合仔細判讀 join 型別
trips.join(zones, trips.pickup_zone == zones.zone_id).explain("formatted")
""")

nb.md("""
## 5.2 強制指定:DataFrame API 與 SQL hint

**DataFrame 寫法**
- `F.broadcast(df)`:強制廣播 `df`(最常用)。
- `df.hint("MERGE")` / `df.hint("SHUFFLE_HASH")` / `df.hint("SHUFFLE_REPLICATE_NL")`:指定其他策略。

**SQL 寫法**(在 `SELECT` 後用 `/*+ ... */` 註解式 hint)
- `/*+ BROADCAST(t) */` — 廣播 join(別名 `BROADCASTJOIN`、`MAPJOIN`)。
- `/*+ MERGE(t) */` — 強制 sort-merge。
- `/*+ SHUFFLE_HASH(t) */` — 強制 shuffle hash。
- `/*+ SHUFFLE_REPLICATE_NL(t) */` — 強制 shuffle-and-replicate nested loop(笛卡兒式)。
""")

nb.code("""
# 註冊臨時檢視表,用 spark.sql + hint 示範
trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")

sql_bhj = spark.sql('''
    SELECT /*+ BROADCAST(z) */ t.trip_id, t.pickup_zone, z.zone_name, z.borough
    FROM trips t
    JOIN zones z ON t.pickup_zone = z.zone_id
''')
print("=== SQL /*+ BROADCAST(z) */:應看到 BroadcastHashJoin ===")
sql_bhj.explain()
print("筆數:", sql_bhj.count())
""")

nb.code("""
# 對照:用 /*+ MERGE(z) */ 強制走 sort-merge(即使 zones 很小)
sql_smj = spark.sql('''
    SELECT /*+ MERGE(z) */ t.trip_id, z.zone_name
    FROM trips t
    JOIN zones z ON t.pickup_zone = z.zone_id
''')
print("=== SQL /*+ MERGE(z) */:應看到 SortMergeJoin + Exchange + Sort ===")
sql_smj.explain()
""")

nb.divider("六、AQE:執行期把 Sort-Merge 換成 Broadcast")

nb.md("""
## 6.1 為什麼需要 AQE 來換 join?

前面說過:CSV 沒有可靠統計,Catalyst 在**計畫階段**的大小估計常常不準,可能該廣播的沒廣播、
硬走了昂貴的 sort-merge。**AQE(Adaptive Query Execution,自適應查詢執行)**解決這件事:

- 它讓 Spark 先跑完上游的 shuffle,拿到**真實的 shuffle 統計(runtime statistics)**,
  再回頭**動態調整**執行計畫。
- 其中一項就是 **`spark.sql.adaptive.autoBroadcastJoinThreshold`**:如果執行期發現某一邊
  shuffle 後的**實際大小**小於門檻,AQE 會把原本的 **Sort-Merge Join 換成 Broadcast Hash Join**,
  省掉後續昂貴的排序合併。

在 `explain()` 裡,開了 AQE 的計畫最上層會包一個 **`AdaptiveSparkPlan isFinalPlan=false`**——
表示「這只是初始計畫,執行時可能會變」。**執行後**再看 UI 的 SQL 分頁,計畫會定型
(`isFinalPlan=true`),你才會看到 AQE 實際換成的策略。
""")

nb.code("""
# 觀察 AQE 標記:計畫最上層的 AdaptiveSparkPlan
# 執行「前」isFinalPlan=false(還沒拿到 runtime 統計)
aqe_df = txns.join(users, "user_id", "inner").groupBy("tier").agg(F.sum("amount").alias("total"))
print("=== 執行前:注意最上層 AdaptiveSparkPlan isFinalPlan=false ===")
aqe_df.explain()
""")

nb.code("""
# 執行「後」計畫定型:去 UI 的 SQL 分頁看這個查詢的最終計畫(isFinalPlan=true)
# AQE 可能已把某些 SortMergeJoin 換成 BroadcastHashJoin,或合併了小分區
aqe_df.show()
print("去 UI 看最終計畫(isFinalPlan=true),對照它實際選了哪種 join:", spark.sparkContext.uiWebUrl)

# 注意:這個 config 是 byte 型別。conf.get 的第二個參數是「找不到時的預設值」,
# 而 Spark 會嘗試把它當 byte 字串解析 —— 所以千萬別傳中文說明字串當預設(會 NumberFormatException)。
# 正確做法:不給預設(未設時回傳 None),自己判斷。
adaptive_thr = spark.conf.get("spark.sql.adaptive.autoBroadcastJoinThreshold")
print("AQE 的執行期廣播門檻 =", adaptive_thr if adaptive_thr is not None else "(未設,沿用一般 autoBroadcastJoinThreshold)")
""")

nb.divider("七、join key 的 null、笛卡兒積與 shuffle")

nb.md("""
## 7.1 join key 的 null 行為

SQL 語意下 **`NULL != NULL`**:等值 join 時,key 為 `null` 的列**無法**和任何一邊相等,
在 inner join 中會被**丟棄**,在 outer join 中則會保留該側但對面補 `null`。

- 這常導致「筆數對不上」的困惑:上游有髒資料讓 key 變 `null`,inner join 後就默默少了一批。
- 若你**真的**想讓 null 互相匹配(例如做去重比對),用 **null-safe 等值運算子 `<=>`**
  (PySpark:`df1["k"].eqNullSafe(df2["k"])`)。
- 另外要小心:大量 `null` key 的列在 shuffle 時會**全部落到同一個分區**,造成資料傾斜
  (第 14 課的 skew 專題會深入)。
""")

nb.code("""
# 示範 null key 的行為差異
left = spark.createDataFrame([(1, "a"), (2, "b"), (None, "c")], ["k", "lv"])
right = spark.createDataFrame([(1, "x"), (None, "y")], ["k", "rv"])

print("=== inner join(普通等值):null 不相等,(None,'c') 與 (None,'y') 都被丟掉 ===")
left.join(right, "k", "inner").show()

print("=== null-safe 等值 <=>:null 視為相等,兩個 None 會 join 起來 ===")
left.join(right, left["k"].eqNullSafe(right["k"])).show()
""")

nb.md("""
## 7.2 笛卡兒積 / Nested Loop 的警訊

當 join **沒有等值條件**(例如 `on` 是不等式,或根本忘了寫 join 條件),Spark 無法用 hash/sort
把 key 對齊,只能退回 **Broadcast Nested Loop Join** 或 **CartesianProduct**——這是 O(n·m) 的
雙迴圈,資料一大就會**爆炸**(兩張 10 萬列的表相乘就是 100 億列)。

看到 `explain()` 出現 `CartesianProduct` 或 `BroadcastNestedLoopJoin`,**先停下來檢查是不是漏寫了 join 條件**。
""")

nb.code("""
# 故意做一個非等值 join,看它退化成 nested loop / cartesian
# (限制筆數避免真的跑爆;這裡只看計畫)
small_a = trips.limit(100).select("trip_id", "trip_distance")
small_b = zones.select("zone_id", "zone_name")

# 非等值條件(trip_distance > zone_id),無法走 hash/sort join
cross = small_a.join(small_b, small_a.trip_distance > small_b.zone_id)
print("=== 非等值 join 的 explain():留意 BroadcastNestedLoopJoin ===")
cross.explain()
""")

nb.md("""
> ⚠️ `spark.sql.crossJoin.enabled` 在新版預設允許明確的 `crossJoin()`,但**隱式**笛卡兒積
> (漏寫條件)通常會報錯或極慢。真的需要跨積時,請用明確的 `df1.crossJoin(df2)` 表達意圖,
> 讓讀程式的人知道這是故意的。
""")

nb.divider("八、踩坑與面試點")

nb.md("""
## 常見踩坑(> ⚠️)

> ⚠️ **廣播太大的表 → driver 收集 + executor OOM**
> `F.broadcast()` 會先把該表 `collect` 回 driver,再送到每個 executor 的記憶體。表一大,
> driver 先 OOM;就算收得回來,每個 executor 都存一份副本也會吃爆記憶體。**只廣播真正的小維度表**
> (幾 MB ~ 幾十 MB 上限),別對大事實表 `broadcast()`。

> ⚠️ **autoBroadcast 沒生效(統計不準)**
> CSV/JSON **沒有內建統計**,Spark 對大小的估計常常過大或過小,導致「明明是小表卻沒被廣播」。
> 解法:(1) 轉成 **Parquet**(內含統計);(2) 對 Hive/Catalog 表跑 **`ANALYZE TABLE t COMPUTE STATISTICS`**
> 產生可靠 `sizeInBytes`;(3) 不想靠估計就直接 `F.broadcast()` 強制。

> ⚠️ **對已 join 完的結果重複 join / 反覆展開**
> 把一個已經 join 過、放大了列數的中間結果再拿去 join,或在迴圈裡反覆 join,會讓 shuffle 量
> 指數成長。先想清楚 join 的**基數(cardinality)**:一對多會放大列數,多對多更可怕。
> 需要時先 `cache()` 或先聚合縮小,再 join。

> ⚠️ **join 造成的 shuffle 被忽略**
> 除了 BHJ,其他 join 都要 shuffle。連續好幾個 join 就是連續好幾次 shuffle+stage。
> 用 `explain()` 數 `Exchange`,別讓一個查詢裡塞滿不必要的重分區。
""")

nb.md("""
## 面試會問 💬

- **三種 join(BHJ / SMJ / SHJ)怎麼選?**
  一邊夠小(能廣播)→ BHJ,大表免 shuffle,最快;兩邊都大 → SMJ(預設、穩健);
  想省 sort 又能把一邊塞進記憶體 → SHJ(需 `preferSortMergeJoin=false` 或 hint)。

- **Broadcast join 的前提與風險?**
  前提:被廣播的一邊**夠小**(< 門檻,約 10MB 級,實務上幾十 MB 內)。
  風險:表太大 → driver collect OOM、executor 記憶體被副本吃爆;統計不準導致誤判該不該廣播。

- **為什麼 sort-merge 需要 sort?**
  merge 階段靠「兩邊都有序」才能用單次線性掃描(指標只往前)完成比對,不必把整個分區
  載入記憶體建 hash table,因此對大分區更穩健、更省記憶體,代價是排序成本。

- **AQE 怎麼幫 join?**
  執行期拿到真實 shuffle 統計後,若一邊實際小於門檻,會把 SortMergeJoin **動態換成** BroadcastHashJoin,
  並可合併過小的 shuffle 分區。

- **join 後筆數變少 / 變多為什麼?**
  變少:inner join 丟掉 null key 或不匹配列;變多:一對多 / 多對多放大了列數(基數問題)。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:用 / 不用 broadcast hint,比較 explain 與 UI**

對 `taxi_trips` join `zones`(`pickup_zone = zone_id`)做兩個版本:
1. 先把 `spark.sql.autoBroadcastJoinThreshold` 設成 `-1`,不加任何 hint,`.explain()` 看是哪種 join。
2. 再用 `F.broadcast(zones)` 強制廣播,`.explain()` 對照。

兩個版本各 `.count()` 執行一次,去 Spark UI 的 **SQL 分頁**比較:
- join 節點的類型(`SortMergeJoin` vs `BroadcastHashJoin`)有什麼不同?
- 有幾個 `Exchange`?哪個版本比較快?為什麼?

做完記得把門檻設回 `10*1024*1024`。
""", starter="""# 提示:
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
# v1 = trips.join(zones, trips.pickup_zone == zones.zone_id); v1.explain(); v1.count()
# v2 = trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id); v2.explain(); v2.count()
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10*1024*1024)
""")

nb.exercise("""
**練習 2:找出一個查詢預設用哪種 join**

不加任何 hint、維持預設門檻,對 `transactions` join `users`(`user_id`)後,
再 `groupBy("country").agg(F.avg("amount"))`。

用 `.explain("formatted")` 找出這個 join **預設**用哪種策略?
接著把門檻設 `-1` 再看一次,策略變了嗎?說明為什麼(提示:users 的估計大小 vs 10MB)。
""", starter="""# df = txns.join(users, "user_id").groupBy("country").agg(F.avg("amount"))
# df.explain("formatted")
""")

nb.exercise("""
**練習 3:SQL hint 三連發**

用 `spark.sql` 對同一個 `trips JOIN zones` 查詢,分別加上
`/*+ BROADCAST(z) */`、`/*+ MERGE(z) */`、`/*+ SHUFFLE_HASH(z) */`,
各印一次 `.explain()`。哪些 hint 真的生效了?哪些被 Spark 覆蓋(還原成別的策略)?
想一想:為什麼在這麼小的資料上,`BROADCAST` 幾乎總是勝出?
""", starter="""# spark.sql("SELECT /*+ BROADCAST(z) */ ... FROM trips t JOIN zones z ON ...").explain()
""")

nb.note("把「四種 join 各自的招牌 explain 關鍵字」「什麼情況該強制廣播」「autoBroadcast 為何在 CSV 上不可靠」用自己的話寫下來。")

nb.md("""
## 📋 本課小抄

| 策略 | explain 關鍵字 | 何時用 | 風險 |
|------|------|------|------|
| Broadcast Hash Join | `BroadcastHashJoin` + `BroadcastExchange` | 一邊 < 門檻(小維度表) | 表太大 → driver/executor OOM |
| Sort-Merge Join | `SortMergeJoin` + 2×`Exchange` + 2×`Sort` | 大對大(預設) | 兩次 shuffle + 排序成本 |
| Shuffle Hash Join | `ShuffledHashJoin` + 2×`Exchange`(無 Sort) | `preferSortMergeJoin=false` 或 hint | 建 hash table 吃記憶體 |
| Nested Loop / Cartesian | `BroadcastNestedLoopJoin` / `CartesianProduct` | 非等值 / 無 key | O(n·m) 爆炸 |

| 需求 | 做法 |
|------|------|
| 看目前用哪種 join | `df.explain()` / `df.explain("formatted")` |
| 印自動廣播門檻 | `spark.conf.get("spark.sql.autoBroadcastJoinThreshold")`(預設 10485760) |
| 關閉自動廣播 | `spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)` |
| 強制廣播(DF) | `F.broadcast(df)` |
| 強制策略(DF hint) | `df.hint("MERGE")` / `"SHUFFLE_HASH"` / `"SHUFFLE_REPLICATE_NL"` |
| 強制策略(SQL hint) | `/*+ BROADCAST(t) */`、`/*+ MERGE(t) */`、`/*+ SHUFFLE_HASH(t) */`、`/*+ SHUFFLE_REPLICATE_NL(t) */` |
| null-safe join | `df1["k"].eqNullSafe(df2["k"])`(`<=>`) |
| 讓統計可靠 | 轉 Parquet,或 `ANALYZE TABLE t COMPUTE STATISTICS` |

## 📖 延伸閱讀
- Performance Tuning(含 join hints):https://spark.apache.org/docs/latest/sql-performance-tuning.html
- SQL Join Hints:https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html
- Adaptive Query Execution:https://spark.apache.org/docs/latest/sql-performance-tuning.html#adaptive-query-execution
- 下一課:`13_aqe_deep_dive` —— AQE 如何動態合併分區、處理 skew、切換 join。
""")

nb.save("../notebooks/12_join_strategies.ipynb")
