# 教材撰寫規範(給所有產生器腳本作者)

本課程以「產生器腳本」方式撰寫每份 notebook:你寫一支 `build_notebooks/gen_XX_name.py`,
用 `nbhelper.NB` 建立 cell,最後 `.save("../notebooks/XX_name.ipynb")`。JSON 正確性由 nbhelper 保證。

## 語言與語氣
- **散文/說明一律用繁體中文**;技術名詞、API、關鍵字保留英文(如 `DataFrame`、`shuffle`、`AQE`)。
- 程式碼註解用繁體中文,精簡但點到重點。
- 語氣像資深工程師帶新人:講清楚「為什麼」與「什麼時候用/不用」,不只是語法。
- 目標讀者:想「精通」Spark、能獨立排障的人。深度優先,寧可多解釋。

## nbhelper API(務必只用這些)
```python
from nbhelper import NB
nb = NB(title="...")
nb.md("markdown 字串")        # 說明
nb.code("python 程式碼")       # 可執行 cell(outputs 留空,讓學習者自己跑)
nb.note("提示")               # 產生「我的筆記」空白區(給學習者手寫)
nb.exercise("題目 markdown", starter="# 起始碼")  # 題目 + 空白作答 cell
nb.divider("章節標題")
nb.save("../notebooks/XX_name.ipynb")
```

## 每份 notebook 的固定骨架
1. **標題 cell(md)**:`# 第 X 課:主題`,一句話定位。
2. **學習目標(md)**:條列 3–6 點「學完你能做到什麼」。
3. **先修/前置(md)**:需要先讀哪幾課、需要哪些資料檔。
4. **SparkSession 建立(code)**:用下方標準片段(單機教學不需 Java 叢集也能跑;無法本機跑的主題另註明)。
5. **概念深入(md + code 交錯)**:先講原理→給可跑範例→解讀輸出→指出踩坑。
6. **踩坑/最佳實務(md)**:用 `> ⚠️` 標註常見錯誤;適當加入「面試會問」。
7. **練習(exercise)+ 筆記區(note)**:至少 2–4 題,由淺到深。
8. **本課小抄(md)**:重點 API / 指令 / 決策表,方便日後速查。
9. **延伸閱讀(md)**:官方文件連結、關鍵字。

## 標準 SparkSession 片段(單機本機用)
每份需要 Spark 的 notebook,第一個 code cell 用這個(可依主題增減 config,並在註解說明為何調):
```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第X課")
    .master("local[*]")                       # 用本機所有核心模擬多 executor
    .config("spark.sql.shuffle.partitions", "8")   # 單機資料小,降低 shuffle 分區數
    .config("spark.sql.adaptive.enabled", "true")  # 開啟 AQE(第 3 階段會深入)
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark", spark.version, "| Spark UI:", spark.sparkContext.uiWebUrl)
```
> 注意:PySpark 需要 Java(JDK 17)。若學習者尚未安裝,第 00 課會教。無法本機跑的主題
> (Kafka、K8s、History Server 等)請以「可跑的本機模擬 + 真實指令 + 觀念」呈現,並用
> `> ℹ️ 本節為觀念/指令示範,標記 [不需執行] 的 cell 是給你在真實叢集上跑的。` 明確標示。

## 資料檔(全部已存在於 data/,相對路徑從 notebooks/ 出發為 `../data/...`)
- `../data/taxi_trips.csv`  類 NYC Taxi,**含髒資料**(缺值/負距離/離群 fare/重複/時間顛倒)→ 清洗練習
- `../data/zones.csv`       區域維度小表(60 列)→ broadcast join
- `../data/users.csv`       使用者維度(5000)
- `../data/transactions.csv` 交易事實表(20 萬)→ join/groupBy/window
- `../data/events.jsonl`    巢狀半結構化事件(3 萬)→ from_json / VARIANT / streaming 來源
- `../data/skewed_orders.csv` 訂單,key `'HOT'` 佔 ~70%(30 萬)→ data skew
- `../data/customers.csv`   對應維度(5001)
- `../data/many_small/*.csv` 200 個小檔 → small files problem

欄位定義見 `scripts/generate_data.py`。**不要**叫學習者去下載外部資料;一律用這些。

## 技術正確性要求(重要)
- 以 **Spark 4.x** 為基準說明(ANSI mode 預設開啟、VARIANT、SQL UDF、session variables、
  pipe syntax、collation、transformWithState、Spark Connect、Declarative Pipelines 等)。
- 若某語法是 4.x 才有、或行為在 4.0 改變,**明確標註版本**與升級影響。
- 範例程式要能實際執行(除了明確標 [不需執行] 的叢集/外部服務範例)。
- 解釋 `explain()`、Spark UI 時,描述「你會看到什麼、代表什麼」。

## 產出
- 檔名:`../notebooks/XX_snake_name.ipynb`(XX 為兩位數編號,見 README 對照表)。
- 產生器放 `build_notebooks/gen_XX_snake_name.py`。
- 寫完後可自行 `python3 gen_XX_...py` 驗證能產生且 `json.load` 通過。

## 篇幅
每份至少 25–45 個 cell,寧可完整。這是要「精通」的教材,不是速查表。
