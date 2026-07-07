from nbhelper import NB

nb = NB(title="第 00 課:安裝與環境設定")

nb.md("""
# 第 00 課:安裝與環境設定 🛠️

歡迎來到 Spark 精通之路。這一課把環境架好,並跑出你的**第一個 Spark 程式**。
Spark 是用 Scala 寫的、跑在 JVM 上,所以 PySpark 只是「Python 端的門面」——因此**一定要有 Java**。
""")

nb.md("""
## 學習目標
- 了解 PySpark 的執行需求(為什麼要 Java)。
- 安裝 JDK 17、PySpark 4.x、Jupyter。
- 建立第一個 `SparkSession`,確認能跑。
- 認識 Spark UI(`http://localhost:4040`),之後排障全靠它。
- 知道單機 `local[*]` 模式在學什麼、和真實叢集差在哪。
""")

nb.md("""
## 為什麼需要 Java?(先建立正確心智模型)

```
你的 Python 程式 (PySpark)
        │  透過 Py4J / Spark Connect 溝通
        ▼
   JVM 上的 Spark 引擎  ←── 真正做事的地方(Catalyst、Tungsten、排程、shuffle)
        │
        ▼
   Executors(也是 JVM 行程)在多核心/多機上平行運算
```

- **PySpark 不是純 Python**:DataFrame 運算最終編譯成 JVM 上的執行計畫。
- 因此環境需求是:**JDK(Java)+ Python + pyspark 套件**。
- Spark 4.x 建議 **JDK 17**(或 21)。JDK 8/11 已逐步淘汰。
""")

nb.md("""
## 兩條路線:先選一條 🛣️

| | 路線 A:Docker(推薦,零污染) | 路線 B:本機安裝 |
|---|---|---|
| 你要裝什麼 | 只裝 Docker Desktop | JDK 17 + Python venv + pyspark |
| 環境一致性 | 全世界都一樣、可重現 | 依你的機器而異 |
| 對本機的影響 | 幾乎沒有(都在容器裡) | 會裝 Java、改 PATH/JAVA_HOME |
| 適合 | 想乾淨、想快速開始、Kafka/Delta 都要玩 | 想深入掌控本機環境 |
| 缺點 | 需要先裝 Docker、映像檔要下載 | 版本雷、JAVA_HOME 設定雷 |

> 建議:**先用路線 A 快速跑起來**;等你想深入研究本機除錯,再依路線 B 裝一套。
> 下面先講路線 A(Docker),接著才是路線 B(本機)。兩者最後都會得到「能跑 PySpark 4.x 的 Jupyter」。

---

## 🅰️ 路線 A:用 Docker(推薦)

本課程附了現成的 `docker/` 設定,幫你把 **JDK 17 + PySpark 4.0 + JupyterLab** 一次備齊。

**前置**:安裝並啟動 [Docker Desktop](https://www.docker.com/products/docker-desktop/)(`docker --version` 能跑就 OK)。

**啟動(在專案根目錄的 `docker/` 資料夾裡執行):**
```bash
cd docker
docker compose up --build        # 第一次:建置映像並啟動(會下載/安裝套件,約幾分鐘)
# 之後只要:docker compose up
```

啟動後開瀏覽器:
- **JupyterLab**:http://localhost:18888/lab?token=spark
- **Spark UI**(跑 job 時):http://localhost:4040

**運作方式**(重要):
- 專案整個資料夾被掛載進容器的 `/home/work`,所以你在 Jupyter 裡改的 notebook、寫的筆記,
  **都會直接存回你本機的檔案**,不會因為關掉容器而消失。
- `notebooks/` 裡 `../data/...` 的相對路徑照常可用(因為整包一起掛進去)。
- Spark 以 `local[*]` 在容器內跑,`JAVA_HOME` 已在映像內設好,**你完全不用管 Java**。

**要玩第 19 課的 Kafka?** 加上 profile 一起啟動:
```bash
docker compose --profile kafka up --build
# notebook 內用 bootstrap.servers = "kafka:9092" 連線(容器間網路)
```

**收工:**
```bash
docker compose down              # 停止並移除容器(你的 notebook 檔案都還在本機)
```

> 選了路線 A 的話,**下面的「步驟 1~5」本機安裝可以跳過**,直接從「步驟 3」的 SparkSession 觀念往下讀
> (那些程式在容器的 Jupyter 裡一樣跑)。想了解本機怎麼裝、或不想用 Docker,才需要看路線 B。

---

## 🅱️ 路線 B:本機安裝

### 步驟 1:安裝 JDK 17

> 下面是 shell 指令,**不是** Python。你可以在終端機執行,或在本 cell 前面加 `!` 在 notebook 裡跑。

**macOS(Homebrew)**
```bash
brew install openjdk@17
# 讓系統找得到它(Apple Silicon 路徑):
sudo ln -sfn /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk \\
  /Library/Java/JavaVirtualMachines/openjdk-17.jdk
# 設定 JAVA_HOME(寫進 ~/.zshrc 讓每次都生效)
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
```

**Ubuntu/Debian**
```bash
sudo apt-get update && sudo apt-get install -y openjdk-17-jdk
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```

**驗證:**
```bash
java -version    # 應顯示 openjdk version "17.x"
```
""")

nb.code("""
# 在 notebook 裡確認 Java 是否就緒(有裝會印出版本;沒裝會報錯)
import subprocess
print(subprocess.run(["java", "-version"], capture_output=True, text=True).stderr or "找不到 java,請先完成步驟 1")
""")

nb.md("""
## 步驟 2:(建議)建立虛擬環境並安裝 PySpark + Jupyter

用 venv 隔離,避免污染系統 Python。**在終端機執行:**
```bash
cd /path/to/Spark_Notes          # 切換到你 clone 下來的專案目錄
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\\Scripts\\activate
pip install --upgrade pip
pip install "pyspark==4.0.*" jupyterlab pandas pyarrow
```

- `pyarrow`:Pandas UDF / `toPandas()` 的 Arrow 加速要用(第 07 課)。
- 之後啟動:`jupyter lab`,或直接用 VSCode 開 `.ipynb`(記得把 kernel 選到 `.venv`)。

> ⚠️ **本機安裝的三個經典雷**(踩過就懂):
> 1. **多個 Python**:系統裡 `python3` 與 `pip3` 可能指到不同版本。**請務必**在 venv 裡 `pip install`,
>    並確認 notebook 的 kernel 就是這個 venv。
> 2. **JAVA_HOME 沒設**:Homebrew 的 `openjdk@17` 是 keg-only,不會自動進 PATH。要設:
>    `export JAVA_HOME=/opt/homebrew/opt/openjdk@17`(Apple Silicon)寫進 `~/.zshrc`。
> 3. **Spark Python worker 找不到 pandas**(`ModuleNotFoundError: No module named 'pandas'`):
>    Spark 的 worker 預設用 PATH 上的 `python3`,可能不是你的 venv。務必設:
>    ```python
>    import os, sys
>    os.environ["PYSPARK_PYTHON"] = sys.executable        # worker 用同一個 venv Python
>    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
>    ```
>    (放在建立 SparkSession 之前。第 07 課的 Pandas UDF 尤其會踩到這個。)
""")

nb.code("""
# 確認 pyspark 是否安裝成功
try:
    import pyspark
    print("pyspark 版本:", pyspark.__version__)
except ImportError:
    print("尚未安裝 pyspark —— 請完成步驟 2(記得在正確的 venv/kernel 裡)")
""")

nb.md("""
## 步驟 3:你的第一個 SparkSession 🎉

`SparkSession` 是 Spark 2.0 後的統一入口(取代舊的 `SparkContext`/`SQLContext`)。
下面這段就是本課程**所有 notebook 的標準起手式**,請看懂每個 config 的用意。
""")

nb.code("""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = (
    SparkSession.builder
    .appName("SparkNotes-第00課")
    .master("local[*]")                            # 用本機所有 CPU 核心;每個核心 ≈ 一個 task 平行度
    .config("spark.sql.shuffle.partitions", "8")   # 預設 200 太多;單機資料小,設 8 就好
    .config("spark.sql.adaptive.enabled", "true")  # 開啟 AQE(自適應查詢執行,第 3 階段深入)
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")             # 少一點雜訊 log
print("Spark 版本:", spark.version)
print("Spark UI 網址:", spark.sparkContext.uiWebUrl)   # 通常是 http://localhost:4040
""")

nb.md("""
### `local[*]` 到底在做什麼?
- `local` = 在**同一個 JVM 行程**內模擬 Driver + Executor,不需要真的叢集。
- `[*]` = 用「所有可用核心數」當平行度;`local[4]` 就是 4 個。
- 這足以學所有 API、看執行計畫、體會 shuffle 與 partition —— 但**看不到跨機器的網路傳輸成本**。
- 真實世界會是 `yarn` / `k8s` / Spark Connect(第 5 階段會談)。
""")

nb.code("""
# 跑一個最小範例:建立 DataFrame → 做一次會觸發運算的 action
df = spark.range(0, 1_000_000)                     # 產生 0..999999 的一欄 DataFrame(分散在多個 partition)
print("分區數(partitions):", df.rdd.getNumPartitions())
print("總筆數:", df.count())                       # count() 是 action,這行才真的觸發計算
df.selectExpr("id", "id % 3 as bucket").groupBy("bucket").count().show()
""")

nb.md("""
## 步驟 4:打開 Spark UI 看一眼(超重要的習慣)

程式在跑時,瀏覽器開 **http://localhost:4040**(若被占用會是 4041、4042…,看上面印出的網址)。
先大略認識這幾個分頁,第 10 課會逐頁精讀:
- **Jobs**:每個 action 觸發一個 job。
- **Stages**:job 被 shuffle 切成多個 stage。
- **SQL / DataFrame**:DataFrame 查詢的執行計畫圖(最常看)。
- **Executors**:資源使用、GC 時間、記憶體。

> 💡 養成習慣:**每跑一段就去看 UI**。精通 Spark 的人,是「看 UI 就知道慢在哪」的人。
""")

nb.code("""
# 讓程式暫停一下,方便你去瀏覽器看 UI(看完把這個 cell 中斷或等它結束即可)
import time
print("現在去打開", spark.sparkContext.uiWebUrl, "—— 10 秒後繼續")
time.sleep(10)
print("繼續!")
""")

nb.md("""
## 步驟 5:優雅關閉

跑完一份 notebook,習慣性 `spark.stop()` 釋放資源(尤其同時開多份 notebook 時,port 4040 只有一個 session 佔得到)。
""")

nb.code("""
# 本課結束時執行(若後面還要用就先別停)
# spark.stop()
print("需要時再執行 spark.stop()")
""")

nb.divider("練習")

nb.exercise("""
**練習 1:改變平行度,觀察 partition 數**

把 `master` 改成 `local[2]`(需要先 `spark.stop()` 再重建 session),
用 `spark.range(1000)` 建 DataFrame,印出 `getNumPartitions()`,比較和 `local[*]` 的差別。
想一想:partition 數和什麼有關?
""", starter="""# 提示:先 spark.stop(),再重新 builder... .master("local[2]")
""")

nb.note("把你安裝時踩到的坑(Java 版本、JAVA_HOME、kernel 選錯…)記在這裡,下次就不會再中招。")

nb.exercise("""
**練習 2:找出你的 Spark UI 埠號**

寫一行程式印出目前 session 的 UI 網址,並實際打開它,找到剛剛 `count()` 產生的 job。
它被切成幾個 stage?幾個 task?
""", starter="print(spark.sparkContext.uiWebUrl)\n")

nb.md("""
## 📋 本課小抄

| 項目 | 指令 / 重點 |
|------|-------------|
| Java 版本 | Spark 4.x → **JDK 17**;`java -version` 確認 |
| 設 JAVA_HOME | `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`(mac) |
| 安裝 | `pip install "pyspark==4.0.*" jupyterlab pandas pyarrow`(在 venv 裡) |
| 進入點 | `SparkSession.builder...getOrCreate()` |
| 本機模式 | `local[*]` = 單機模擬,用所有核心 |
| Spark UI | `http://localhost:4040`;`spark.sparkContext.uiWebUrl` |
| 降 shuffle 分區 | `spark.sql.shuffle.partitions`(單機設 8) |
| 關閉 | `spark.stop()` |

## 📖 延伸閱讀
- 官方 Downloads / Docs:https://spark.apache.org/docs/latest/
- PySpark Getting Started:https://spark.apache.org/docs/latest/api/python/getting_started/index.html
- 下一課:`01_distributed_concepts` —— 在寫更多程式前,先搞懂分散式運算的本質。
""")

nb.save("../notebooks/00_setup_environment.ipynb")
