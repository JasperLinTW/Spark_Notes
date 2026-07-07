from nbhelper import NB

nb = NB(title="第 22 課:部署模式(local / Standalone / YARN / Kubernetes)")

nb.md("""
# 第 22 課:部署模式 — local / Standalone / YARN / Kubernetes 🚢

前面 21 課,你都在 `local[*]` 上跑 Spark。但真正的專業分水嶺,是你能不能把同一份程式
**送到叢集上跑、看得懂它跑在哪、出事時知道去哪撈 log**。這一課把「部署」這件事講透:
- Spark 有哪些**部署模式(cluster manager)**?各自架構與適用場景。
- **client mode vs cluster mode** —— driver 到底跑在哪?這個差別決定了你在哪看 log、網路怎麼通。
- `spark-submit` 的每一個參數在做什麼,並給 YARN / K8s 的真實範例。
- 現在的主流:**Spark on Kubernetes**,以及在 minikube 上實作部署的完整步驟大綱。

> ℹ️ 本課多數內容**無法在單機 notebook 真的跑**(需要 K8s/YARN 叢集)。做法是:
> 大量用觀念說明 + **真實可用的指令**(標 `[不需執行]` 者是給你在叢集上照打的)。
> 少數本機能算的(如解析參數、算資源)做成可跑 cell。
""")

nb.md("""
## 學習目標
- 說得出 local / Standalone / YARN / Kubernetes 四種部署模式的架構與適用場景,並知道為何現在主流走 K8s。
- 清楚分辨 **client mode 與 cluster mode**:driver 跑在提交端還是叢集內、log 在哪、網路需求差異。
- 完整解剖 `spark-submit` 的核心參數,能自己拼出送到 YARN / K8s 的指令。
- 理解 Spark on Kubernetes 的 driver/executor pod、image、service account、namespace 概念。
- 能照著步驟大綱在 minikube 上部署一個 Spark app 並看 pod log。
""")

nb.md("""
## 先修 / 前置
- 第 02 課(Spark 架構:Driver / Executor / Cluster Manager、Job→Stage→Task)。
- 第 10 課(Spark UI)—— 部署後看 UI/log 排障要用。
- 本課不需額外資料檔。想真的動手做「minikube 實作」段落,需要本機裝 Docker + minikube(選做)。
""")

nb.md("""
## 1. 部署模式總覽:Spark 跑在哪個「叢集管理員」上?

Spark 本身只負責「把運算切成 task 分出去」,**誰來提供機器、分配資源**則交給
**cluster manager**。Spark 支援四種:

```
      提交(spark-submit)
            │
            ▼
   ┌─────────────────────────────────────────────┐
   │  Cluster Manager(決定資源怎麼配、pod/container 怎麼起)│
   └─────────────────────────────────────────────┘
     local            Standalone         YARN            Kubernetes
  (單機模擬)        (Spark 自帶)     (Hadoop 生態)     (雲原生,現主流)
```

| 模式 | 誰管資源 | 架構 | 適用 / 現況 |
|------|----------|------|-------------|
| **local[N]** | 無(單一 JVM) | Driver+Executor 都在同一個 process | 學習、開發、單元測試。**不是**真叢集。 |
| **Standalone** | Spark 內建的 Master/Worker | 一個 Master + 多個 Worker daemon | 小團隊/專用叢集,簡單但功能少;無多租戶排隊。 |
| **YARN** | Hadoop YARN(ResourceManager) | ApplicationMaster + Container | 傳統 Hadoop 生態、地端資料湖仍大量使用。 |
| **Kubernetes** | K8s API Server | Driver Pod + Executor Pod | **現在雲上主流**;容器化、彈性、與其他工作負載共用叢集。 |

> 💡 Mesos 在 Spark 3.x 已被標記淘汰、Spark 4.0 正式移除,不用學。
> 現在新專案幾乎都選 **Kubernetes**(雲原生、容器化、autoscaling),YARN 主要出現在既有地端 Hadoop 環境。
""")

nb.md("""
### 為什麼主流轉向 Kubernetes?
- **容器化**:driver/executor 是 pod,環境(Python/Java 版本、相依套件)打包進 image,「在我機器上會跑」的問題大幅減少。
- **共用叢集**:同一個 K8s 叢集可以同時跑 Web 服務、批次、Spark,不必為 Spark 專門養一組機器。
- **雲原生生態**:autoscaling、spot node、監控(Prometheus)、GitOps 都現成。
- **不綁 Hadoop**:YARN 綁在 Hadoop 生態,K8s 是通用平台。

代價:要懂 K8s(pod、service account、RBAC、image),學習曲線較陡 —— 這正是這一課要補的。
""")

nb.md("""
## 2. client mode vs cluster mode(這題面試幾乎必考)

不論哪種 cluster manager,提交時都要選 **deploy mode**,差別只有一件事:**Driver 跑在哪裡?**

```
【client mode】driver 跑在「你執行 spark-submit 的那台機器」(提交端)
   你的機器 ──(driver 在這)──┐
                              │ 指揮
   叢集 ────────────── executors 在叢集內

【cluster mode】driver 跑在「叢集內部」(YARN 是某個 container;K8s 是一個 driver pod)
   你的機器 ──(submit 完就可以關掉)
   叢集 ── driver + executors 全都在叢集內
```
""")

nb.md("""
### 對比表(背下來)

| 面向 | **client mode** | **cluster mode** |
|------|-----------------|------------------|
| Driver 位置 | 提交端(你的筆電 / edge node) | 叢集內(YARN container / K8s driver pod) |
| 提交後能否關掉終端 | **不能**(關了 driver 就死,job 掛) | **可以**(driver 在叢集,與你的終端無關) |
| Driver log 在哪 | 直接印在你的終端 / 提交端 | 要去叢集撈(`yarn logs` / `kubectl logs <driver-pod>`) |
| Spark UI(4040) | 在提交端本機 `localhost:4040` | 在 driver 所在節點;需 port-forward 或走 History Server |
| 網路需求 | 提交端與 executor 要能**雙向**互通(driver 會被 executor 連回來) | driver 在叢集內,網路單純 |
| 互動式(REPL/Jupyter/`spark-shell`) | **必須用 client mode**(要即時回傳結果) | 不支援互動 |
| 生產批次作業 | 不建議(提交端變成單點、網路脆弱) | **建議**(穩定、可提交完離線) |
| 提交端資源 | driver 吃提交端的 CPU/記憶體 | 提交端幾乎不吃資源 |

> ⚠️ 最常見誤解:「cluster mode 沒有 driver」。錯 —— driver 一定存在,只是**搬到叢集裡**了。
> 另一個雷:client mode 下把 driver 開在資源很小的堡壘機(bastion),結果 `collect()` 一大包資料
> 直接把提交端撐爆 —— driver OOM 常常是這樣來的。
""")

nb.md("""
### 什麼時候用哪個?
- **互動式分析 / notebook / spark-shell / Spark Connect client** → **client mode**(要即時看到結果)。
- **排程好的生產批次(Airflow 觸發、每天跑)** → **cluster mode**(提交完就不管、driver 死了叢集會處理)。
- **面試標準答案**:client mode driver 在提交端、適合互動與 debug;cluster mode driver 在叢集內、
  適合生產,因為它不依賴提交端存活、網路單純、driver 也能受叢集資源管理與重試保護。
""")

nb.md("""
## 3. `spark-submit` 完整解剖

不管哪種模式,送出 app 的工具都是 `spark-submit`(在 `$SPARK_HOME/bin/`)。骨架:

```bash
spark-submit \\
  --master <MASTER_URL> \\
  --deploy-mode <client|cluster> \\
  --class <主類別(Scala/Java 才需要)> \\
  --name <app 名稱> \\
  --conf <key>=<value> \\        # 可重複多個
  --packages <maven 座標> \\      # 自動下載相依 jar(如 Kafka connector)
  --jars <本地/HDFS 的 jar,逗號分隔> \\
  --files <要分發到每個 executor 的檔案> \\
  --py-files <PySpark 額外的 .py/.zip/.egg> \\
  <你的 app:app.py 或 app.jar> \\
  [application 參數...]
```
""")

nb.md("""
### 逐一解釋核心參數

| 參數 | 作用 | 範例 |
|------|------|------|
| `--master` | 指定 cluster manager 的 URL | `local[*]`、`spark://host:7077`、`yarn`、`k8s://https://<api-server>:6443` |
| `--deploy-mode` | driver 跑 client 還是 cluster | `client` / `cluster` |
| `--class` | JVM app 的進入點類別(**PySpark 不需要**) | `com.acme.MyJob` |
| `--conf` | 任意 Spark config(可重複) | `--conf spark.executor.memory=4g` |
| `--packages` | 從 Maven 抓相依(自動解相依樹) | `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0` |
| `--jars` | 附加已存在的 jar(不解相依) | `--jars /libs/mysql-connector.jar` |
| `--files` | 把檔案分發到每個 executor 的工作目錄 | `--files log4j2.properties,config.yaml` |
| `--py-files` | PySpark 專用:附加模組 | `--py-files utils.zip` |
| `--num-executors` / `--executor-cores` / `--executor-memory` | 資源(下一課深入) | `--executor-memory 4g` |

> 💡 `--conf spark.xxx` 幾乎能覆蓋所有設定,是最萬用的旋鈕。專屬旗標(如 `--executor-memory`)
> 只是常用設定的捷徑,底層等價於對應的 `--conf`。
""")

nb.code("""
# 【本機可跑】用純 Python 解析一段 spark-submit 指令,看清楚各參數如何被拆解。
# (這不是真的送出 job,只是幫你把「一長串指令」的結構看清楚。)
import shlex

cmd = '''spark-submit \\
  --master k8s://https://10.0.0.1:6443 \\
  --deploy-mode cluster \\
  --name daily-etl \\
  --conf spark.executor.instances=10 \\
  --conf spark.executor.memory=4g \\
  --conf spark.kubernetes.container.image=myrepo/spark-etl:1.2.0 \\
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \\
  local:///opt/app/etl.py \\
  --date 2026-07-03 --env prod'''

tokens = shlex.split(cmd.replace("\\\\\\n", " "))
print("程式:", tokens[0])
i = 1
app_seen = False
while i < len(tokens):
    t = tokens[i]
    if t.startswith("--") and i + 1 < len(tokens) and not app_seen:
        print(f"  旗標 {t:14} = {tokens[i+1]}")
        i += 2
    else:
        if not app_seen:
            print(f"  >> application: {t}")
            app_seen = True
        else:
            print(f"     app 參數: {t}")
        i += 1
""")

nb.md("""
### 真實範例 A:送到 YARN(cluster mode)

```bash
# > ℹ️ [不需執行] 需要 Hadoop/YARN 叢集
spark-submit \\
  --master yarn \\
  --deploy-mode cluster \\
  --name nightly-report \\
  --queue analytics \\                       # 送到 YARN 的哪個排隊佇列
  --num-executors 20 \\
  --executor-cores 4 \\
  --executor-memory 8g \\
  --driver-memory 4g \\
  --conf spark.sql.shuffle.partitions=400 \\
  --py-files project.zip \\
  hdfs:///apps/etl/main.py \\
  --input hdfs:///data/raw --output hdfs:///data/curated
```
""")

nb.md("""
### 真實範例 B:送到 Kubernetes(cluster mode)

```bash
# > ℹ️ [不需執行] 需要 K8s 叢集與已推好的 image
spark-submit \\
  --master k8s://https://<k8s-api-server>:6443 \\
  --deploy-mode cluster \\
  --name spark-pi \\
  --conf spark.executor.instances=5 \\
  --conf spark.kubernetes.namespace=spark-jobs \\
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \\
  --conf spark.kubernetes.container.image=myrepo/spark:4.0.0 \\
  --conf spark.kubernetes.driver.request.cores=1 \\
  --conf spark.kubernetes.executor.request.cores=2 \\
  local:///opt/spark/examples/src/main/python/pi.py 1000
```

- `local://` 前綴代表「這個檔案已經在 image 裡」(不是提交端的本機路徑)。
- K8s 的 `--master` 一定是 `k8s://https://...`(指向 API Server),別漏了 `https`。
""")

nb.md("""
## 4. Spark on Kubernetes(native 模式,重點)

Spark 4.x 內建 K8s 支援(**native**,不需外掛)。submit 之後發生什麼:

```
spark-submit  ── 呼叫 K8s API ──►  建立【Driver Pod】
                                        │  driver 再向 API Server 要
                                        ▼
                                   建立多個【Executor Pod】
                                        │
                                   跑完 → executor pod 結束;
                                   driver pod 保留(Completed 狀態,方便看 log)
```

### 幾個一定要懂的概念
- **container image**:driver/executor 都用同一個 image。官方提供 `apache/spark`,或自己 build(把你的相依、Python 套件裝進去)。
- **namespace**:job 跑在哪個 K8s namespace(隔離、配額)。`spark.kubernetes.namespace`。
- **service account + RBAC**:driver 要有權限「建立/刪除 executor pod」。所以要建一個 service account 並綁定角色。`spark.kubernetes.authenticate.driver.serviceAccountName`。
- **resource request/limit**:`spark.kubernetes.{driver,executor}.request.cores` 等,對應 K8s 的資源請求。
""")

nb.md("""
### native submit vs Spark Operator(簡述差異)

| 方式 | 怎麼提交 | 適合 |
|------|----------|------|
| **Native `spark-submit`** | 直接對 K8s API Server 送 | 臨時作業、CI、學習;命令式 |
| **Spark Operator**(Kubeflow / 開源 operator) | 寫一個 `SparkApplication` YAML,`kubectl apply` | 生產、GitOps、宣告式管理、與 K8s 生態整合 |

Operator 的核心價值:把「一個 Spark 作業」變成一個 **K8s 自訂資源(CRD)**,
你用宣告式 YAML 描述它,operator 幫你翻譯成 `spark-submit` 並管理生命週期、重試、排程。
概念上就像「Deployment 之於 Pod」。

```yaml
# > ℹ️ [不需執行] Spark Operator 的 SparkApplication 範例(概念示意)
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: spark-pi
  namespace: spark-jobs
spec:
  type: Python
  mode: cluster
  image: myrepo/spark:4.0.0
  mainApplicationFile: local:///opt/spark/examples/src/main/python/pi.py
  sparkVersion: 4.0.0
  driver:
    cores: 1
    memory: 2g
    serviceAccount: spark
  executor:
    instances: 5
    cores: 2
    memory: 4g
```
""")

nb.md("""
## 5. Spark on YARN

YARN 是 Hadoop 的資源管理層,地端資料湖仍大量使用。

```
   ResourceManager(全叢集資源大腦)
        │  分配 container
        ▼
   NodeManager(每台機器上的代理)── 起 container
        │
        ├─ ApplicationMaster(每個 app 一個;cluster mode 下 driver 就住在這)
        └─ Executor container(跑 task)
```

- **ApplicationMaster(AM)**:每個 Spark app 一個。cluster mode 下,**driver 就跑在 AM container 裡**;
  client mode 下 driver 在提交端,AM 只負責向 RM 要 executor container。
- **queue(佇列)**:YARN 用 Capacity/Fair Scheduler 把資源切成佇列,做多租戶排隊與配額。`--queue analytics`。
- 撈 log:`yarn logs -applicationId application_xxx`(app 結束後從 log aggregation 撈)。
""")

nb.md("""
## 6. Standalone 模式

Spark **自帶**的簡易 cluster manager,不需要 YARN/K8s。

```
   Master daemon(spark://host:7077)── 管 worker、排 app
        │
        ├─ Worker daemon(機器 1)── 起 executor
        ├─ Worker daemon(機器 2)── 起 executor
        └─ ...
```

```bash
# > ℹ️ [不需執行] 啟動 Standalone 叢集
$SPARK_HOME/sbin/start-master.sh            # 起 master,Web UI 在 :8080
$SPARK_HOME/sbin/start-worker.sh spark://<master-host>:7077   # 每台機器起 worker

# 送作業
spark-submit --master spark://<master-host>:7077 --deploy-mode cluster app.py
```

- 優點:安裝簡單、除了 Spark 不需其他東西。
- 缺點:多租戶/排隊/資源隔離弱;正式生產通常還是選 YARN 或 K8s。
""")

nb.divider("藍圖實作:在 minikube 上部署 Spark(步驟大綱)")

nb.md("""
## 7. 動手:在 minikube 部署一個 Spark app

`minikube` 是本機單節點 K8s,拿來練 Spark on K8s 最省事。以下是**完整步驟大綱**,
每步標了「在做什麼」。標 `[不需執行]` 是給你在有 Docker + minikube 的機器上照打的。

> ℹ️ 本節整段是叢集操作,notebook kernel 不會執行。想真的做,先裝 Docker Desktop + minikube + kubectl。
""")

nb.md("""
### Step 1 — 啟動 minikube(準備一個本機 K8s)
```bash
# > ℹ️ [不需執行]
minikube start --cpus 4 --memory 8192        # 給足 CPU/記憶體,不然 executor pod 起不來
kubectl get nodes                            # 確認節點 Ready
```
在做什麼:開一個本機單節點 K8s 叢集,後面 driver/executor pod 都跑在這裡面。
""")

nb.md("""
### Step 2 — 取得 / build Spark image
```bash
# > ℹ️ [不需執行]
# 方式 A:直接用官方 image(最快)
docker pull apache/spark:4.0.0

# 方式 B:用 Spark 內建工具自己 build(要加自己的 Python 套件時)
cd $SPARK_HOME
./bin/docker-image-tool.sh -r myrepo -t 4.0.0 -p ./kubernetes/dockerfiles/spark/bindings/python/Dockerfile build
```
在做什麼:準備 driver/executor pod 要用的容器 image。自訂相依就走方式 B,把 `pip install` 寫進 Dockerfile。
""")

nb.md("""
### Step 3 — 讓 minikube 看得到 image
```bash
# > ℹ️ [不需執行]
minikube image load apache/spark:4.0.0       # 把本機 image 載進 minikube 的 docker daemon
```
在做什麼:minikube 有自己的容器 runtime,本機 `docker` 裡的 image 要載進去(或推到 registry)它才拉得到。
""")

nb.md("""
### Step 4 — 建 namespace 與 service account(RBAC)
```bash
# > ℹ️ [不需執行]
kubectl create namespace spark-jobs
kubectl create serviceaccount spark -n spark-jobs
kubectl create clusterrolebinding spark-role \\
  --clusterrole=edit \\
  --serviceaccount=spark-jobs:spark \\
  --namespace=spark-jobs
```
在做什麼:driver pod 需要權限去「建立/刪除 executor pod」。這一步給它一個有權限的 service account。
少了這步,你會看到 driver 卡在 `Forbidden`、起不了 executor。
""")

nb.md("""
### Step 5 — submit 到 minikube
```bash
# > ℹ️ [不需執行]
# 先拿到 API server 位址
K8S_SERVER=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')

spark-submit \\
  --master k8s://$K8S_SERVER \\
  --deploy-mode cluster \\
  --name spark-pi \\
  --conf spark.executor.instances=2 \\
  --conf spark.kubernetes.namespace=spark-jobs \\
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \\
  --conf spark.kubernetes.container.image=apache/spark:4.0.0 \\
  local:///opt/spark/examples/src/main/python/pi.py 100
```
在做什麼:對 minikube 的 API Server 送作業。Spark 會建一個 driver pod,driver 再建 2 個 executor pod。
""")

nb.md("""
### Step 6 — 觀察 pod 與撈 log
```bash
# > ℹ️ [不需執行]
kubectl get pods -n spark-jobs -w                 # 看 driver/executor pod 起落(-w 持續觀察)
kubectl logs -f <spark-pi-driver-pod> -n spark-jobs   # 追 driver log,結果(pi 值)會印在這
kubectl describe pod <pod> -n spark-jobs          # pod 起不來時看 Events(常見:image 拉不到、資源不足、RBAC)
```
在做什麼:cluster mode 下 driver 在叢集內,所以**看結果與排障都靠 `kubectl logs`**(不是你的終端)。
這正好呼應第 2 節:cluster mode 的 log 要去叢集撈。
""")

nb.md("""
### Step 7 — 看 Spark UI(app 還在跑時)
```bash
# > ℹ️ [不需執行]
kubectl port-forward <driver-pod> 4040:4040 -n spark-jobs
# 然後瀏覽器開 http://localhost:4040
```
在做什麼:driver pod 內的 Spark UI(4040)在叢集裡,用 `port-forward` 把它映射到本機才看得到。
app **結束後**這個 UI 就消失了 —— 要事後分析得靠 History Server(第 25 課)。
""")

nb.divider("練習")

nb.exercise("""
**練習 1:判斷 deploy mode**

下面三個情境,各該用 client 還是 cluster mode?為什麼?
1. 資料科學家在 Jupyter 裡連叢集做互動式探索。
2. Airflow 每天凌晨 2 點觸發的 ETL 批次。
3. 在 CI pipeline 裡跑一個會 `collect()` 大量結果回本機做斷言的整合測試。

把你的判斷與理由寫在下面。
""", starter="""# 1.
# 2.
# 3.
""")

nb.exercise("""
**練習 2:拼一條 spark-submit**

假設要把 `s3a://bucket/jobs/clean.py` 送到 K8s(namespace `etl`、image `myrepo/spark:4.0.0`、
service account `spark`、20 個 executor、每個 4g),還要用到 Kafka connector。
把完整的 `spark-submit` 指令寫出來(不需要真的執行)。
""", starter="""# 你的 spark-submit(可寫成多行字串)
cmd = '''
spark-submit \\\\
  ...
'''
print(cmd)
""")

nb.exercise("""
**練習 3:讀懂別人的指令**

用第 3 節那個「解析 spark-submit」的可跑 cell,貼進一條你在網路上或文件看到的
真實 spark-submit 指令,確認你能說出每個參數的意思。
""", starter="""import shlex
cmd = '''spark-submit --master yarn --deploy-mode cluster --executor-memory 8g app.py --date 2026-07-03'''
# 參考第 3 節的解析程式碼
""")

nb.note("把「client vs cluster mode 的 driver 位置與 log 位置」用你自己的話畫一張圖記下來;再記下 minikube 部署你卡過的坑(RBAC、image load、資源不足)。")

nb.md("""
## 📋 本課小抄

| 主題 | 重點 |
|------|------|
| 部署模式 | local(學習)/ Standalone(簡易)/ YARN(Hadoop)/ **K8s(主流)** |
| Mesos | Spark 4.0 已移除,不用學 |
| client mode | driver 在**提交端**;互動式/debug;log 在本機終端;關終端 job 死 |
| cluster mode | driver 在**叢集內**;生產批次;log 要 `kubectl logs`/`yarn logs`;提交完可離線 |
| `--master` | `local[*]` / `spark://h:7077` / `yarn` / `k8s://https://api:6443` |
| K8s 關鍵 conf | `spark.kubernetes.namespace`、`...container.image`、`...authenticate.driver.serviceAccountName`、`spark.executor.instances` |
| `local://` 路徑 | 指 image **內**的檔案(K8s 常用) |
| YARN 關鍵 | ApplicationMaster(cluster mode 下 driver 住這)、`--queue`、`yarn logs -applicationId` |
| Spark Operator | 宣告式 `SparkApplication` CRD,`kubectl apply`,適合生產/GitOps |
| minikube 排障 | pod 起不來看 `kubectl describe`;常見:image、RBAC、資源不足 |

## 📖 延伸閱讀
- Running Spark on Kubernetes:https://spark.apache.org/docs/latest/running-on-kubernetes.html
- Running Spark on YARN:https://spark.apache.org/docs/latest/running-on-yarn.html
- Submitting Applications(spark-submit):https://spark.apache.org/docs/latest/submitting-applications.html
- Spark on K8s Operator:https://github.com/kubeflow/spark-operator
- 下一課:`23_resource_configuration` —— 送上去之後,executor 數/核心/記憶體到底怎麼配。
""")

nb.save("../notebooks/22_deployment_modes.ipynb")
