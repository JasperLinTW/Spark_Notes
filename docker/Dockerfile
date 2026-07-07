# Spark 精通課程的容器環境 —— 一次備妥 JDK 17 + PySpark 4.0 + JupyterLab
# 以官方 Temurin JDK 17 為底(已內建 JAVA_HOME=/opt/java/openjdk),再裝 Python 與 PySpark。
# 這樣容器內版本與本機 .venv 完全一致,學習者不必在自己機器安裝任何 Java/Python。
FROM eclipse-temurin:17-jdk-jammy

ENV DEBIAN_FRONTEND=noninteractive \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONUNBUFFERED=1

# Python 執行環境 + procps(方便在容器內看 jps/ps 診斷 JVM)
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-pip python3-venv procps curl \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# 課程需要的套件(與本機 .venv 對齊):
#  - pyspark 4.0.*        課程主體
#  - jupyterlab           notebook 介面
#  - pandas / pyarrow     Pandas UDF、toPandas 的 Arrow 加速(第 07 課)
#  - delta-spark          Lakehouse(第 20 課,選用)
RUN pip3 install --no-cache-dir \
        "pyspark==4.0.*" \
        jupyterlab \
        pandas \
        pyarrow \
        "delta-spark==4.0.*"

# 專案會以 volume 掛載進來(見 docker-compose.yml),這裡只設工作目錄
WORKDIR /home/work

EXPOSE 8888 4040 4041

# 預設啟動 JupyterLab;token 設為 spark 方便本機直接開(僅供本機學習用,勿用於公開網路)
CMD ["jupyter", "lab", \
     "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", \
     "--ServerApp.token=spark", "--ServerApp.root_dir=/home/work"]
