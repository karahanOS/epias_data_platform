FROM apache/airflow:2.8.0-python3.11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        procps \
        curl \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# /home/airflow izinlerini düzelt (pip izin hatasını önler)
RUN mkdir -p /home/airflow/.local && \
    chown -R airflow:root /home/airflow/.local

USER airflow

# dbt ayrı venv'de: dbt-core'un bağımlılıkları (protobuf, jsonschema, ...) Airflow'un
# constraint'leriyle çakışıyor (PIP_USER=false: base image --user install'a zorluyor). PATH'in SONUNA eklendi — `python` Airflow'unki kalır, `dbt` buradan gelir.
RUN python -m venv /home/airflow/dbt-venv && \
    PIP_USER=false /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-duckdb==1.12.0" "duckdb==2.0.1"
ENV PATH="${PATH}:/home/airflow/.local/bin:/home/airflow/dbt-venv/bin"

# xgboost/scikit-learn/catboost pinned (2026-08-26): pinsizken image her rebuild'de
# PyPI'daki en yeni sürümü alıp trainer'ın sürümlerinden sessizce sürüklendi ve aynı
# model dosyasıyla hatasız ama yanlış tahmin üretti. Bu sürümlerin Python 3.11 + arm64
# wheel'leri var; 3.11'de production tahminlerini yeniden ürettiği doğrulandı (2026-12).
# duckdb iki venv'de de AYNI sürüm: epias.duckdb dosya formatı sürümler arası geriye uyumsuz olabilir.
# numpy<2: bu sklearn/xgboost pinleri numpy 2 ABI'sine derlenmedi; pyarrow 17 numpy 1 ile çalışan son seri.
RUN pip install --no-cache-dir \
    "duckdb==2.0.1" "pandas==2.2.3" "numpy<2" requests "pyarrow==17.0.0" python-dotenv \
    "xgboost==2.1.4" "scikit-learn==1.3.2" "catboost==1.2.10" optuna "holidays==0.85" \
    openmeteo-requests requests-cache retry-requests
