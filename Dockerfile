# ============================================================
# Dockerfile
# Astronomer Cosmos — Lakehouse Framework
#
# Based on the official Astronomer Runtime image which bundles
# Apache Airflow + all Astronomer tooling.
#
# Build:
#   docker build -t lakehouse-airflow:local .
#
# The image:
#   1. Installs Python dependencies (framework + Cosmos + providers)
#   2. Copies the dbt project into /usr/local/airflow/dbt
#   3. Copies the framework package into the Python path
#   4. Copies DAGs and plugins
# ============================================================

FROM quay.io/astronomer/astro-runtime:11.3.0

# ── OS-level dependencies ─────────────────────────────────────
USER root
RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends \
        git \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# ── Switch back to Airflow user ───────────────────────────────
USER astro

# ── Python dependencies ───────────────────────────────────────
# airflow/requirements.txt contains framework + Cosmos packages.
# The base image already has Apache Airflow installed.
COPY airflow/requirements.txt /tmp/airflow-requirements.txt
RUN pip install --no-cache-dir -r /tmp/airflow-requirements.txt

# ── dbt project ───────────────────────────────────────────────
# Cosmos needs the dbt project at a known path inside the container.
# The DAG references /usr/local/airflow/dbt via DBT_PROJECT_DIR env.
COPY dbt/ /usr/local/airflow/dbt/

# ── Framework package ─────────────────────────────────────────
# Copy the framework source so Airflow workers can import it.
COPY framework/ /usr/local/airflow/framework/
COPY config/    /usr/local/airflow/config/

# ── DAGs and plugins ──────────────────────────────────────────
# Astronomer mounts dags/ and plugins/ automatically but we copy
# here too so the image is self-contained for CI/CD.
COPY airflow/dags/    /usr/local/airflow/dags/
COPY airflow/plugins/ /usr/local/airflow/plugins/

# ── Environment defaults ──────────────────────────────────────
ENV DBT_PROJECT_DIR=/usr/local/airflow/dbt \
    DBT_PROFILES_DIR=/usr/local/airflow/dbt \
    PYTHONPATH=/usr/local/airflow:$PYTHONPATH \
    LOG_LEVEL=INFO
