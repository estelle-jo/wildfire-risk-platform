# Une seule image pour Airflow (batch) et le streaming : Airflow + Java + PySpark + code du projet
ARG AIRFLOW_VERSION=2.10.5
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11

# Java est nécessaire à Spark
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-17
ENV JAVA_HOME=/usr/lib/jvm/java-17

# Bibliothèques Python. Les "constraints" officielles d'Airflow garantissent
# qu'on ne casse pas les versions dont Airflow lui-même a besoin.
USER airflow
ARG AIRFLOW_VERSION
COPY requirements.txt /opt/wildfire/requirements.txt
RUN pip install --no-cache-dir \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt" \
      "apache-airflow==${AIRFLOW_VERSION}" -r /opt/wildfire/requirements.txt

# Code du projet et DAGs
COPY --chown=airflow:root src /opt/wildfire/src
COPY --chown=airflow:root dags /opt/airflow/dags
ENV PYTHONPATH=/opt/wildfire/src
ENV DATA_DIR=/opt/airflow/data
