FROM apache/airflow:3.2.0-python3.12

USER root

# Java para o PySpark. default-jre-headless acompanha a versão suportada pela
# distribuição base da imagem e expõe /usr/lib/jvm/default-java.
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

# Venv do pipeline separado do Python do Airflow. PIP_USER=false porque a
# imagem oficial liga --user por padrão, o que não funciona dentro de venv.
COPY requirements/etl.txt requirements/assistant.txt /tmp/requirements/
RUN python -m venv /opt/etl-venv \
 && PIP_USER=false /opt/etl-venv/bin/pip install --no-cache-dir --upgrade pip \
 && PIP_USER=false /opt/etl-venv/bin/pip install --no-cache-dir \
        -r /tmp/requirements/etl.txt -r /tmp/requirements/assistant.txt \
 && rm -rf /tmp/requirements

ENV ETL_PYTHON=/opt/etl-venv/bin/python \
    PYTHONPATH=/opt/project/src \
    GHA_DATA_ROOT=/opt/project/data \
    GHA_SQL_ROOT=/opt/project/sql

USER airflow
