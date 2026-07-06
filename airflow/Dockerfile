FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
WORKDIR /opt/build

COPY requirements-lake.txt requirements-lake.txt
COPY airflow/requirements.txt airflow/requirements.txt
# Vendored (not fetched from raw.githubusercontent.com at build time): a
# transient GitHub rate limit (HTTP 429) would otherwise break `docker
# compose up --build` on a fresh clone. Matches apache/airflow:2.9.3's own
# published constraints for Python 3.11.
COPY airflow/constraints-3.11.txt constraints-3.11.txt
RUN pip install --no-cache-dir -r airflow/requirements.txt --constraint constraints-3.11.txt

COPY src/ /opt/airflow/src/
COPY airflow/dags/ /opt/airflow/dags/
COPY data/ /opt/airflow/data/

ENV PYTHONPATH=/opt/airflow/src
