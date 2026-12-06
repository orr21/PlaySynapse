FROM apache/airflow:2.10.4-python3.12

USER airflow

WORKDIR /opt/airflow

COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml
COPY --chown=airflow:root playsynapse /opt/airflow/playsynapse
COPY --chown=airflow:root airflow/requirements.txt /opt/airflow/requirements.txt

RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt \
    && pip install --no-cache-dir --no-deps /opt/airflow
