FROM apache/airflow:3.4.1-python3.13

COPY --chown=airflow:0 pyproject.toml /opt/airflow/build_pkg/pyproject.toml
COPY --chown=airflow:0 src /opt/airflow/build_pkg/src

USER airflow

RUN pip install --no-cache-dir \
    "boto3==1.45.8" \
    "dbt-core==1.12.8" \
    "dbt-duckdb==1.12.0" \
    "duckdb==2.0.1" \
    "python-dotenv==1.2.4" \
    && pip install --no-cache-dir --no-deps /opt/airflow/build_pkg
