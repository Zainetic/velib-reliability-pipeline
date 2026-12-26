FROM apache/airflow:3.4.1-python3.13

COPY --chown=airflow:0 pyproject.toml /opt/airflow/build_pkg/pyproject.toml
COPY --chown=airflow:0 src /opt/airflow/build_pkg/src

USER root
RUN mkdir -p /opt/dbt-venv && chown airflow:0 /opt/dbt-venv

USER airflow

# Install pipeline deps without overriding Airflow's bundled boto3/botocore (preserves aiobotocore pin)
RUN pip install --no-cache-dir \
    "duckdb==2.0.1" \
    "python-dotenv==1.2.4" \
    && pip install --no-cache-dir --no-deps /opt/airflow/build_pkg

# Isolate dbt-core + dbt-duckdb in its own venv for zero dependency conflicts
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==1.12.8" \
        "dbt-duckdb==1.12.0" \
        "duckdb==2.0.1"
