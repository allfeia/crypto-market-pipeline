FROM apache/airflow:slim-2.10.5-python3.12

USER root
WORKDIR /opt/crypto-market

COPY pyproject.toml README.md ./
COPY src ./src
COPY analytics ./analytics
RUN cp analytics/profiles.yml.example analytics/profiles.yml
COPY airflow/dags /opt/airflow/dags

RUN chown -R airflow:root /opt/crypto-market

USER airflow
# Resolve the Airflow telemetry dependencies alongside dbt's protobuf requirement.
RUN pip install --no-cache-dir \
        "apache-airflow[celery,postgres]==2.10.5" \
        "opentelemetry-exporter-otlp>=1.38" \
        "googleapis-common-protos>=1.70" \
        -r analytics/requirements.txt . \
    && pip check
