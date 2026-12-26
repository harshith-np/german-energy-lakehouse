FROM ghcr.io/astral-sh/uv:0.11.23 AS uv

FROM apache/airflow:slim-3.4.1-python3.12
COPY --from=uv /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/venv /opt/replay /repo /lake /out && chown -R airflow:root /opt/venv /opt/replay /lake /out
USER airflow

# The pipeline has its own environment, because dbt and Airflow pin conflicting dependencies.
COPY pyproject.toml uv.lock /tmp/build/
RUN cd /tmp/build && UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON=python3.12 \
    uv sync --frozen --no-default-groups --no-install-project --no-cache

# Offline copies of SMARD and DWD, used by the sandbox only.
COPY --chown=airflow:root benchmark/replay /opt/replay
COPY --chown=airflow:root tests/fixtures/bronze /opt/replay/bronze

ENV AIRFLOW__CORE__DAGS_FOLDER=/repo/airflow/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=30 \
    LAKEHOUSE_DIR=/lake \
    DBT_TARGET_PATH=/tmp/dbt/target \
    DBT_LOG_PATH=/tmp/dbt/logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=False \
    PYTHONDONTWRITEBYTECODE=1 \
    NO_COLOR=1 \
    USER=airflow \
    HOME=/home/airflow
# On Linux the sandbox runs as the host's user in group 0. That user has no name in this image,
# hence USER and HOME above, and the group gets the owner's rights.
RUN airflow db migrate && chmod -R g=u /opt/airflow /lake /out
