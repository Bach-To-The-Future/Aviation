FROM apache/airflow:2.11.0

USER airflow

COPY airflow/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt