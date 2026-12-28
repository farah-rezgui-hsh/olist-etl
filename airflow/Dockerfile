# Ein Image fuer Airflow, das Replay und die Werkzeuge
FROM python:3.12-slim

ARG AF=3.3.2
RUN pip install --no-cache-dir "apache-airflow==${AF}" pandas psycopg2-binary redis \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AF}/constraints-3.12.txt"

ENV AIRFLOW_HOME=/opt/airflow \
    PYTHONPATH=/opt/pipeline \
    PYTHONUNBUFFERED=1
WORKDIR /opt/pipeline
CMD ["airflow", "standalone"]
