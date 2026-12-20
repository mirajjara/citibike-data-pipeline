FROM apache/airflow:3.4.1
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "apache-airflow-providers-databricks==7.26.0" \
    && pip check
