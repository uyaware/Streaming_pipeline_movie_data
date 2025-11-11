# Sử dụng image Airflow chính thức làm base
FROM apache/airflow:2.8.1-python3.11

# Định nghĩa Airflow Home
ENV AIRFLOW_HOME=/opt/airflow

# Chuyển sang user root để cài đặt các gói hệ thống
USER root

# Cài thư viện Python
USER airflow
RUN pip install --no-cache-dir \
    apache-airflow-providers-postgres \
    pandas \
    kafka-python 

RUN mkdir -p ${AIRFLOW_HOME}/dags ${AIRFLOW_HOME}/logs