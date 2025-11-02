# Sử dụng image Airflow chính thức làm base
FROM apache/airflow:2.8.1-python3.11

# Định nghĩa Airflow Home
ENV AIRFLOW_HOME=/opt/airflow

# Chuyển sang user root để cài đặt các gói hệ thống
USER root

# Cài đặt các gói hệ thống cần thiết:
# - openjdk-17-jdk: Cần thiết để chạy Spark client
# - libpq-dev: Cần cho psycopg2
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk \
        libpq-dev \
    && apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Chuyển về user Airflow
USER 50000

# Sao chép file requirements.txt
COPY requirements.txt /requirements.txt

# Cài đặt tất cả thư viện Python (bao gồm providers Airflow)
RUN pip install --no-cache-dir \
    # Airflow Provider cho Postgres (rất quan trọng)
    "apache-airflow-providers-postgres>=5.0.0" \
    # Cài đặt các thư viện từ requirements.txt
    -r /requirements.txt

# Thiết lập SPARK_HOME (để Airflow có thể gọi Spark Client)
ENV SPARK_HOME=/usr/bin/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# Tạo các thư mục cần thiết
RUN mkdir -p ${AIRFLOW_HOME}/dags ${AIRFLOW_HOME}/logs ${AIRFLOW_HOME}/plugins