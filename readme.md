## 1. Khởi động Docker 

```Bash
docker compose up -d --build
```

## 2. Tạo Tài khoản Admin (Chỉ cần chạy lần đầu)

```Bash
docker compose exec airflow-webserver airflow users create --username admin --password admin --firstname Tran --lastname Uy --role Admin --email tranuyqhc1@gmail.com 
```
## 3. Cấu hình Kết nối Postgres (Chỉ cần chạy lần đầu)

```Bash
docker compose exec airflow-webserver airflow connections add postgres_default --conn-type postgres --conn-host postgres --conn-login airflow --conn-password airflow --conn-port 5432 --conn-schema airflow
```

## 4. Cấu hình Kết nối Spark (Chỉ cần chạy lần đầu)

```Bash
docker compose exec airflow-webserver airflow connections add 'spark_default' --conn-type 'spark' --conn-host 'spark://spark-master' --conn-port '7077'
```
## 5. Bật và Kích hoạt DAG

Vào http://localhost:8080/ để chạy cho khỏe

# 5.1. Unpause DAG
```Bash
docker compose exec airflow-webserver airflow dags unpause stream_movies_pipeline
```
# 5.2. Trigger DAG
```Bash
docker compose exec airflow-webserver airflow dags trigger stream_movies_pipeline
```

## 6. Run Spark

```Bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --jars /opt/spark/jars/postgresql-42.6.0.jar,/opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,/opt/spark/jars/kafka-clients-3.5.1.jar,/opt/spark/jars/commons-pool2-2.11.1.jar /opt/airflow/dags/spark_consumer.py
```

## 7. Test datawarehouse
```Bash
docker compose exec postgres bash
psql -U airflow -d movies
\q
exit
```