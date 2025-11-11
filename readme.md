# Real-time Movies Data Pipeline

This project implements a **real-time movie streaming data processing** system using:

-   **Apache Airflow** – Workflow orchestration
-   **Apache Spark** – Distributed data processing
-   **Apache Kafka** – Data streaming
-   **PostgreSQL** – Result data storage
-   **Docker Compose** – Managing the entire system in containers

---

## 1. Start Docker

```Bash
docker compose up -d --build
```

## 2. Create Admin Account (Only run this the first time)

```Bash
docker compose exec airflow-webserver airflow users create --username admin --password admin --firstname Tran --lastname Uy --role Admin --email admin@example.com 
```
## 3. Configure Postgres Connection (Only run this the first time)

```Bash
docker compose exec airflow-webserver airflow connections add postgres_default --conn-type postgres --conn-host postgres --conn-login airflow --conn-password airflow --conn-port 5432 --conn-schema airflow
```

## 4. Unpause and Trigger the DAG

It's easier to do this from the UI: http://localhost:8080/

### 4.1. Unpause DAG
```Bash
docker compose exec airflow-webserver airflow dags unpause stream_movies_pipeline
```
### 4.2. Trigger DAG
```Bash
docker compose exec airflow-webserver airflow dags trigger stream_movies_pipeline
```

## 5. Run Spark

```Bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --jars /opt/spark/jars/postgresql-42.6.0.jar,/opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,/opt/spark/jars/kafka-clients-3.5.1.jar,/opt/spark/jars/commons-pool2-2.11.1.jar /opt/airflow/dags/spark_consumer.py
```

## 6. Test datawarehouse
```Bash
docker compose exec postgres bash
psql -U airflow -d movies
\q
exit
```