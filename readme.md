## 1. Khởi động Docker 
```Bash
docker compose up -d --build
```

## 2. Tạo Tài khoản Admin (Chỉ cần chạy lần đầu)
```Bash

docker compose exec airflow-webserver airflow users create --username admin --firstname Tran --lastname Uy --role Admin --email tranuyqhc1@gmail.com --password admin
```
## 3. Cấu hình Kết nối Postgres (Chỉ cần chạy lần đầu)
```Bash

docker compose exec airflow-webserver airflow connections add postgres_default --conn-type postgres --conn-host postgres --conn-login airflow --conn-password airflow --conn-port 5432 --conn-schema airflow
```
## 4. Bật và Kích hoạt DAG

# 4.1. Unpause DAG
```Bash

docker compose exec airflow-webserver airflow dags unpause init_schema_and_load_dimMovies
```
# 4.2. Trigger DAG
```Bash

docker compose exec airflow-webserver airflow dags trigger init_schema_and_load_dimMovies
```
## 5. Test datawarehouse
# 5.1. Truy cập Psql
```Bash

docker compose exec postgres bash
psql -U airflow -d movies
\q
exit
```