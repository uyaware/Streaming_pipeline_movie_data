from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

import pandas as pd
import json
import io
import logging
import time


log = logging.getLogger(__name__)

POSTGRES_CONN_ID = "postgres_default" 
TARGET_DB_NAME = "movies"
MOVIES_FILE = "/opt/airflow/data/movies.csv"
LINKS_FILE = "/opt/airflow/data/links.csv"
RATINGS_FILE = "/opt/airflow/data/batch_0000.csv"
TAGS_FILE = "/opt/airflow/data/tags.csv"

# Cấu hình Kafka
KAFKA_BOOTSTRAP_SERVERS = "broker:29092"
RATINGS_TOPIC = "ratings_topic"
TAGS_TOPIC = "tags_topic"
SPARK_CONSUMER_SCRIPT = "/opt/airflow/dags/spark_consumer.py" 


def create_db_and_schema():
    log.info(f"Đang kiểm tra và tạo Database: {TARGET_DB_NAME}")
    try:
        temp_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID, database='postgres')
        
        # Đóng mọi kết nối đến DB movies
        temp_hook.run(f"""
            SELECT pg_terminate_backend(pg_stat_activity.pid)
            FROM pg_stat_activity
            WHERE pg_stat_activity.datname = '{TARGET_DB_NAME}'
              AND pid <> pg_backend_pid();
        """, autocommit=True)
        
        temp_hook.run(f"DROP DATABASE IF EXISTS {TARGET_DB_NAME};", autocommit=True)
        temp_hook.run(f"CREATE DATABASE {TARGET_DB_NAME};", autocommit=True)
        
        log.info(f"Database {TARGET_DB_NAME} đã được tạo thành công.")
    except Exception as e:
        log.error(f"Lỗi khi tạo database: {e}")
        raise

    # Kết nối đến db movies để tạo bảng
    movies_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID, database=TARGET_DB_NAME)
    
    # Định nghĩa schema cho Dim và Fact TABLES
    create_table_sql = f"""
    -- Bảng Chiều (Dimension Table)
    DROP TABLE IF EXISTS dimMovies CASCADE;
    CREATE TABLE dimMovies (
        movieid INT PRIMARY KEY,
        title TEXT NOT NULL,
        genres TEXT,
        year INT,
        imdbid INT,
        tmdbid INT
    );
    
    DROP TABLE IF EXISTS factRatings CASCADE;
    CREATE TABLE factRatings (
        userid INT NOT NULL,
        movieid INT NOT NULL,
        rating FLOAT NOT NULL,
        timestamp BIGINT NOT NULL,
        
        event_date DATE,
        event_quarter INT,
        event_year INT,
        event_month INT,
        event_day INT,
        
        PRIMARY KEY (userid, movieid),
        CONSTRAINT fk_movie_ratings
            FOREIGN KEY(movieid) 
            REFERENCES dimMovies(movieid)
    );
    
    DROP TABLE IF EXISTS factTags CASCADE;
    CREATE TABLE factTags (
        userid INT NOT NULL,
        movieid INT NOT NULL,
        tag TEXT NOT NULL,
        timestamp BIGINT NOT NULL,
        
        event_date DATE,
        event_quarter INT,
        event_year INT,
        event_month INT,
        event_day INT,
        
        PRIMARY KEY (userid, movieid, tag, timestamp), 
        CONSTRAINT fk_movie_tags
            FOREIGN KEY(movieid) 
            REFERENCES dimMovies(movieid)
    );
    """
    movies_hook.run(create_table_sql)
    log.info("Tạo bảng dimMovies, factRatings, và factTags thành công với schema thời gian mới.")


def process_and_load_dim_data():
    log.info(f"Đọc {MOVIES_FILE} và {LINKS_FILE}")
    movies_df = pd.read_csv(MOVIES_FILE)
    links_df = pd.read_csv(LINKS_FILE)
    
    for df in [movies_df, links_df]:
        df.columns = df.columns.str.lower()
        
    log.info("Tách Year từ Title...")
    movies_df['year'] = movies_df['title'].str.extract(r'\((\d{4})\)$').fillna(0).astype(int)
    
    log.info("Xử lý giá trị NaN và ép kiểu...")
    movies_df.dropna(subset=['movieid'], inplace=True)
    links_df.dropna(subset=['movieid'], inplace=True)
    links_df.loc[:, 'imdbid'] = links_df['imdbid'].fillna(0)
    links_df.loc[:, 'tmdbid'] = links_df['tmdbid'].fillna(0)
    
    movies_df['movieid'] = movies_df['movieid'].astype(int)
    links_df['movieid'] = links_df['movieid'].astype(int)
    links_df['imdbid'] = links_df['imdbid'].astype('Int64')
    links_df['tmdbid'] = links_df['tmdbid'].astype('Int64')

    log.info("JOIN movies và links")
    final_df = movies_df.merge(links_df, on='movieid', how='inner')
    final_df = final_df[['movieid', 'title', 'genres', 'year', 'imdbid', 'tmdbid']]
    
    log.info(f"Bắt đầu load {len(final_df)} hàng vào dimMovies bằng COPY...")
    movies_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID, database=TARGET_DB_NAME)
    
    csv_buffer = io.StringIO()
    final_df.to_csv(csv_buffer, index=False, header=False, sep='\t', encoding='utf8')
    csv_buffer.seek(0)
    
    copy_sql = "COPY dimMovies FROM stdin WITH (FORMAT csv, DELIMITER E'\\t', ENCODING 'UTF8')"
    
    conn = movies_hook.get_conn()
    cursor = conn.cursor()
    
    try:
        cursor.copy_expert(copy_sql, csv_buffer)
        conn.commit()
        log.info("Load dữ liệu vào dimMovies hoàn tất.")
    except Exception as e:
        conn.rollback()
        log.error(f"LỖI khi COPY dữ liệu: {e}")
        raise
    finally:
        cursor.close()
        conn.close()

def create_kafka_topics():
    admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    existing_topics = admin_client.list_topics()
    topics_to_create = []
    topic_list = [RATINGS_TOPIC, TAGS_TOPIC]
    for topic in topic_list:
        if topic not in existing_topics:
            topics_to_create.append(NewTopic(name=topic, num_partitions=1, replication_factor=1))
            log.info(f"Create new topic: {topic}")
    if topics_to_create:
        admin_client.create_topics(new_topics=topics_to_create)

def stream_ratings_to_kafka():
    """Producer cho topic ratings"""
    log.info("Khởi tạo Kafka Producer cho ratings...")
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    log.info(f"Đọc file {RATINGS_FILE}...")
    ratings_df = pd.read_csv(RATINGS_FILE)
    ratings_df.columns = ratings_df.columns.str.lower()
    ratings_df = ratings_df.astype({
        "userid": int, "movieid": int, "rating": float, "timestamp": int
    })

    log.info(f"Streaming {len(ratings_df)} records vào topic '{RATINGS_TOPIC}'...")
    for row in ratings_df.to_dict('records'):
        producer.send(RATINGS_TOPIC, value=row)
        time.sleep(0.0001)
    
    producer.flush()
    producer.close()
    log.info("Đã stream xong dữ liệu ratings.")


def stream_tags_to_kafka():
    """Producer cho topic tags"""
    log.info("Khởi tạo Kafka Producer cho tags...")
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    log.info(f"Đọc file {TAGS_FILE}...")
    tags_df = pd.read_csv(TAGS_FILE)
    tags_df.columns = tags_df.columns.str.lower()
    tags_df = tags_df.astype({
        "userid": int, "movieid": int, "timestamp": int
    })
    tags_df["tag"] = tags_df["tag"].astype(str)

    log.info(f"Streaming {len(tags_df)} records vào topic '{TAGS_TOPIC}'...")
    for row in tags_df.to_dict('records'):
        producer.send(TAGS_TOPIC, value=row)
        time.sleep(0.0001)
    
    producer.flush()
    producer.close()
    log.info("Đã stream xong dữ liệu tags.")
        
# --- Định nghĩa DAG ---
with DAG(
    dag_id="stream_movies_pipeline",
    start_date=days_ago(0),
    schedule_interval=None, 
    catchup=False,
    default_args={
        "owner": "tranuy",
        "retries": 0,
    }
) as dag:

    create_schema_task = PythonOperator(
        task_id="create_schema",
        python_callable=create_db_and_schema,
    )
    
    process_dim_tables_task = PythonOperator(
        task_id="process_dim_tables",
        python_callable=process_and_load_dim_data,
    )
    
    create_kafka_topics_task = PythonOperator(
        task_id="create_kafka_topics",
        python_callable=create_kafka_topics
    )
    
    stream_ratings_to_kafka_task = PythonOperator(
        task_id="stream_ratings_to_kafka",
        python_callable=stream_ratings_to_kafka
    )
    
    stream_tags_to_kafka_task = PythonOperator(
        task_id="stream_tags_to_kafka",
        python_callable=stream_tags_to_kafka
    )
    
    
    
    create_schema_task >> process_dim_tables_task >> create_kafka_topics_task >> [stream_ratings_to_kafka_task, stream_tags_to_kafka_task]
    