from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd
import io
import logging

log = logging.getLogger(__name__)

POSTGRES_CONN_ID = "postgres_default" 
TARGET_DB_NAME = "movies"

def create_db_and_schema():
    log.info(f"Đang kiểm tra và tạo Database: {TARGET_DB_NAME}")
    try:
        temp_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID, database='postgres')
        
        # Đóng mọi kết nối đến DB movies nếu nó đang tồn tại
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

    # Kết nối đến db movies
    movies_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID, database=TARGET_DB_NAME)
    
    create_table_sql = f"""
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
    CREATE TABLE dimMovies (
        movieid INT PRIMARY KEY,
        title TEXT NOT NULL,
        genres TEXT,
        year INT,
        imdbid INT,
        tmdbid INT
    );
    """
    movies_hook.run(create_table_sql)
    log.info("Tạo bảng dimMovies thành công với schema mong muốn.")


def process_and_load_data():
    MOVIES_FILE = "/opt/airflow/data/movies/movies.csv"
    LINKS_FILE = "/opt/airflow/data/links/links.csv"
    
    log.info(f"Đọc {MOVIES_FILE} và {LINKS_FILE}")
    movies_df = pd.read_csv(MOVIES_FILE)
    links_df = pd.read_csv(LINKS_FILE)
    
    for df in [movies_df, links_df]:
        df.columns = df.columns.str.lower()

    
    log.info("Tách Year từ Title...")
    movies_df['year'] = movies_df['title'].str.extract(r'\((\d{4})\)$').fillna(0).astype(int)
    
    log.info("Xử lý giá trị NaN...")
    len_movies_before = len(movies_df)
    movies_df.dropna(subset=['movieid'], inplace=True)
    links_df.dropna(subset=['movieid'], inplace=True)
    
    log.info(f"Đã xóa {len_movies_before - len(movies_df)} dòng thiếu 'movieid'")


    links_df.loc[:, 'imdbid'] = links_df['imdbid'].fillna(0)
    links_df.loc[:, 'tmdbid'] = links_df['tmdbid'].fillna(0)


    log.info("Ép kiểu dữ liệu")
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

with DAG(
    dag_id="init_schema_and_load_dimMovies",
    start_date=datetime(2023, 1, 1),
    schedule_interval=None, 
    catchup=False,
    default_args={
        "owner": "tranuy",
        "retries": 0,
    }
) as dag:

    create_setup_task = PythonOperator(
        task_id="create_db_and_dim_table",
        python_callable=create_db_and_schema,
    )
    
    etl_load_task = PythonOperator(
        task_id="process_etl_and_load_data_into_dimMovies",
        python_callable=process_and_load_data,
    )
    
    create_setup_task >> etl_load_task