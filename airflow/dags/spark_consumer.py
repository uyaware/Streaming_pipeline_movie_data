import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, from_unixtime, to_date, year, month, dayofmonth, quarter
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType, LongType
)

KAFKA_BOOTSTRAP_SERVERS = "broker:29092"
RATINGS_TOPIC = "ratings_topic"
TAGS_TOPIC = "tags_topic"

POSTGRES_URL = "jdbc:postgresql://postgres:5432/movies"
POSTGRES_TABLE_RATINGS = "factRatings"
POSTGRES_TABLE_TAGS = "factTags"
POSTGRES_DRIVER = "org.postgresql.Driver"
POSTGRES_PROPERTIES = {
    "user": "airflow",
    "password": "airflow",
    "driver": POSTGRES_DRIVER
}


def main():
    logging.basicConfig(level=logging.INFO)
    log = logging.getLogger(__name__)

    log.info("Khởi tạo Spark Session...")

    spark = (
        SparkSession.builder \
        .appName("MovieStreamConsumer") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    log.info("Spark Session đã khởi tạo thành công.")
    
    ratings_schema = StructType([
        StructField("userid", IntegerType(), True),
        StructField("movieid", IntegerType(), True),
        StructField("rating", FloatType(), True),
        StructField("timestamp", LongType(), True)
    ])

    tags_schema = StructType([
        StructField("userid", IntegerType(), True),
        StructField("movieid", IntegerType(), True),
        StructField("tag", StringType(), True),
        StructField("timestamp", LongType(), True)
    ])

    log.info(f" Lắng nghe topic: {RATINGS_TOPIC}")

    df_ratings = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", RATINGS_TOPIC)
        .load()
        .select(from_json(col("value").cast("string"), ratings_schema).alias("data"))
        .select("data.*")
    )

    df_ratings_processed = (
        df_ratings
        .withColumn("event_time", from_unixtime(col("timestamp")))
        .withColumn("event_date", to_date(col("event_time")))
        .withColumn("event_year", year(col("event_date")))
        .withColumn("event_month", month(col("event_date")))
        .withColumn("event_day", dayofmonth(col("event_date")))
        .withColumn("event_quarter", quarter(col("event_date")))
        .drop("event_time")
    )

    def write_ratings_batch(batch_df, epoch_id):
        log.info(f"💾 Ghi batch {epoch_id} vào bảng {POSTGRES_TABLE_RATINGS}...")
        (
            batch_df.write
            .format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", POSTGRES_TABLE_RATINGS)
            .option("user", POSTGRES_PROPERTIES["user"])
            .option("password", POSTGRES_PROPERTIES["password"])
            .option("driver", POSTGRES_DRIVER)
            .mode("append")
            .save()
        )
        log.info(f"✅ Batch {epoch_id} ghi thành công.")

    log.info(f" Lắng nghe topic: {TAGS_TOPIC}")

    df_tags = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TAGS_TOPIC)
        .load()
        .select(from_json(col("value").cast("string"), tags_schema).alias("data"))
        .select("data.*")
    )

    df_tags_processed = (
        df_tags
        .withColumn("event_time", from_unixtime(col("timestamp")))
        .withColumn("event_date", to_date(col("event_time")))
        .withColumn("event_year", year(col("event_date")))
        .withColumn("event_month", month(col("event_date")))
        .withColumn("event_day", dayofmonth(col("event_date")))
        .withColumn("event_quarter", quarter(col("event_date")))
        .drop("event_time")
    )

    def write_tags_batch(batch_df, epoch_id):
        log.info(f" Ghi batch {epoch_id} vào bảng {POSTGRES_TABLE_TAGS}...")
        (
            batch_df.write
            .format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", POSTGRES_TABLE_TAGS)
            .option("user", POSTGRES_PROPERTIES["user"])
            .option("password", POSTGRES_PROPERTIES["password"])
            .option("driver", POSTGRES_DRIVER)
            .mode("append")
            .save()
        )
        log.info(f"Batch {epoch_id} ghi thành công.")

    log.info(" Khởi chạy stream writers...")

    query_ratings = (
        df_ratings_processed.writeStream
        .foreachBatch(write_ratings_batch)
        .outputMode("update")
        .start()
    )

    query_tags = (
        df_tags_processed.writeStream
        .foreachBatch(write_tags_batch)
        .outputMode("update")
        .start()
    )

    log.info(" Đang chờ các stream kết thúc...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
