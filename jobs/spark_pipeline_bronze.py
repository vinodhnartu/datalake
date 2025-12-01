from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_date

spark = (SparkSession.builder
    .appName("bronze_ingest")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "admin12345")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate())

kafka_servers = "kafka:9092"

def write_raw(topic, out_prefix):
    df = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load())

    raw = (df.selectExpr("CAST(value AS STRING) as json_str")
            .withColumn("ingestion_ts", current_timestamp())
            .withColumn("ingestion_date", to_date(col("ingestion_ts"))))

    (raw.writeStream
        .format("json")
        .option("path", f"s3a://{out_prefix}/ingestion_date={{ingestion_date}}")
        .option("checkpointLocation", f"s3a://{out_prefix}/_chk_{topic}")
        .outputMode("append")
        .start())

write_raw("sensors_raw", "farmfuture-raw/sensors")
write_raw("weather_device_raw", "farmfuture-raw/weather/device")
write_raw("weather_api_raw", "farmfuture-raw/weather/api")

spark.streams.awaitAnyTermination()
