from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, to_date, when, lit, current_timestamp
from pyspark.sql.types import *

spark = (SparkSession.builder
    .appName("silver_transform")
    .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.ice.catalog-impl", "org.apache.iceberg.rest.RESTCatalog")
    .config("spark.sql.catalog.ice.uri", "http://iceberg-rest:8181")
    .config("spark.sql.catalog.ice.warehouse", "s3://iceberg-warehouse/")
    .config("spark.sql.catalog.ice.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "admin12345")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate())

kafka = "kafka:9092"

schema = StructType([
    StructField("mac_address", StringType()),
    StructField("customer_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("lat", DoubleType()),
    StructField("long", DoubleType()),
    StructField("tempC", DoubleType()),
    StructField("hum", DoubleType()),
    StructField("ph", DoubleType()),
    StructField("ec", DoubleType()),
    StructField("N", DoubleType()),
    StructField("P", DoubleType()),
    StructField("K", DoubleType())
])

def process(topic, domain):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", kafka)
           .option("subscribe", topic)
           .load())

    parsed = (raw.select(from_json(col("value").cast("string"), schema).alias("j"))
        .select("j.*")
        .withColumn("timestamp_ts", to_timestamp(col("timestamp")))
        .withColumn("date", to_date(col("timestamp_ts")))
        .withColumn("created_at", current_timestamp()))

    valid = (parsed.withColumn(
        "is_valid",
        when( (col("tempC") >= -10) & (col("tempC") <= 60)
           & (col("hum") >= 0) & (col("hum") <= 100)
           & (col("ph") >= 0) & (col("ph") <= 14)
           & (col("ec") >= 0)
           & (col("N") >= 0) & (col("P") >= 0) & (col("K") >= 0)
           & col("timestamp_ts").isNotNull()
           & col("lat").isNotNull() & col("long").isNotNull(), lit(True))
        .otherwise(lit(False))
    ))

    good = (valid.filter(col("is_valid") == True)
        .selectExpr(
            "mac_address","customer_id","timestamp_ts as timestamp",
            "date",
            "cast(null as string) as slot",
            "lat","long",
            "tempC as temperature_c",
            "hum as humidity_pct",
            "cast(null as double) as soil_moisture_value",
            "cast(null as double) as soil_moisture_percentage_l1",
            "cast(null as double) as soil_moisture_percentage_l2",
            "ph","ec","N as nitrogen","P as phosphorous","K as potassium",
            "cast(null as double) as voltage",
            "cast(null as double) as solar_radiation",
            "cast(null as double) as lux",
            "created_at",
            "cast(null as string) as source_file"
        ))

    bad = valid.filter(col("is_valid") == False)

    (good.writeStream
        .format("iceberg")
        .option("path", "ice:default.sensor_readings")
        .option("checkpointLocation", f"s3a://farmfuture-silver/_chk_{domain}")
        .outputMode("append")
        .start())

    (bad.writeStream
        .format("json")
        .option("path", f"s3a://farmfuture-raw/quarantine/{domain}/ingestion_date={{date}}")
        .option("checkpointLocation", f"s3a://farmfuture-raw/quarantine/_chk_{domain}")
        .outputMode("append")
        .start())

process("sensors_raw", "sensors")
spark.streams.awaitAnyTermination()
