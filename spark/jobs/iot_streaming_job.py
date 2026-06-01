try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, expr, from_json, when
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
except ModuleNotFoundError:
    SparkSession = None
    col = expr = from_json = when = None
    DoubleType = IntegerType = StringType = StructField = StructType = None

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
KAFKA_TOPIC = "iot-sensors"
OUTPUT_PATH = "/opt/spark-data/analytics"
CHECKPOINT_PATH = "/opt/spark-data/checkpoints/iot-stream"


def classify_alert(temperature, co2, energy):
    if temperature > 35:
        return "HIGH_TEMPERATURE"
    if co2 > 1500:
        return "HIGH_CO2"
    if energy > 9:
        return "HIGH_ENERGY"
    return "NORMAL"


def sensor_schema():
    return StructType(
        [
            StructField("device_id", StringType(), False),
            StructField("device_type", StringType(), False),
            StructField("location", StringType(), False),
            StructField("temperature", DoubleType(), False),
            StructField("humidity", DoubleType(), False),
            StructField("light", DoubleType(), False),
            StructField("motion", IntegerType(), False),
            StructField("co2", DoubleType(), False),
            StructField("energy", DoubleType(), False),
            StructField("timestamp", StringType(), False),
        ]
    )


def build_processed_stream(kafka_df):
    parsed = kafka_df.select(
        from_json(col("value").cast("string"), sensor_schema()).alias("event")
    ).select("event.*")

    return parsed.withColumn(
        "alert",
        when(col("temperature") > 35, "HIGH_TEMPERATURE")
        .when(col("co2") > 1500, "HIGH_CO2")
        .when(col("energy") > 9, "HIGH_ENERGY")
        .otherwise("NORMAL"),
    ).withColumn("event_time", expr("to_timestamp(timestamp)"))


def main():
    spark = (
        SparkSession.builder.appName("IoT Big Data Streaming Analytics")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    processed = build_processed_stream(kafka_df)

    query = (
        processed.writeStream.format("parquet")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
