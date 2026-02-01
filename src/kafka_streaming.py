"""
Spark Structured Streaming - Kafka source.
Consumes JSON messages from Kafka, parses them, and computes a windowed average temperature.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def main() -> None:
    spark = (
        SparkSession.builder.appName("KafkaStreamingTemperature")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("sensor_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("temperature", DoubleType(), True),
        ]
    )

    kafka_bootstrap = "kafka:9092"
    topic = "sensor-temperatures"
    checkpoint_path = "/opt/spark/checkpoints/kafka_streaming"

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json")
        .select(from_json(col("json"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
    )

    aggregated = (
        parsed.groupBy(window(col("event_time"), "1 minute"))
        .agg(avg(col("temperature")).alias("avg_temperature"))
        .orderBy("window")
    )

    query = (
        aggregated.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint_path)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
