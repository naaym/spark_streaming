"""
Spark Structured Streaming - File source (CSV).
Reads CSV files from an input directory, computes the global average temperature,
then prints results to the console in micro-batches.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType


def main() -> None:
    spark = (
        SparkSession.builder.appName("FileStreamingTemperature")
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

    input_path = "/opt/spark/data/input"
    checkpoint_path = "/opt/spark/checkpoints/file_streaming"
    archive_path = "/opt/spark/data/archive"

    raw_stream = (
        spark.readStream.format("csv")
        .option("header", "true")
        .schema(schema)
        .option("maxFilesPerTrigger", 1)
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", archive_path)
        .load(input_path)
    )

    stream = raw_stream.withColumn("event_time", to_timestamp(col("timestamp")))

    result = stream.select(avg(col("temperature")).alias("avg_temperature"))

    query = (
        result.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint_path)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
