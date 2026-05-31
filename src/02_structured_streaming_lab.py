from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    round,
    to_timestamp,
    window
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


def main():
    spark = SparkSession.builder \
        .appName("LAB11_StructuredStreaming") \
        .master("local[1]") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print("Spark version:", spark.version)

    schema = StructType([
        StructField("event_time", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
    ])

    df = spark.readStream \
        .schema(schema) \
        .option("header", True) \
        .csv("data/input_stream")

    print("Czy DataFrame jest strumieniowy:", df.isStreaming)

    cleaned_df = df \
        .withColumn("event_time", to_timestamp(col("event_time"))) \
        .filter(col("event_time").isNotNull()) \
        .filter(col("amount").isNotNull()) \
        .filter(col("amount") > 0) \
        .select("event_time", "user_id", "category", "amount", "status")

    print("Schemat po czyszczeniu:")
    cleaned_df.printSchema()

    paid_events = cleaned_df \
        .filter(col("status") == "paid") \
        .withColumn("amount_with_fee", round(col("amount") * 1.05, 2))

    category_summary = paid_events \
        .groupBy("category") \
        .agg(
            count("*").alias("events_count"),
            round(spark_sum("amount"), 2).alias("total_amount"),
            round(spark_sum("amount_with_fee"), 2).alias("total_amount_with_fee")
        )

    window_summary = paid_events \
        .withWatermark("event_time", "10 minutes") \
        .groupBy(
            window(col("event_time"), "10 minutes"),
            col("category")
        ) \
        .agg(
            count("*").alias("events_count"),
            round(spark_sum("amount"), 2).alias("total_amount")
        )

    sliding_window_summary = paid_events \
        .withWatermark("event_time", "10 minutes") \
        .groupBy(
            window(col("event_time"), "10 minutes", "5 minutes"),
            col("category")
        ) \
        .agg(
            count("*").alias("events_count"),
            round(spark_sum("amount"), 2).alias("total_amount")
        )

    console_query = category_summary.writeStream \
        .format("console") \
        .outputMode("complete") \
        .option("truncate", False) \
        .queryName("category_summary_console") \
        .start()

    window_console_query = window_summary.writeStream \
        .format("console") \
        .outputMode("update") \
        .option("truncate", False) \
        .queryName("window_summary_console") \
        .start()

    file_query = window_summary.writeStream \
        .format("parquet") \
        .outputMode("append") \
        .option("path", "data/output_stream/window_summary") \
        .option("checkpointLocation", "checkpoints/window_summary") \
        .queryName("window_summary_file") \
        .start()

    sliding_console_query = sliding_window_summary.writeStream \
        .format("console") \
        .outputMode("update") \
        .option("truncate", False) \
        .queryName("sliding_window_summary_console") \
        .start()

    print("Structured Streaming działa.")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()