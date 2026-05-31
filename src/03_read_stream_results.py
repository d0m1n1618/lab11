from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder \
        .appName("LAB11_ReadStreamingResults") \
        .master("local[1]") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    path = "data/output_stream/window_summary"
    print("Wczytywanie wyników zapisanych przez streaming jako zwykły DataFrame batch...")
    df = spark.read.parquet(path)
    print("Schemat wyników:")
    df.printSchema()
    print("Podgląd wyników:")
    df.show(50, truncate=False)
    spark.stop()

if __name__ == "__main__":
    main()