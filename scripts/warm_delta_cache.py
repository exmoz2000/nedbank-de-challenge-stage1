"""Run at Docker build time to pre-download Delta JARs into the Ivy cache."""
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("local[1]") \
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0") \
    .config("spark.jars.ivy", "/root/.ivy2") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.stop()
print("Delta JARs cached successfully")
