from pyspark.sql import SparkSession
import os

#os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home"

spark = SparkSession.builder \
    .appName("Covid_check") \
    .master("spark://localhost:7077") \
    .config("spark.driver.host", "192.168.2.64") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

print(f"Версия Spark: {spark.version}")
spark.range(5).show()
spark.stop()
