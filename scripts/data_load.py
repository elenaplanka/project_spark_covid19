from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

#os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home"

spark = SparkSession.builder \
    .appName("CovidDataLoad") \
    .master("spark://localhost:7077") \
    .config("spark.driver.host", "192.168.2.64") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

#df = spark.read.csv("/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/thermopoints.csv", header=True, sep=';')
df = spark.read.csv("/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/metadata.csv", header=True, sep=',')

print("Схема данных:")
df.printSchema()
print("\nПервые 5 строк:")
df.show(5)
print(f"\nВсего строк: {df.count()}")

columns_to_keep = [
    "patientid",
    "age",
    "sex",
    "finding",
    "view",
    "date"
]

print(f"\nДля анализа и вычислений берем следующие признаки")
df_clean = df.select(*columns_to_keep)
df_clean = df_clean.withColumn("age", F.col("age").cast("double"))
df_clean.printSchema()
df_clean.show(5, truncate=False)



print(f"\nСохраним наш рабочий датасет в формате Parquet:")

output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_clean"

df_clean.write \
    .mode("overwrite") \
    .parquet(output_path)

spark.stop()
