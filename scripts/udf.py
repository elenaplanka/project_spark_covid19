from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, IntegerType
from pyspark.sql.types import StringType
import math
import os
import random

#os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home"

spark = SparkSession.builder \
    .appName("Covid_UDF") \
    .master("spark://localhost:7077") \
    .config("spark.driver.host", "192.168.2.64") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_clean_quality"
df_clean = spark.read.parquet(output_path)

#Реализация пользовательской функции для категоризации возраста
def categorize_age(value):
    if value is None:
        return "Unknown"
    try:
        age = float(value)
    except (TypeError, ValueError):
        return "Unknown"
    if math.isnan(age) or age < 0 or age > 120:
        return "Unknown"
    elif age < 18:
        return "Under 18"
    elif age < 40:
        return "18–39"
    elif age < 60:
        return "40–59"
    else:
        return "60+"

categorize_age_udf = F.udf(categorize_age, StringType())

df_clean = df_clean.withColumn(
    "age_category",
    categorize_age_udf(F.col("age"))
)
df_clean.select("age", "age_category").show(20, truncate=False)

#Унификация диагнозов - будем использовать встроенные возможности Spark  для  больших датасетов - оптимальнее

finding = F.lower(F.trim(F.col("finding")))

unknown_finding = (
    F.col("finding").isNull()
    | finding.isin("", "unknown", "todo", "no finding")
)

# Категория диагноза
diagnosis_group = (
    F.when(unknown_finding & (finding == "no finding"), "No finding")
     .when(unknown_finding, "Unknown")
     .when(
         finding.contains("covid-19")
         | finding.contains("covid19")
         | finding.contains("sars-cov-2"),
         "COVID-19"
     )
     .when(finding.contains("influenza"), "Viral pneumonia")
     .when(finding.contains("viral"), "Viral pneumonia")
     .when(finding.contains("bacterial"), "Bacterial pneumonia")
     .when(finding.contains("fungal"), "Fungal pneumonia")
     .when(finding.contains("tuberculosis"), "Tuberculosis")
     .when(finding.contains("aspiration"), "Aspiration pneumonia")
     .when(finding.contains("lipoid"), "Lipoid pneumonia")
     .when(finding == "pneumonia", "Pneumonia, unspecified")
     .otherwise("Other / review")
)

# Возбудитель или подтип
pathogen = (
    F.when(unknown_finding, "Unknown")
     .when(
         finding.contains("covid-19")
         | finding.contains("covid19")
         | finding.contains("sars-cov-2"),
         "SARS-CoV-2"
     )
     .when(finding.contains("h1n1"), "H1N1")
     .when(finding.contains("influenza"), "Influenza")
     .when(finding.contains("streptococcus"), "Streptococcus")
     .when(finding.contains("chlamydophila"), "Chlamydophila")
     .when(finding.contains("e.coli"), "E. coli")
     .when(finding.contains("klebsiella"), "Klebsiella")
     .when(finding.contains("legionella"), "Legionella")
     .when(finding.contains("mycoplasma"), "Mycoplasma")
     .when(finding.contains("nocardia"), "Nocardia")
     .when(finding.contains("staphylococcus"), "Staphylococcus")
     .when(finding.contains("pneumocystis"), "Pneumocystis")
     .when(finding.contains("aspergillosis"), "Aspergillosis")
     .when(finding.contains("/sars"), "SARS")
     .when(finding.contains("mers-cov"), "MERS-CoV")
     .when(finding.contains("varicella"), "Varicella")
     .when(finding.contains("herpes"), "Herpes")
     .otherwise("Unknown")
)

# 1 = COVID; 0 = указан другой диагноз; null = статус неизвестен
is_covid = (
    F.when(
        finding.contains("covid-19")
        | finding.contains("covid19")
        | finding.contains("sars-cov-2"),
        F.lit(1)
    )
    .when(unknown_finding, F.lit(None).cast("int"))
    .otherwise(F.lit(0))
)

df_clean = (
    df_clean
    .withColumn("diagnosis_group", diagnosis_group)
    .withColumn("pathogen", pathogen)
    .withColumn("is_covid", is_covid)
)

df_clean.select(
    "finding", "diagnosis_group", "pathogen", "is_covid"
).show(50, truncate=False)




print("\Фильтрация")
## фильтруем невыставленные диагнозы и значения todo
finding_norm = F.lower(F.trim(F.col("finding")))

excluded = (
    F.col("finding").isNull()
    | finding_norm.isin("", "unknown", "todo", "no finding")
)

before = df_clean.count()

df_clean = df_clean.filter(~excluded)

after = df_clean.count()

print(f"Удалено строк: {before - after}")
print(f"Осталось строк: {after}")


print(" Сохранение в Parquet")
output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_final"

df_clean.write \
    .mode("overwrite") \
    .parquet(output_path)

print(f"Датасет сохранён: {output_path}")
spark.stop()