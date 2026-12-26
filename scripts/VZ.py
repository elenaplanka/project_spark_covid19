from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import os

#os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-21-openjdk-amd64"

spark = SparkSession.builder \
    .appName("VZ") \
    .master("spark://localhost:7077") \
    .config("spark.driver.host", "192.168.2.64") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

print(" Подготовка данных")
output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_final"
df_final = spark.read.parquet(output_path)


# Круговая диаграмма распределения диагнозов
print("Круговая диаграмма распределения диагнозов")
diagnosis_counts = (
    df_final
    .withColumn(
        "diagnosis",
        F.when(
            F.col("diagnosis_group").isNull()
            | (F.trim(F.col("diagnosis_group")) == ""),
            "Unknown"
        ).otherwise(F.trim(F.col("diagnosis_group")))
    )
    .groupBy("diagnosis")
    .count()
    .orderBy(F.desc("count"))
)

pdf = diagnosis_counts.toPandas()

fig, ax = plt.subplots(figsize=(10, 7))

wedges, _, _ = ax.pie(
    pdf["count"],
    labels=None,
    autopct="%1.1f%%",
    startangle=90,
    pctdistance=0.75
)

ax.legend(
    wedges,
    pdf["diagnosis"],
    title="Диагноз",
    loc="center left",
    bbox_to_anchor=(1, 0.5)
)

ax.set_title("Распределение диагнозов по группам")
ax.axis("equal")
plt.tight_layout()
plt.savefig("data/finding_types.png", bbox_inches="tight")
plt.close()


print("Столбчатая диаграмма по возрастным группам")
age_counts = (
    df_final
    .groupBy("age_category")
    .count()
    .orderBy("age_category")
)

pdf = age_counts.toPandas()

plt.figure(figsize=(8, 5))
plt.bar(pdf["age_category"], pdf["count"])
plt.title("Распределение по возрастным группам")
plt.xlabel("Возрастная группа")
plt.ylabel("Количество записей")
plt.xticks(rotation=30, ha="right")
plt.tight_layout()
plt.savefig("data/age_types.png")
plt.close()


print("График временных трендов исследований")  #  взят простой отбор  подтвержденных случаев ковид по кварталам  за период 2019-2021
df_final.createOrReplaceTempView("clinical_data")

quarterly = spark.sql("""
    SELECT
        YEAR(date_parsed) AS yr,
        QUARTER(date_parsed) AS qtr,
        COUNT(*) AS study_count,
        COUNT(DISTINCT patientid) AS patient_count
    FROM clinical_data
    WHERE date_parsed >= DATE '2019-01-01'
      AND date_parsed <  DATE '2022-01-01'
      AND is_covid = 1
    GROUP BY YEAR(date_parsed), QUARTER(date_parsed)
    ORDER BY yr, qtr
""")

pdf = quarterly.toPandas()

# Добавляем кварталы без записей, чтобы на графике они отображались как 0
all_quarters = pd.period_range("2019Q1", "2021Q4", freq="Q")
pdf["quarter"] = pd.PeriodIndex(
    pdf["yr"].astype(str) + "Q" + pdf["qtr"].astype(str),
    freq="Q"
)

pdf = (
    pdf.set_index("quarter")
       .reindex(all_quarters, fill_value=0)
       .rename_axis("quarter")
       .reset_index()
)

plt.figure(figsize=(10, 5))
plt.plot(pdf["quarter"].astype(str), pdf["study_count"], marker="o")
plt.title("Подтверждённые COVID-исследования по кварталам (2019–2021)")
plt.xlabel("Квартал")
plt.ylabel("Количество записей")
plt.xticks(rotation=45)
plt.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig("data/covid_quarter.png")
plt.close()


print("Heatmap распределения диагнозов по проекциям снимков")

heatmap_data = (
    df_final
    .withColumn("view_label", F.coalesce(F.col("view"), F.lit("Unknown")))
    .withColumn(
        "diagnosis_label",
        F.coalesce(F.col("diagnosis_group"), F.lit("Unknown"))
    )
    .groupBy("diagnosis_label", "view_label")
    .count()
)

pdf = heatmap_data.toPandas()

matrix = (
    pdf.pivot(
        index="diagnosis_label",
        columns="view_label",
        values="count"
    )
    .fillna(0)
)

plt.figure(figsize=(10, max(5, len(matrix) * 0.5)))
sns.heatmap(matrix, annot=True, fmt=".0f", cmap="YlOrRd")
plt.title("Распределение диагнозов по проекциям снимков")
plt.xlabel("Проекция view")
plt.ylabel("Группа диагноза")
plt.tight_layout()
plt.savefig("data/view_heatmap.png", bbox_inches="tight")
plt.close()

print("Все графики сохранены в папку data/")
spark.stop()