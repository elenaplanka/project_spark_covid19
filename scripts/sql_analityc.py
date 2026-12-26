from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home"

spark = SparkSession.builder \
    .appName("SQL_Covid") \
    .master("spark://localhost:7077") \
    .config("spark.driver.host", "192.168.2.64") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_clean_quality"
df_clean = spark.read.parquet(output_path)

total_rows = df_clean.count()

print(" Базовая статистика по диагнозам ")

df_clean.createOrReplaceTempView("clinical_data")
diagnosis_stats = spark.sql("""
    SELECT
        finding,
        COUNT(*) AS count,
        ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS percent
    FROM clinical_data
    GROUP BY finding
    ORDER BY count DESC
""")

diagnosis_stats.show(10, truncate=False)


print(" Распределение по полу и диагнозам ")
# Топ-5 диагнозов
top_rows = spark.sql("""
    SELECT finding
    FROM clinical_data
    WHERE finding IS NOT NULL
    GROUP BY finding
    ORDER BY COUNT(*) DESC
    LIMIT 5
""").collect()

top_findings = [row["finding"] for row in top_rows]

# Экранируем апострофы для SQL и задаём короткие имена колонок
pivot_items = []

for i, finding in enumerate(top_findings, start=1):
    escaped = finding.replace("'", "''")
    pivot_items.append(f"'{escaped}' AS d{i}")

pivot_values = ", ".join(pivot_items)

query = f"""
    SELECT *
    FROM (
        SELECT
            CASE
                WHEN sex IS NULL
                     OR LOWER(TRIM(sex)) IN ('', 'nan', 'null')
                THEN 'Unknown'
                ELSE UPPER(TRIM(sex))
            END AS sex,
            COALESCE(finding, 'Other') AS finding
        FROM clinical_data
    )
    PIVOT (
        COUNT(*) FOR finding IN ({pivot_values})
    )
    ORDER BY sex
"""

distribution = spark.sql(query)
distribution.show(truncate=False)

# Чтобы сопоставить имена d1, d2 и т. д. с диагнозами
for i, finding in enumerate(top_findings, start=1):
    print(f"d{i}: {finding}")

#sex_diagnosis_stats = spark.sql("""
#    SELECT
#        COALESCE(sex, 'Unknown') AS sex,
#        COALESCE(finding, 'Unknown') AS finding,
#        COUNT(*) AS count
#    FROM clinical_data
#    GROUP BY COALESCE(sex, 'Unknown'), COALESCE(finding, 'Unknown')
#    ORDER BY sex, count DESC
#""")
#
#sex_diagnosis_stats.show()



print("\n Оконная функция (топ-3 по возрасту в каждой группе диагнозов)")
top3_diagnosis = spark.sql("""
    SELECT patientid, finding, age, age_rank
    FROM (
        SELECT
            patientid,
            finding,
            CAST(age AS DOUBLE) AS age,
            ROW_NUMBER() OVER (
                PARTITION BY finding
                ORDER BY CAST(age AS DOUBLE) DESC
            ) AS age_rank
        FROM clinical_data
        WHERE age IS NOT NULL
    ) ranked
    WHERE age_rank <= 3
    ORDER BY finding, age_rank
""")

top3_diagnosis.show(100, truncate=False)

print("\n Анализ временных трендов по датам исследований - Тренд по годам ")
spark.sql("""
    SELECT
        YEAR(date_parsed) AS yr,
        COUNT(*) AS cnt
    FROM clinical_data
    WHERE date_parsed IS NOT NULL
    GROUP BY YEAR(date_parsed)
    ORDER BY yr
""").show()

print("\n Статистика по проекциям снимков и их связи с диагнозами ")
spark.sql("""
    WITH counts AS (
        SELECT
            COALESCE(view, 'Unknown') AS view,
            COALESCE(finding, 'Unknown') AS finding,
            COUNT(*) AS image_count
        FROM clinical_data
        GROUP BY COALESCE(view, 'Unknown'), COALESCE(finding, 'Unknown')
    )
    SELECT
        view,
        finding,
        image_count,
        ROUND(
            image_count * 100.0
            / SUM(image_count) OVER (PARTITION BY view),
            2
        ) AS percent_within_view
    FROM counts
    ORDER BY view, image_count DESC
""").show(20, truncate=False)

spark.stop()