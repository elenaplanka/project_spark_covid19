from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

#os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home"

spark = SparkSession.builder \
    .appName("Covid_quality") \
    .master("spark://localhost:7077") \
    .config("spark.driver.host", "192.168.2.64") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .getOrCreate()

#df = spark.read.csv("/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/metadata.csv", header=True, sep=',')
output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_clean"
df_clean = spark.read.parquet(output_path)

#
print("Выведем уникальные  значения колонок sex, finding, view - это поможет оценить ранжированность данных ")
#for c in ["sex", "finding", "view"]:
#    print(f"\nУникальные значения столбца {c}:")
#    df_clean.select(c).distinct().orderBy(c).show(50, truncate=False)
#
for c in ["sex", "finding", "view"]:
    print(f"\nЧастота значений столбца {c}:")
    df_clean.groupBy(c).count().orderBy("count", ascending=False).show(100, truncate=False)



# Уберем пробелы по краям строк и пусть  пустые строки  будут пропусками
for c in ["patientid", "age", "sex", "finding", "view", "date"]:
    df_clean = df_clean.withColumn(
        c,
        F.when(
            F.trim(F.col(c)) == "",
            None
        ).otherwise(F.trim(F.col(c)))
    )

# Возраст - число
df_clean = df_clean.withColumn("age", F.col("age").cast("double"))

# КОлонку  датв - приведем к формату  дата
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

raw = F.trim(F.col("date").cast("string"))

df_clean = (
    df_clean
    .withColumn("date_raw", raw)
    .withColumn(
        "date_parsed",
        F.coalesce(
            F.to_date(raw, "MMMM d, yyyy"),
            F.to_date(raw, "MMM d, yyyy"),
            F.to_date(raw, "M/d/yyyy"),
            F.to_date(raw, "MM/dd/yy"),
            F.to_date(raw, "d MMMM yyyy")
        )
    )
)

df_clean.filter(
    F.col("date_raw").isNotNull() & F.col("date_parsed").isNull()
).select("date_raw").distinct().show(100, truncate=False)

unparsed_dates = (
    df_clean
    .filter(
        F.col("date_raw").isNotNull()
        & F.col("date_parsed").isNull()
    )
    .select("date_raw")
    .distinct()
    .orderBy("date_raw")
    .collect()
)
print(f"Необработанные даты:")
print([row["date_raw"] for row in unparsed_dates])

# Заполнить пропуски в возрасте медианой
median_age = df_clean.approxQuantile("age", [0.5], 0.01)[0]

if median_age is not None:
    df_clean = df_clean.fillna({"age": median_age})


# Заполнить пропуски в категориальных полях
df_clean = df_clean.fillna({
    "sex": "Unknown",
    "finding": "Unknown",
    "view": "Unknown"
})

# Унифицируем  диагнозы

finding_norm = F.lower(F.trim(F.col("finding")))

# COVID-19 и SARS-CoV-2 считаем COVID;
# Unknown, todo, No Finding и null — неопределённые значения.
is_covid = finding_norm.rlike(r"covid[\s-]*19|sars[\s-]*cov[\s-]*2")

is_unknown = (
    F.col("finding").isNull()
    | finding_norm.isin("unknown", "todo", "no finding", "")
)

df_clean = (
    df_clean
    .withColumn(
        "covid_status",
        F.when(is_covid, "COVID")
         .when(is_unknown, "Unknown")
         .otherwise("Non-COVID")
    )
    .withColumn(
        "noncovid_variant",
        F.when(is_covid, None)
         .when(is_unknown, "Unknown / no finding")
         .otherwise(F.trim(F.col("finding")))
    )
)

# Улаляем полностью совпадающие строки
rows_before = df_clean.count()
df_clean = df_clean.dropDuplicates()
rows_after = df_clean.count()

duplicates_removed = rows_before - rows_after

print(f"Строк до удаления дубликатов: {rows_before}")
print(f"Строк после удаления дубликатов: {rows_after}")
print(f"Удалено дубликатов: {duplicates_removed}")

df_clean.show(10, truncate=False)

print(f"\nСохраним результат обработки в covid19/data/df_clean_quality:")
output_path = "/Users/kocenkovaelena/MIFI/3_semestr/BigData/covid19/data/df_clean_quality"

df_clean.write \
    .mode("overwrite") \
    .parquet(output_path)

spark.stop()