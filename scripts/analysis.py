from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Initialize Spark and Hive

spark = (
    SparkSession.builder
    .appName("PakistanFinanceAnalytics")
    .master("local[*]")
    .config(
        "spark.sql.warehouse.dir",
        "/app/warehouse/tables"
    )
    .config(
        "spark.hadoop.javax.jdo.option.ConnectionURL",
        "jdbc:derby:;databaseName=/app/warehouse/metastore_db;create=true"
    )
    .config("spark.sql.shuffle.partitions", "8")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# 2. Load CSV dataset

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv("/app/data/sales.csv")
)


# 3. Initial data exploration

df.show(10, truncate=False)

df.printSchema()

print("Total rows:", df.count())
print("Total columns:", len(df.columns))
print(df.columns)


# 4. Rename columns

rename_col = {
    "Dataset Name": "set_name",
    "Observation Date": "Obs_date",
    "Series Key": "series_key",
    "Series Display Name": "series_display_name",
    "Observation Value": "Obs_value",
    "Unit": "unit",
    "Observation Status": "Obs_status",
    "Observation Status Comment": "Obs_status_comment",
    "Sequence No.": "sequence_no",
    "Series name": "series_name"
}

for old_name, new_name in rename_col.items():
    df = df.withColumnRenamed(old_name, new_name)

print("Renamed columns:", df.columns)


# 5. Check missing values

missing_values = df.select([
    F.sum(
        F.when(
            F.col(c).isNull()
            | (F.trim(F.col(c)) == "")
            | (F.trim(F.col(c)) == "\\N")
            | (F.trim(F.col(c)) == "#REF!"),
            1
        ).otherwise(0)
    ).alias(c)
    for c in df.columns
])

print("Missing values before cleaning:")

missing_values.show(truncate=False)


# 6. Clean string columns

missing_markers = ["", "\\N", "#REF!"]

for column, dtype in df.dtypes:
    if dtype == "string":
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)).isin(missing_markers),
                None
            ).otherwise(
                F.trim(F.col(column))
            )
        )


# 7. Remove completely empty rows

df = df.dropna(how="all")


# 8. Convert data types

df = (
    df.withColumn(
        "Obs_date",
        F.to_date(F.col("Obs_date"), "dd-MMM-yyyy")
    )
    .withColumn(
        "Obs_value",
        F.col("Obs_value").cast("decimal(30,10)")
    )
    .withColumn(
        "sequence_no",
        F.col("sequence_no").cast("integer")
    )
)


# 9. Remove exact duplicates

df = df.dropDuplicates()


# 10. Inspect cleaned dataset

print("Cleaned dataset:")

df.printSchema()

df.show(10, truncate=False)

print("Cleaned row count:", df.count())


# 11. Verify Hive

print("Hive catalog:",
      spark.conf.get("spark.sql.catalogImplementation"))

spark.sql("SHOW DATABASES").show()

print("Data cleaning completed successfully.")




#data transformation (Obs_date variables)

df = df.withColumn(
	"year",
	F.year(F.col("Obs_date"))
)


df = df.withColumn(
	"month",
	F.month(F.col("Obs_date"))
)

df = df.withColumn(
        "month_name",
        F.month(F.col("Obs_date"))
)

df = df.withColumn(
        "quarter",
        F.quarter(F.col("Obs_date"))
)

df = df.withColumn(
        "day",
        F.day(F.col("Obs_date"))
)

df = df.withColumn(
        "year_month",
        F.date_format(F.col("Obs_date"), "yyyy-MM")
)


df = df.withColumn(
    "year_quarter",
    F.concat(
        F.year(F.col("Obs_date")),
        F.lit("-Q"),
        F.quarter(F.col("Obs_date"))
    )
)


df.select(
	"Obs_date",
	"year",
	"month",
	"quarter",
	"year_quarter",
	"year_month"
).show(10)


df.groupBy(
    "set_name",
    "series_key",
    "unit"
).agg(
    F.countDistinct("Obs_date").alias("total_dates"),
    F.min("Obs_date").alias("first_date"),
    F.max("Obs_date").alias("last_date")
).show(20, truncate=False)

finance_window = Window.partitionBy(
    "set_name",
    "series_key",
    "unit"
).orderBy("Obs_date")


df = df.withColumn(
    "previous_value",
    F.lag("Obs_value", 1).over(finance_window)
)

df.select(
    "series_key",
    "Obs_date",
    "Obs_value",
    "previous_value"
).orderBy(
    "series_key",
    "Obs_date"
).show(20, truncate=False)

df = df.withColumn(
	"absolute_change",
	F.col("Obs_value") - F.col("previous_value")
)

df = df.withColumn(
	"percentage_change",
	F.when(
		F.col("previous_value") > 0,
		F.round(
			(F.col("absolute_change") / F.col("previous_value"))*100 ,2
		)
	).otherwise(None)
)

df = df.withColumn(
	"trend_direction",
	F.when(
		F.col("absolute_change")>0, "Increasing"
	).when(
		F.col("absolute_change")<0, "Decreasing"
	).when(
		F.col("absolute_change")==0, "Unchanged"
	).otherwise(None)
)


df.select(
    "set_name",
    "series_key",
    "Obs_date",
    "Obs_value",
    "previous_value",
    "absolute_change",
    "percentage_change",
    "trend_direction"
).orderBy(
    "series_key",
    "Obs_date"
).show(20, truncate=False)

df = df.withColumn(
    "previous_date",
    F.lag("Obs_date", 1).over(finance_window)
)

df = df.withColumn(
    "days_between",
    F.datediff(
        F.col("Obs_date"),
        F.col("previous_date")
    )
)

df.groupBy("days_between").count().orderBy(
    F.desc("count")
).show(20)

df = df.withColumn(
    "previous_year_value",
    F.lag("Obs_value", 52).over(finance_window)
)

df = df.withColumn(
    "yoy_growth",
    F.when(
        F.col("previous_year_value") > 0,
        F.round(
            (
                (F.col("Obs_value") - F.col("previous_year_value"))
                / F.col("previous_year_value")
            ) * 100,
            2
        )
    ).otherwise(None)
)

df.filter(
	F.col("yoy_growth").isNotNull()
	).select(
    "Obs_date",
    "Obs_value",
    "previous_year_value",
    "yoy_growth"
).show(20, truncate=False)

rolling_window = finance_window.rowsBetween(-3, 0)

df = df.withColumn(
	"moving_average",
	F.round(
		F.avg("Obs_value").over(rolling_window),
		2
	)
)


df.select(
	"series_key",
	"Obs_date",
	"Obs_value",
	"moving_average"
).show(20, truncate=False)



rolling_window_13 = finance_window.rowsBetween(-12, 0)

df = df.withColumn(
	"moving_average_13",
	F.round(
		F.avg("Obs_value").over(rolling_window_13),
		2
	)
)

df.select(
	"series_key",
	"Obs_date",
	"Obs_value",
	"moving_average",
	"moving_average_13"
).show(20, truncate=False)

print(spark.conf.get("spark.sql.catalogImplementation"))

# Hive Storage

print(spark.conf.get("spark.sql.catalogImplementation"))

spark.sql("CREATE DATABASE IF NOT EXISTS finance")

spark.sql("SHOW DATABASES").show()

df.write \
    .format("parquet") \
    .mode("overwrite") \
    .saveAsTable("finance.observations")

spark.sql("SHOW TABLES IN finance").show()

spark.sql("""
    SELECT *
    FROM finance.observations
    LIMIT 10
""").show(truncate=False)

spark.sql("""
    SELECT COUNT(*) AS total_rows
    FROM finance.observations
""").show()

print("Data successfully stored in Hive")

spark.stop()
