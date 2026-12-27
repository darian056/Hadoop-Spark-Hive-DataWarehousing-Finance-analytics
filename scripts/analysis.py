from pyspark.sql import SparkSession
from pyspark.sql import functions as F


#initializing spark
spark = (
	SparkSession.builder
	.appName("PakistanFinanceAnalytics") #name of the app
	.master("local[*]") #uses available cpu cores
	.config(
		"spark.sql.warehouse.dir", #defines where the hive table  is stored
		"/app/warehouse/tables"
	)
	.config(
		"spark.hadoop.javax.jdo.options.ConnectionURL",   #reuses existing metastore
		"jdbc:derby:;databaseName=/app/warehouse/metastore_db;create=true" 
	)
	.config("spark.sql.shuffle.partitions","8")
	.enableHiveSupport() #hive integration
	.getOrCreate() #creawtes or gets spark session
)



#loading the csv file

df = (
	spark.read
	.option("header", True) # the data in sales.csv has headers therefore it must be defined
	.option("inferSchema", False)
	.csv("/app/data/sales.csv")
)

df.show(10, truncate=False)



df.printSchema()

#exploring data


print("Total rows: ", df.count())
print("Total columns: ", len(df.columns))

print(df.columns)


missing_values = df.select([
	F.sum(
		F.when(
			F.col(c).isNull()
			| (F.trim(F.col(c)) == "")
			| (F.col(c) == "\\N"),
			1
		).otherwise(0)
	).alias(c)
	for c in df.columns
])

missing_values.show(truncate=False)

#data cleaning

from pyspark.sql.functions import col

df.select(
    col("Dataset Name"),
    col("Observation Date"),
    col("Series Key"),
    col("Series Display Name"),
    col("Observation Value"),
    col("Unit"),
    col("Observation Status"),
    col("Observation Status Comment"),
    col("Sequence No."),
    col("Series name")
).show()

rename_col = {
"Dataset Name": "set_name",
"Observation Date": "Obs_date",
"Series Key": "series_key",
"Series Display Key": "series_display_key",
"Observation Value": "Obs_value",
"Unit": "unit",
"Observation Status": "Obs_status",
"Observation Status Comment": "Obs_status_comment",
"Sequence No.": "sequence_no",
"Series name": "series_name"
}

for old_name, new_name in rename_col.items():
    df = df.withColumnRenamed(old_name, new_name)

# 2. Remove completely empty rows
df = df.dropna(how="all")

# 3. Clean string columns
missing_values = ["", "\\N", "#REF!"]

for column, dtype in df.dtypes:
    if dtype == "string":
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)).isin(missing_values),
                None
            ).otherwise(F.trim(F.col(column)))
        )

# 4. Convert data types
df = df.withColumn(
    "Observation Date",
    F.to_date(F.col("Observation Date"), "dd-MMM-yyyy")
).withColumn(
    "Obs_value",
    F.col("Obs_value").cast("decimal(20,2)")
).withColumn(
    "sequence_no",
    F.col("sequence_no").cast("integer")
)

# 5. Remove exact duplicates
df = df.dropDuplicates()

# 6. Inspect schema
df.printSchema()
