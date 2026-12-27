from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("FinancialAnalytics")
    .master("local[*]")
    .config("spark.sql.warehouse.dir", "/app/warehouse/tables")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL",
            "jdbc:derby:;databaseName=/app/warehouse/metastore_db;create=true")
    .config("spark.sql.shuffle.partitions", "8")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


df = spark.table("finance.observations")

df.show(10, truncate=False)
df.printSchema()

spark.sql("""
    SELECT
        COUNT(*) AS total_observations,
        COUNT(DISTINCT series_key) AS unique_series_keys,
        COUNT(DISTINCT set_name) AS total_datasets,
        MIN(Obs_date) AS earliest_date,
        MAX(Obs_date) AS latest_date
    FROM finance.observations
""").show(truncate=False)


spark.sql("""
    SELECT
        set_name,
        series_key,
        series_display_name,
        unit,
        COUNT(*) AS total_observations,
        MIN(Obs_value) AS minimum_value,
        MAX(Obs_value) AS maximum_value,
        ROUND(AVG(Obs_value), 2) AS average_value
    FROM finance.observations
    GROUP BY
        set_name,
        series_key,
        series_display_name,
        unit
""").show(20, truncate=False)


spark.sql("""
    SELECT
        set_name,
        series_key,
        series_display_name,
        unit,
        Obs_date,
        Obs_value,
        moving_average_4,
        moving_average_13
    FROM finance.observations
    ORDER BY series_key, Obs_date
""").show(20, truncate=False)


spark.sql("""
    SELECT
        a.set_name,
        a.series_key,
        a.series_display_name,
        a.unit,
        a.Obs_date,
        a.Obs_value,
        a.previous_value,
        a.absolute_change,
        a.percentage_change,
        a.yoy_growth,
        a.trend_direction
    FROM finance.observations a
    INNER JOIN (
        SELECT
            set_name,
            series_key,
            unit,
            MAX(Obs_date) AS latest_date
        FROM finance.observations
        GROUP BY set_name, series_key, unit
    ) b
    ON a.set_name = b.set_name
    AND a.series_key = b.series_key
    AND a.unit = b.unit
    AND a.Obs_date = b.latest_date
""").show(20, truncate=False)
spark.sql("""
    SELECT
        set_name,
        series_key,
        series_display_name,
        unit,
        Obs_date,
        Obs_value,
        previous_value,
        absolute_change,
        percentage_change
    FROM finance.observations
    WHERE percentage_change IS NOT NULL
    ORDER BY series_key, Obs_date
""").show(20, truncate=False)

spark.sql("""
    SELECT
        set_name,
        series_key,
        series_display_name,
        unit,
        trend_direction,
        COUNT(*) AS total_observations
    FROM finance.observations
    WHERE trend_direction IS NOT NULL
        AND trend_direction != 'Unknown'
    GROUP BY
        set_name,
        series_key,
        series_display_name,
        unit,
        trend_direction
    ORDER BY series_key, total_observations DESC
""").show(20, truncate=False)


spark.sql("""
    SELECT
        set_name,
        series_key,
        series_display_name,
        unit,
        Obs_date,
        Obs_value,
        previous_year_value,
        yoy_growth
    FROM finance.observations
    WHERE yoy_growth IS NOT NULL
    ORDER BY series_key, Obs_date
""").show(20, truncate=False)
