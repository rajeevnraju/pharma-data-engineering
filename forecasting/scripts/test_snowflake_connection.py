import sys

from pyspark.sql import SparkSession

sys.path.insert(0, "/app/pharma/forecasting/config")

from snowflake_config import get_snowflake_options


spark = (
    SparkSession.builder
    .appName("PharmaSnowflakeConnectionTest")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    sf_options = get_snowflake_options()

    print("\nTesting Snowflake connectivity...")

    connection_df = (
        spark.read
        .format("net.snowflake.spark.snowflake")
        .options(**sf_options)
        .option(
            "query",
            """
            SELECT
                CURRENT_DATABASE() AS DATABASE_NAME,
                CURRENT_SCHEMA() AS SCHEMA_NAME,
                CURRENT_WAREHOUSE() AS WAREHOUSE_NAME,
                CURRENT_ROLE() AS ROLE_NAME
            """
        )
        .load()
    )

    connection_df.show(truncate=False)

    print("\nReading forecast input summary...")

    summary_df = (
        spark.read
        .format("net.snowflake.spark.snowflake")
        .options(**sf_options)
        .option(
            "query",
            """
            SELECT
                COUNT(*) AS TOTAL_RECORDS,
                COUNT(DISTINCT MEDICINE_ID)
                    AS TOTAL_MEDICINES,
                MIN(DEMAND_DATE) AS FIRST_DEMAND_DATE,
                MAX(DEMAND_DATE) AS LAST_DEMAND_DATE,
                SUM(ACTUAL_DEMAND) AS TOTAL_DEMAND
            FROM PHARMA_DB.ANALYTICS.VW_FORECAST_INPUT
            """
        )
        .load()
    )

    summary_df.show(truncate=False)

    print("\nReading sample historical demand records...")

    forecast_df = (
        spark.read
        .format("net.snowflake.spark.snowflake")
        .options(**sf_options)
        .option(
            "query",
            """
            SELECT
                DEMAND_DATE,
                MEDICINE_ID,
                MEDICINE_NAME,
                ACTUAL_DEMAND,
                LAG_1_DAY,
                LAG_7_DAYS,
                AVG_PREVIOUS_7_DAYS,
                AVG_PREVIOUS_30_DAYS
            FROM PHARMA_DB.ANALYTICS.VW_FORECAST_INPUT
            ORDER BY DEMAND_DATE DESC, MEDICINE_ID
            LIMIT 10
            """
        )
        .load()
    )

    forecast_df.printSchema()

    forecast_df.show(10, truncate=False)

    if forecast_df.count() == 0:
        raise RuntimeError("Forecast input is empty")

    print("\n======================================")
    print("SNOWFLAKE CONNECTION TEST SUCCESSFUL")
    print("FORECAST INPUT DATA READ SUCCESSFULLY")
    print("======================================")

finally:

    spark.stop()

