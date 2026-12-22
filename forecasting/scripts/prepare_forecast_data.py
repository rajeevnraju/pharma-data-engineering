import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/app/pharma/forecasting/config")

from snowflake_config import get_snowflake_options

OUTPUT_PATH = "/app/pharma/forecasting/output"

MIN_HISTORY_DAYS = 90

spark = (
    SparkSession.builder
    .appName("PharmaForecastDataPreparation")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    # ==========================================
    # 1. READ DATA FROM SNOWFLAKE
    # ==========================================

    print("\nReading historical demand from Snowflake")

    source_df = (
        spark.read
        .format("net.snowflake.spark.snowflake")
        .options(**get_snowflake_options())
        .option(
            "dbtable",
            "VW_FORECAST_INPUT"
        )
        .load()
        .cache()
    )

    source_count = source_df.count()

    print("Source records:", source_count)

    if source_count == 0:
        raise RuntimeError("Source dataset is empty")

    source_df.printSchema()


    # ==========================================
    # 2. STANDARDIZE DATA TYPES
    # ==========================================

    df = source_df.select(

        F.to_date("DEMAND_DATE")
            .alias("demand_date"),

        F.trim(F.col("MEDICINE_ID"))
            .alias("medicine_id"),

        F.trim(F.col("MEDICINE_NAME"))
            .alias("medicine_name"),

        F.col("THERAPEUTIC_CATEGORY")
            .alias("therapeutic_category"),

        F.col("ACTUAL_DEMAND")
            .cast("double")
            .alias("actual_demand"),

        F.col("DEMAND_YEAR")
            .cast("int")
            .alias("demand_year"),

        F.col("DEMAND_MONTH")
            .cast("int")
            .alias("demand_month"),

        F.col("DAY_OF_WEEK")
            .cast("int")
            .alias("day_of_week"),

        F.col("IS_WEEKEND")
            .cast("int")
            .alias("is_weekend"),

        F.col("LAG_1_DAY")
            .cast("double")
            .alias("lag_1_day"),

        F.col("LAG_7_DAYS")
            .cast("double")
            .alias("lag_7_days"),

        F.col("LAG_30_DAYS")
            .cast("double")
            .alias("lag_30_days"),

        F.col("AVG_PREVIOUS_7_DAYS")
            .cast("double")
            .alias("avg_previous_7_days"),

        F.col("AVG_PREVIOUS_30_DAYS")
            .cast("double")
            .alias("avg_previous_30_days"),

        F.col("HISTORY_DAY_COUNT")
            .cast("int")
            .alias("history_day_count")
    ).cache()


    # ==========================================
    # 3. VALIDATE MANDATORY FIELDS
    # ==========================================

    validated_df = df.withColumn(

        "validation_error",

        F.when(
            F.col("medicine_id").isNull()
            | (F.col("medicine_id") == ""),
            "MISSING_MEDICINE_ID"
        )

        .when(
            F.col("demand_date").isNull(),
            "MISSING_DEMAND_DATE"
        )

        .when(
            F.col("actual_demand").isNull(),
            "MISSING_DEMAND"
        )

        .when(
            F.isnan("actual_demand")
            | (
                F.abs(F.col("actual_demand"))
                == float("inf")
            ),
            "INVALID_NUMERIC_DEMAND"
        )

        .when(
            F.col("actual_demand") < 0,
            "NEGATIVE_DEMAND"
        )

        .when(
            F.col("actual_demand")
            != F.floor("actual_demand"),
            "NON_INTEGER_DEMAND"
        )

        .when(
            F.col("demand_date") >= F.current_date(),
            "INCOMPLETE_OR_FUTURE_DATE"
        )

    ).cache()


    invalid_df = validated_df.filter(
        F.col("validation_error").isNotNull()
    )

    valid_df = validated_df.filter(
        F.col("validation_error").isNull()
    ).drop("validation_error")

    invalid_count = invalid_df.count()

    print("Invalid records:", invalid_count)


    # ==========================================
    # 4. IDENTIFY DUPLICATE RECORDS
    # ==========================================

    duplicate_keys = (
        valid_df
        .groupBy("medicine_id", "demand_date")
        .count()
        .filter(F.col("count") > 1)
        .drop("count")
    )

    duplicate_df = (
        valid_df
        .join(
            duplicate_keys,
            ["medicine_id", "demand_date"],
            "inner"
        )
        .withColumn(
            "validation_error",
            F.lit("DUPLICATE_MEDICINE_DATE")
        )
    )

    duplicate_count = duplicate_df.count()

    print("Duplicate records:", duplicate_count)

    clean_df = (
        valid_df
        .join(
            duplicate_keys,
            ["medicine_id", "demand_date"],
            "left_anti"
        )
        .cache()
    )

    rejected_df = invalid_df.unionByName(
        duplicate_df
    )

    clean_count = clean_df.count()

    rejected_count = rejected_df.count()

    if source_count != clean_count + rejected_count:
        raise RuntimeError(
            "Source record reconciliation failed"
        )

    if clean_count == 0:
        raise RuntimeError("No valid demand records")


    # ==========================================
    # 5. IDENTIFY MEDICINES WITH INVALID DATA
    # ==========================================

    affected_medicines = (
        rejected_df
        .filter(F.col("medicine_id").isNotNull())
        .select("medicine_id")
        .distinct()
        .withColumn(
            "has_rejected_records",
            F.lit(True)
        )
    )

    latest_demand_date = (
        clean_df
        .agg(F.max("demand_date"))
        .first()[0]
    )


    # ==========================================
    # 6. MEDICINE HISTORY VALIDATION
    # ==========================================

    quality_df = (
        clean_df
        .groupBy("medicine_id")
        .agg(

            F.first("medicine_name")
                .alias("medicine_name"),

            F.count("*")
                .alias("history_days"),

            F.countDistinct("demand_date")
                .alias("distinct_days"),

            F.min("demand_date")
                .alias("first_demand_date"),

            F.max("demand_date")
                .alias("last_demand_date"),

            F.sum("actual_demand")
                .alias("total_demand"),

            F.round(
                F.avg("actual_demand"), 4
            ).alias("avg_daily_demand"),

            F.sum(
                F.when(
                    F.col("actual_demand") == 0,
                    1
                ).otherwise(0)
            ).alias("zero_demand_days")
        )

        .withColumn(
            "expected_history_days",
            F.datediff(
                "last_demand_date",
                "first_demand_date"
            ) + 1
        )

        .withColumn(
            "missing_days",
            F.col("expected_history_days")
            - F.col("distinct_days")
        )

        .join(
            affected_medicines,
            "medicine_id",
            "left"
        )

        .fillna(
            False,
            subset=["has_rejected_records"]
        )

        .withColumn(

            "forecast_readiness",

            F.when(
                F.col("has_rejected_records"),
                "DATA_QUALITY_ISSUES"
            )

            .when(
                F.col("missing_days") > 0,
                "MISSING_DATES"
            )

            .when(
                F.col("last_demand_date")
                != F.lit(latest_demand_date),
                "STALE_HISTORY"
            )

            .when(
                F.col("history_days")
                < MIN_HISTORY_DAYS,
                "INSUFFICIENT_HISTORY"
            )

            .when(
                F.col("total_demand") <= 0,
                "NO_HISTORICAL_DEMAND"
            )

            .otherwise("READY")
        )
    ).cache()


    # ==========================================
    # 7. SELECT ELIGIBLE MEDICINES
    # ==========================================

    eligible_medicines = (
        quality_df
        .filter(
            F.col("forecast_readiness") == "READY"
        )
        .select("medicine_id")
    )

    eligible_df = (
        clean_df
        .join(
            eligible_medicines,
            "medicine_id",
            "inner"
        )
        .cache()
    )

    eligible_count = eligible_df.count()

    medicine_count = (
        df
        .filter(
            F.col("medicine_id").isNotNull()
            & (F.col("medicine_id") != "")
        )
        .select("medicine_id")
        .distinct()
        .count()
    )

    eligible_medicine_count = (
        eligible_medicines.count()
    )

    skipped_medicine_count = (
        medicine_count - eligible_medicine_count
    )


    # ==========================================
    # 8. SAVE DATA QUALITY REPORTS
    # ==========================================

    quality_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/data_quality_summary"
    )

    rejected_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/rejected_records"
    )

    if eligible_count == 0:
        raise RuntimeError(
            "No medicines eligible for forecasting"
        )


    # ==========================================
    # 9. SAVE VALIDATED FORECAST DATASET
    # ==========================================

    eligible_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/validated_demand"
    )


    # ==========================================
    # 10. VERIFY SAVED PARQUET DATASET
    # ==========================================

    saved_df = spark.read.parquet(
        f"{OUTPUT_PATH}/validated_demand"
    )

    saved_count = saved_df.count()

    if saved_count != eligible_count:
        raise RuntimeError(
            "Parquet output reconciliation failed"
        )


    # ==========================================
    # 11. DISPLAY DATA QUALITY SUMMARY
    # ==========================================

    print("\nForecast readiness summary")

    (
        quality_df
        .groupBy("forecast_readiness")
        .count()
        .show(truncate=False)
    )

    print("\nMedicine history summary")

    (
        quality_df
        .orderBy("medicine_id")
        .show(10, truncate=False)
    )

    print("\nValidated demand sample")

    (
        saved_df
        .select(
            "demand_date",
            "medicine_id",
            "medicine_name",
            "actual_demand",
            "avg_previous_7_days",
            "avg_previous_30_days"
        )
        .orderBy(
            F.col("demand_date").desc(),
            "medicine_id"
        )
        .show(10, truncate=False)
    )


    # ==========================================
    # 12. FINAL EXECUTION SUMMARY
    # ==========================================

    print("\n========================================")
    print("FORECAST DATA PREPARATION SUMMARY")
    print("========================================")

    print("Source records:", source_count)
    print("Invalid records:", invalid_count)
    print("Duplicate records:", duplicate_count)
    print("Rejected records:", rejected_count)
    print("Clean records:", clean_count)
    print("Total medicines:", medicine_count)
    print("Eligible medicines:", eligible_medicine_count)
    print("Skipped medicines:", skipped_medicine_count)
    print("Eligible records:", eligible_count)
    print("Saved Parquet records:", saved_count)
    print("Latest demand date:", latest_demand_date)

    print("Record reconciliation: PASS")
    print("Parquet reconciliation: PASS")
    print("Execution status: SUCCESS")

    print("========================================")

finally:

    spark.stop()

