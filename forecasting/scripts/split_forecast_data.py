from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

OUTPUT_PATH = "/app/pharma/forecasting/output"

TEST_DAYS = 30
FORECAST_DAYS = 30
MIN_TRAINING_DAYS = 60

spark = (
    SparkSession.builder
    .appName("PharmaForecastTrainTestSplit")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    # ==========================================
    # 1. READ VALIDATED HISTORICAL DEMAND
    # ==========================================

    df = (
        spark.read
        .parquet(f"{OUTPUT_PATH}/validated_demand")
        .cache()
    )

    total_records = df.count()

    if total_records == 0:
        raise RuntimeError("Validated dataset is empty")

    total_medicines = (
        df.select("medicine_id")
        .distinct()
        .count()
    )

    print("Total historical records:", total_records)
    print("Total medicines:", total_medicines)


    # ==========================================
    # 2. IDENTIFY HISTORICAL DATE RANGE
    # ==========================================

    date_range = df.agg(

        F.min("demand_date")
            .alias("first_date"),

        F.max("demand_date")
            .alias("last_date")

    ).first()

    first_date = date_range["first_date"]
    last_date = date_range["last_date"]

    test_end_date = last_date

    test_start_date = (
        test_end_date
        - timedelta(days=TEST_DAYS - 1)
    )

    training_end_date = (
        test_start_date
        - timedelta(days=1)
    )

    forecast_start_date = (
        last_date
        + timedelta(days=1)
    )

    forecast_end_date = (
        last_date
        + timedelta(days=FORECAST_DAYS)
    )

    print("\nHistorical start date:", first_date)
    print("Historical end date:", last_date)
    print("Training end date:", training_end_date)
    print("Testing start date:", test_start_date)
    print("Testing end date:", test_end_date)
    print("Forecast start date:", forecast_start_date)
    print("Forecast end date:", forecast_end_date)


    # ==========================================
    # 3. CHRONOLOGICAL TRAINING SPLIT
    # ==========================================

    training_df = (
        df.filter(
            F.col("demand_date")
            <= F.lit(training_end_date)
        )
        .cache()
    )


    # ==========================================
    # 4. CHRONOLOGICAL TESTING SPLIT
    # ==========================================

    testing_df = (
        df.filter(
            F.col("demand_date").between(
                F.lit(test_start_date),
                F.lit(test_end_date)
            )
        )
        .cache()
    )

    training_count = training_df.count()
    testing_count = testing_df.count()

    if training_count == 0 or testing_count == 0:
        raise RuntimeError(
            "Training or testing dataset is empty"
        )


    # ==========================================
    # 5. RECORD COUNT RECONCILIATION
    # ==========================================

    if total_records != training_count + testing_count:

        raise RuntimeError(
            "Training/testing reconciliation failed"
        )

    print("\nRecord reconciliation: PASS")


    # ==========================================
    # 6. VALIDATE NO TRAIN/TEST OVERLAP
    # ==========================================

    overlap_count = (
        training_df
        .select("medicine_id", "demand_date")
        .join(
            testing_df.select(
                "medicine_id",
                "demand_date"
            ),
            ["medicine_id", "demand_date"],
            "inner"
        )
        .count()
    )

    if overlap_count > 0:

        raise RuntimeError(
            "Training and testing datasets overlap"
        )

    print("Train/test overlap check: PASS")


    # ==========================================
    # 7. TRAINING SUMMARY PER MEDICINE
    # ==========================================

    training_summary = (
        training_df
        .groupBy("medicine_id")
        .agg(

            F.first("medicine_name")
                .alias("medicine_name"),

            F.count("*")
                .alias("training_records"),

            F.countDistinct("demand_date")
                .alias("training_distinct_days"),

            F.min("demand_date")
                .alias("training_start_date"),

            F.max("demand_date")
                .alias("training_end_date"),

            F.sum("actual_demand")
                .alias("training_total_demand"),

            F.round(
                F.avg("actual_demand"), 4
            ).alias("training_avg_demand")
        )
    )


    # ==========================================
    # 8. TESTING SUMMARY PER MEDICINE
    # ==========================================

    testing_summary = (
        testing_df
        .groupBy("medicine_id")
        .agg(

            F.count("*")
                .alias("testing_records"),

            F.countDistinct("demand_date")
                .alias("testing_distinct_days"),

            F.min("demand_date")
                .alias("test_start_date"),

            F.max("demand_date")
                .alias("test_end_date"),

            F.sum("actual_demand")
                .alias("testing_total_demand"),

            F.round(
                F.avg("actual_demand"), 4
            ).alias("testing_avg_demand")
        )
    )


    # ==========================================
    # 9. VALIDATE MEDICINE-LEVEL SPLIT
    # ==========================================

    split_summary = (
        training_summary
        .join(
            testing_summary,
            "medicine_id",
            "full_outer"
        )

        .withColumn(

            "split_status",

            F.when(
                F.col("training_records").isNull(),
                "MISSING_TRAINING_DATA"
            )

            .when(
                F.col("testing_records").isNull(),
                "MISSING_TESTING_DATA"
            )

            .when(
                F.col("training_records")
                < MIN_TRAINING_DAYS,
                "INSUFFICIENT_TRAINING_DATA"
            )

            .when(
                F.col("training_records")
                != F.col("training_distinct_days"),
                "DUPLICATE_TRAINING_DATES"
            )

            .when(
                F.col("training_distinct_days")
                != (
                    F.datediff(
                        "training_end_date",
                        "training_start_date"
                    ) + 1
                ),
                "MISSING_TRAINING_DATES"
            )

            .when(
                F.col("testing_records") != TEST_DAYS,
                "INVALID_TESTING_PERIOD"
            )

            .when(
                F.col("testing_distinct_days")
                != TEST_DAYS,
                "DUPLICATE_OR_MISSING_TEST_DATES"
            )

            .when(
                F.col("training_end_date")
                != F.lit(training_end_date),
                "INVALID_TRAINING_END_DATE"
            )

            .when(
                F.col("test_start_date")
                != F.lit(test_start_date),
                "INVALID_TEST_START_DATE"
            )

            .when(
                F.col("test_end_date")
                != F.lit(test_end_date),
                "INVALID_TEST_END_DATE"
            )

            .otherwise("READY")
        )
        .cache()
    )

    invalid_splits = split_summary.filter(
        F.col("split_status") != "READY"
    )

    invalid_split_count = invalid_splits.count()

    if invalid_split_count > 0:

        invalid_splits.show(truncate=False)

        raise RuntimeError(
            "Medicine-level split validation failed"
        )

    print("Medicine-level validation: PASS")


    # ==========================================
    # 10. CREATE FUTURE FORECAST DATE GRID
    # ==========================================

    medicines_df = (
        df.select("medicine_id")
        .distinct()
    )

    future_dates_df = (
        spark.range(1, FORECAST_DAYS + 1)

        .withColumnRenamed(
            "id",
            "forecast_horizon_day"
        )

        .withColumn(
            "forecast_date",

            F.date_add(
                F.lit(last_date),
                F.col("forecast_horizon_day")
                    .cast("int")
            )
        )
    )

    future_grid_df = (
        medicines_df
        .crossJoin(future_dates_df)

        .withColumn(
            "forecast_origin_date",
            F.lit(last_date)
        )
        .cache()
    )

    future_count = future_grid_df.count()

    expected_future_count = (
        total_medicines * FORECAST_DAYS
    )

    if future_count != expected_future_count:

        raise RuntimeError(
            "Future forecast grid reconciliation failed"
        )


    # ==========================================
    # 11. SAVE PARQUET DATASETS
    # ==========================================

    training_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/training_data"
    )

    testing_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/testing_data"
    )

    split_summary.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/train_test_summary"
    )

    future_grid_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/future_forecast_grid"
    )


    # ==========================================
    # 12. VERIFY SAVED DATASETS
    # ==========================================

    expected_counts = {

        "training_data": training_count,

        "testing_data": testing_count,

        "train_test_summary": total_medicines,

        "future_forecast_grid": future_count
    }

    for folder, expected in expected_counts.items():

        actual = (
            spark.read
            .parquet(f"{OUTPUT_PATH}/{folder}")
            .count()
        )

        if actual != expected:

            raise RuntimeError(
                f"Output reconciliation failed: {folder}"
            )

        print(f"{folder}: {actual} records - PASS")


    # ==========================================
    # 13. DISPLAY TRAINING/TESTING SUMMARY
    # ==========================================

    print("\nMedicine-level split summary")

    split_summary.select(
        "medicine_id",
        "medicine_name",
        "training_records",
        "testing_records",
        "training_avg_demand",
        "testing_avg_demand",
        "split_status"
    ).orderBy("medicine_id").show(
        10,
        truncate=False
    )

    print("\nFuture forecast date grid")

    future_grid_df.orderBy(
        "medicine_id",
        "forecast_date"
    ).show(10, truncate=False)


    # ==========================================
    # 14. FINAL EXECUTION SUMMARY
    # ==========================================

    print("\n========================================")
    print("TRAINING AND TESTING DATA SUMMARY")
    print("========================================")

    print("Total historical records:", total_records)
    print("Total medicines:", total_medicines)

    print("Training records:", training_count)
    print("Testing records:", testing_count)

    print(
        "Training percentage:",
        round(training_count * 100 / total_records, 2)
    )

    print(
        "Testing percentage:",
        round(testing_count * 100 / total_records, 2)
    )

    print("Training end date:", training_end_date)
    print("Testing start date:", test_start_date)
    print("Testing end date:", test_end_date)

    print("Future forecast days:", FORECAST_DAYS)
    print("Future forecast records:", future_count)

    print("Overlapping records:", overlap_count)
    print("Invalid medicine splits:", invalid_split_count)

    print("Record reconciliation: PASS")
    print("Output reconciliation: PASS")
    print("Execution status: SUCCESS")

    print("========================================")

finally:

    spark.stop()

