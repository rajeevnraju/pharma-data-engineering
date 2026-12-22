from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

OUTPUT_PATH = "/app/pharma/forecasting/output"
MODEL_PATH = "/app/pharma/forecasting/models"

MODEL_VERSION = "1.0"
FORECAST_DAYS = 30

spark = (
    SparkSession.builder
    .appName("PharmaFutureDemandForecast")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    # ==========================================
    # 1. READ COMPLETE HISTORICAL DEMAND
    # ==========================================

    history_df = (
        spark.read
        .parquet(f"{OUTPUT_PATH}/validated_demand")
        .cache()
    )

    history_count = history_df.count()

    medicine_count = (
        history_df.select("medicine_id")
        .distinct()
        .count()
    )

    if history_count == 0:
        raise RuntimeError("Historical dataset is empty")

    forecast_origin = (
        history_df
        .agg(F.max("demand_date"))
        .first()[0]
    )

    generated_date = datetime.now(
        timezone.utc
    ).date()

    print("Historical records:", history_count)
    print("Eligible medicines:", medicine_count)
    print("Forecast origin:", forecast_origin)


    # ==========================================
    # 2. READ BEST MODEL SELECTION
    # ==========================================

    best_models_df = (
        spark.read
        .parquet(f"{MODEL_PATH}/best_models")
        .select(
            "medicine_id",
            "model_name",
            "model_version"
        )
        .withColumn(
            "is_selected_model",
            F.lit(True)
        )
        .cache()
    )

    if best_models_df.count() != medicine_count:
        raise RuntimeError(
            "Best model count reconciliation failed"
        )

    if (
        best_models_df
        .select("medicine_id")
        .distinct()
        .count() != medicine_count
    ):
        raise RuntimeError(
            "Duplicate best model selections"
        )


    # ==========================================
    # 3. READ FUTURE FORECAST DATE GRID
    # ==========================================

    future_grid_df = (
        spark.read
        .parquet(f"{OUTPUT_PATH}/future_forecast_grid")
        .cache()
    )

    future_grid_count = future_grid_df.count()

    if future_grid_count != medicine_count * FORECAST_DAYS:
        raise RuntimeError(
            "Invalid future forecast grid count"
        )

    invalid_grid = future_grid_df.filter(

        F.col("forecast_date").isNull()

        | F.col("forecast_origin_date").isNull()

        | F.col("forecast_horizon_day").isNull()

        | (
            F.col("forecast_origin_date")
            != F.lit(forecast_origin)
        )

        | (
            F.col("forecast_horizon_day")
            != F.datediff(
                "forecast_date",
                "forecast_origin_date"
            )
        )

        | (F.col("forecast_horizon_day") < 1)

        | (
            F.col("forecast_horizon_day")
            > FORECAST_DAYS
        )
    ).count()

    if invalid_grid > 0:
        raise RuntimeError(
            "Invalid forecast dates or horizon"
        )


    # ==========================================
    # 4. RANK COMPLETE HISTORICAL DATA
    # ==========================================

    history_window = (
        Window
        .partitionBy("medicine_id")
        .orderBy(F.col("demand_date").desc())
    )

    ranked_history = (
        history_df
        .withColumn(
            "history_rank",
            F.row_number().over(history_window)
        )
        .cache()
    )


    # ==========================================
    # 5. PREPARE MEDICINE METADATA
    # ==========================================

    medicine_metadata = (
        ranked_history
        .filter(F.col("history_rank") == 1)
        .select(
            "medicine_id",
            "medicine_name",
            "therapeutic_category"
        )
    )

    training_metadata = (
        history_df
        .groupBy("medicine_id")
        .agg(
            F.min("demand_date")
                .alias("training_start_date"),

            F.max("demand_date")
                .alias("training_end_date"),

            F.count("*")
                .alias("training_record_count")
        )
    )


    # ==========================================
    # 6. RECALCULATE MA7 AND MA30
    # ==========================================

    def calculate_model(window_days, model_name):

        return (

            ranked_history

            .filter(
                F.col("history_rank") <= window_days
            )

            .groupBy("medicine_id")

            .agg(
                F.avg("actual_demand")
                    .alias("model_prediction"),

                F.count("*")
                    .alias("model_window_records")
            )

            .withColumn(
                "model_name",
                F.lit(model_name)
            )

            .withColumn(
                "window_days",
                F.lit(window_days)
            )
        )

    ma7_df = calculate_model(7, "MA7")

    ma30_df = calculate_model(30, "MA30")


    # ==========================================
    # 7. CONSOLIDATE FINAL MODEL PARAMETERS
    # ==========================================

    final_models_df = (

        ma7_df.unionByName(ma30_df)

        .join(
            medicine_metadata,
            "medicine_id",
            "inner"
        )

        .join(
            training_metadata,
            "medicine_id",
            "inner"
        )

        .withColumn(
            "model_version",
            F.lit(MODEL_VERSION)
        )

        .withColumn(
            "model_prediction",
            F.round("model_prediction", 4)
        )

        .join(
            best_models_df,
            [
                "medicine_id",
                "model_name",
                "model_version"
            ],
            "left"
        )

        .fillna(
            False,
            subset=["is_selected_model"]
        )

        .cache()
    )

    model_count = final_models_df.count()

    if model_count != medicine_count * 2:
        raise RuntimeError(
            "Final model count reconciliation failed"
        )

    invalid_models = final_models_df.filter(

        (
            F.col("model_window_records")
            != F.col("window_days")
        )

        | F.col("model_prediction").isNull()

        | F.isnan("model_prediction")

        | (
            F.abs(F.col("model_prediction"))
            == float("inf")
        )

        | (F.col("model_prediction") < 0)

        | (
            F.col("training_end_date")
            != F.lit(forecast_origin)
        )

    ).count()

    if invalid_models > 0:
        raise RuntimeError(
            "Invalid final model parameters"
        )

    print("Final model validation: PASS")


    # ==========================================
    # 8. GENERATE FUTURE PREDICTIONS
    # ==========================================

    forecast_df = (

        future_grid_df

        .join(
            final_models_df,
            "medicine_id",
            "inner"
        )

        .withColumn(
            "forecast_demand",
            F.col("model_prediction")
        )

        .withColumn(
            "recommended_units",
            F.ceil("forecast_demand")
        )

        .withColumn(
            "forecast_generated_date",
            F.lit(generated_date)
        )

        .withColumn(
            "source_system",
            F.lit("PYSPARK_FORECASTING")
        )

        .select(
            "medicine_id",
            "medicine_name",
            "therapeutic_category",
            "model_name",
            "model_version",
            "forecast_date",
            "forecast_generated_date",
            "training_start_date",
            "training_end_date",
            "forecast_origin_date",
            "forecast_horizon_day",
            "forecast_demand",
            "recommended_units",
            "is_selected_model",
            "source_system"
        )

        .cache()
    )

    forecast_count = forecast_df.count()

    expected_forecast_count = (
        medicine_count * FORECAST_DAYS * 2
    )

    if forecast_count != expected_forecast_count:
        raise RuntimeError(
            "Future forecast count reconciliation failed"
        )


    # ==========================================
    # 9. SELECT BEST MODEL PREDICTIONS
    # ==========================================

    selected_forecast_df = (
        forecast_df
        .filter(F.col("is_selected_model"))
        .cache()
    )

    selected_count = selected_forecast_df.count()

    if selected_count != medicine_count * FORECAST_DAYS:
        raise RuntimeError(
            "Selected forecast count reconciliation failed"
        )


    # ==========================================
    # 10. VALIDATE DUPLICATE PREDICTIONS
    # ==========================================

    duplicate_count = (

        forecast_df

        .groupBy(
            "medicine_id",
            "model_name",
            "forecast_date"
        )

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    if duplicate_count > 0:
        raise RuntimeError(
            "Duplicate future predictions detected"
        )

    invalid_selected = (

        selected_forecast_df

        .groupBy("medicine_id")

        .agg(
            F.count("*").alias("records"),

            F.countDistinct("forecast_date")
                .alias("forecast_days"),

            F.countDistinct("model_name")
                .alias("selected_models")
        )

        .filter(
            (F.col("records") != FORECAST_DAYS)

            | (
                F.col("forecast_days")
                != FORECAST_DAYS
            )

            | (F.col("selected_models") != 1)
        )

        .count()
    )

    if invalid_selected > 0:
        raise RuntimeError(
            "Invalid medicine-level forecast selection"
        )


    # ==========================================
    # 11. GENERATE 30-DAY DEMAND SUMMARY
    # ==========================================

    summary_df = (

        selected_forecast_df

        .groupBy(
            "medicine_id",
            "medicine_name",
            "therapeutic_category",
            "model_name",
            "model_version"
        )

        .agg(
            F.min("forecast_date")
                .alias("forecast_start_date"),

            F.max("forecast_date")
                .alias("forecast_end_date"),

            F.count("*")
                .alias("forecast_days"),

            F.round(
                F.avg("forecast_demand"), 4
            ).alias("avg_daily_forecast"),

            F.round(
                F.sum("forecast_demand"), 4
            ).alias("total_forecast_demand"),

            F.sum("recommended_units")
                .alias("total_recommended_units")
        )

        .cache()
    )


    # ==========================================
    # 12. SAVE FINAL MODEL PARAMETERS
    # ==========================================

    final_models_df.write.mode("overwrite").parquet(
        f"{MODEL_PATH}/final_model_parameters"
    )


    # ==========================================
    # 13. SAVE FUTURE FORECAST RESULTS
    # ==========================================

    forecast_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/future_forecast_results"
    )

    selected_forecast_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/selected_forecast_results"
    )

    summary_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/forecast_summary"
    )


    # ==========================================
    # 14. VERIFY SAVED PARQUET DATASETS
    # ==========================================

    expected_outputs = {

        f"{MODEL_PATH}/final_model_parameters":
            model_count,

        f"{OUTPUT_PATH}/future_forecast_results":
            forecast_count,

        f"{OUTPUT_PATH}/selected_forecast_results":
            selected_count,

        f"{OUTPUT_PATH}/forecast_summary":
            medicine_count
    }

    for path, expected in expected_outputs.items():

        actual = spark.read.parquet(path).count()

        if actual != expected:
            raise RuntimeError(
                f"Output reconciliation failed: {path}"
            )

        print(f"{path}: {actual} records - PASS")


    # ==========================================
    # 15. DISPLAY FUTURE FORECAST RESULTS
    # ==========================================

    print("\nFuture demand predictions")

    forecast_df.select(
        "medicine_id",
        "medicine_name",
        "forecast_date",
        "model_name",
        "forecast_demand",
        "recommended_units",
        "is_selected_model"
    ).orderBy(
        "medicine_id",
        "forecast_date",
        "model_name"
    ).show(20, truncate=False)


    # ==========================================
    # 16. DISPLAY TOP MEDICINES BY DEMAND
    # ==========================================

    print("\nTop 10 medicines by forecast demand")

    summary_df.orderBy(
        F.col("total_forecast_demand").desc()
    ).show(10, truncate=False)


    # ==========================================
    # 17. DISPLAY CATEGORY-LEVEL FORECAST
    # ==========================================

    print("\nTherapeutic category forecast")

    (
        summary_df

        .groupBy("therapeutic_category")

        .agg(
            F.countDistinct("medicine_id")
                .alias("total_medicines"),

            F.round(
                F.sum("total_forecast_demand"), 2
            ).alias("forecast_demand"),

            F.sum("total_recommended_units")
                .alias("recommended_units")
        )

        .orderBy(F.col("forecast_demand").desc())

        .show(truncate=False)
    )


    # ==========================================
    # 18. FINAL EXECUTION SUMMARY
    # ==========================================

    forecast_dates = forecast_df.agg(
        F.min("forecast_date").alias("start_date"),
        F.max("forecast_date").alias("end_date")
    ).first()

    print("\n========================================")
    print("FUTURE DEMAND FORECAST SUMMARY")
    print("========================================")

    print("Historical records:", history_count)
    print("Eligible medicines:", medicine_count)
    print("Model types: MA7, MA30")
    print("Final model parameters:", model_count)

    print("Forecast origin:", forecast_origin)
    print("Forecast start:", forecast_dates["start_date"])
    print("Forecast end:", forecast_dates["end_date"])
    print("Forecast horizon days:", FORECAST_DAYS)

    print("Total forecast records:", forecast_count)
    print("Selected forecast records:", selected_count)
    print("Duplicate predictions:", duplicate_count)
    print("Invalid selected forecasts:", invalid_selected)

    print("Model validation: PASS")
    print("Forecast reconciliation: PASS")
    print("Output reconciliation: PASS")
    print("Execution status: SUCCESS")

    print("========================================")

finally:

    spark.stop()

