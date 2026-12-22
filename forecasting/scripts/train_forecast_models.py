from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

OUTPUT_PATH = "/app/pharma/forecasting/output"
MODEL_PATH = "/app/pharma/forecasting/models"

MODEL_VERSION = "1.0"
TEST_DAYS = 30

spark = (
    SparkSession.builder
    .appName("PharmaDemandForecastModels")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:

    # ==========================================
    # 1. READ TRAINING AND TESTING DATA
    # ==========================================

    training_df = (
        spark.read
        .parquet(f"{OUTPUT_PATH}/training_data")
        .cache()
    )

    testing_df = (
        spark.read
        .parquet(f"{OUTPUT_PATH}/testing_data")
        .cache()
    )

    training_count = training_df.count()
    testing_count = testing_df.count()

    medicine_count = (
        training_df
        .select("medicine_id")
        .distinct()
        .count()
    )

    if training_count == 0 or testing_count == 0:
        raise RuntimeError(
            "Training or testing dataset is empty"
        )

    print("Training records:", training_count)
    print("Testing records:", testing_count)
    print("Total medicines:", medicine_count)


    # ==========================================
    # 2. VALIDATE CHRONOLOGICAL SPLIT
    # ==========================================

    training_end_date = (
        training_df
        .agg(F.max("demand_date"))
        .first()[0]
    )

    testing_start_date = (
        testing_df
        .agg(F.min("demand_date"))
        .first()[0]
    )

    if training_end_date >= testing_start_date:

        raise RuntimeError(
            "Data leakage: invalid chronological split"
        )

    print("Chronological split validation: PASS")


    # ==========================================
    # 3. RANK HISTORICAL DEMAND RECORDS
    # ==========================================

    history_window = (
        Window
        .partitionBy("medicine_id")
        .orderBy(F.col("demand_date").desc())
    )

    ranked_training_df = (
        training_df
        .withColumn(
            "history_rank",
            F.row_number().over(history_window)
        )
        .cache()
    )


    # ==========================================
    # 4. TRAINING METADATA
    # ==========================================

    training_metadata = (
        training_df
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

    medicine_metadata = (
        ranked_training_df
        .filter(F.col("history_rank") == 1)
        .select(
            "medicine_id",
            "medicine_name",
            "therapeutic_category"
        )
    )


    # ==========================================
    # 5. MODEL 1: SEVEN-DAY MOVING AVERAGE
    # ==========================================

    ma7_df = (
        ranked_training_df

        .filter(F.col("history_rank") <= 7)

        .groupBy("medicine_id")

        .agg(

            F.avg("actual_demand")
                .alias("model_prediction"),

            F.count("*")
                .alias("model_window_records")
        )

        .withColumn(
            "model_name",
            F.lit("MA7")
        )

        .withColumn(
            "window_days",
            F.lit(7)
        )
    )


    # ==========================================
    # 6. MODEL 2: THIRTY-DAY MOVING AVERAGE
    # ==========================================

    ma30_df = (
        ranked_training_df

        .filter(F.col("history_rank") <= 30)

        .groupBy("medicine_id")

        .agg(

            F.avg("actual_demand")
                .alias("model_prediction"),

            F.count("*")
                .alias("model_window_records")
        )

        .withColumn(
            "model_name",
            F.lit("MA30")
        )

        .withColumn(
            "window_days",
            F.lit(30)
        )
    )


    # ==========================================
    # 7. CONSOLIDATE MODEL PARAMETERS
    # ==========================================

    models_df = (
        ma7_df.unionByName(ma30_df)

        .join(
            training_metadata,
            "medicine_id",
            "inner"
        )

        .join(
            medicine_metadata,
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

        .cache()
    )

    model_count = models_df.count()

    if model_count != medicine_count * 2:

        raise RuntimeError(
            "Unexpected number of forecasting models"
        )

    invalid_models = models_df.filter(

        (
            F.col("model_window_records")
            != F.col("window_days")
        )

        | F.col("model_prediction").isNull()

        | F.isnan("model_prediction")

        | (F.col("model_prediction") < 0)
    )

    if invalid_models.count() > 0:

        invalid_models.show(truncate=False)

        raise RuntimeError(
            "Invalid forecasting model parameters"
        )

    print("Model parameter validation: PASS")


    # ==========================================
    # 8. GENERATE HISTORICAL BACKTEST PREDICTIONS
    # ==========================================

    # Predictions use only the training data.
    # Testing-period actuals are used only
    # to calculate prediction errors.

    backtest_df = (

        testing_df.select(
            "medicine_id",
            "demand_date",
            "actual_demand"
        )

        .join(
            models_df,
            "medicine_id",
            "inner"
        )

        .withColumn(
            "forecast_origin_date",
            F.col("training_end_date")
        )

        .withColumn(
            "forecast_horizon_day",
            F.datediff(
                "demand_date",
                "forecast_origin_date"
            )
        )

        .withColumn(
            "predicted_demand",
            F.col("model_prediction")
        )

        .withColumn(
            "forecast_error",
            F.round(
                F.col("predicted_demand")
                - F.col("actual_demand"),
                4
            )
        )

        .withColumn(
            "absolute_error",
            F.abs("forecast_error")
        )

        .withColumn(
            "squared_error",
            F.round(
                F.pow("forecast_error", 2),
                8
            )
        )

        .withColumn(
            "absolute_percentage_error",

            F.when(
                F.col("actual_demand") > 0,

                F.round(
                    F.col("absolute_error")
                    * 100
                    / F.col("actual_demand"),
                    4
                )
            )
        )

        .cache()
    )

    backtest_count = backtest_df.count()

    if backtest_count != testing_count * 2:

        raise RuntimeError(
            "Backtest record reconciliation failed"
        )

    invalid_horizons = backtest_df.filter(

        (F.col("forecast_horizon_day") < 1)

        | (F.col("forecast_horizon_day") > TEST_DAYS)
    ).count()

    if invalid_horizons > 0:

        raise RuntimeError(
            "Invalid backtest forecast horizon"
        )


    # ==========================================
    # 9. CALCULATE MODEL ACCURACY
    # ==========================================

    evaluation_df = (

        backtest_df

        .groupBy(
            "medicine_id",
            "medicine_name",
            "model_name",
            "model_version",
            "training_start_date",
            "training_end_date",
            "training_record_count"
        )

        .agg(

            F.min("demand_date")
                .alias("test_start_date"),

            F.max("demand_date")
                .alias("test_end_date"),

            F.count("*")
                .alias("test_record_count"),

            F.sum("actual_demand")
                .alias("total_actual_demand"),

            F.sum("predicted_demand")
                .alias("total_predicted_demand"),

            F.avg("absolute_error")
                .alias("mae"),

            F.sqrt(
                F.avg("squared_error")
            ).alias("rmse"),

            F.avg("absolute_percentage_error")
                .alias("mape"),

            F.sum("absolute_error")
                .alias("total_absolute_error"),

            F.avg("forecast_error")
                .alias("forecast_bias")
        )

        .withColumn(

            "wape",

            F.when(

                F.col("total_actual_demand") > 0,

                F.col("total_absolute_error")
                * 100
                / F.col("total_actual_demand")
            )
        )
    )


    # ==========================================
    # 10. SELECT BEST MODEL PER MEDICINE
    # ==========================================

    # Primary selection metric: WAPE
    # Secondary metric: RMSE
    # Final tie-breaker: model name
    #
    # When actual demand is zero, WAPE is NULL.
    # RMSE is then used for comparison.

    ranking_window = (

        Window

        .partitionBy("medicine_id")

        .orderBy(

            F.col("wape").asc_nulls_last(),

            F.col("rmse").asc(),

            F.col("model_name").asc()
        )
    )

    evaluation_df = (

        evaluation_df

        .withColumn(
            "model_rank",
            F.row_number().over(ranking_window)
        )

        .withColumn(
            "is_best_model",
            F.col("model_rank") == 1
        )
    )

    for metric in [
        "mae",
        "rmse",
        "mape",
        "wape",
        "forecast_bias"
    ]:

        evaluation_df = evaluation_df.withColumn(
            metric,
            F.round(F.col(metric), 6)
        )

    evaluation_df = evaluation_df.cache()

    evaluation_count = evaluation_df.count()

    if evaluation_count != model_count:

        raise RuntimeError(
            "Model evaluation reconciliation failed"
        )

    if evaluation_df.filter(
        F.col("test_record_count") != TEST_DAYS
    ).count() > 0:

        raise RuntimeError(
            "Invalid model evaluation record count"
        )


    # ==========================================
    # 11. VALIDATE SELECTED MODELS
    # ==========================================

    best_models_df = (

        evaluation_df

        .filter(F.col("is_best_model") == True)

        .select(
            "medicine_id",
            "medicine_name",
            "model_name",
            "model_version",
            "mae",
            "rmse",
            "mape",
            "wape",
            "forecast_bias",
            "model_rank"
        )

        .cache()
    )

    best_model_count = best_models_df.count()

    if best_model_count != medicine_count:

        raise RuntimeError(
            "Best model selection failed"
        )

    duplicate_backtests = (

        backtest_df

        .groupBy(
            "medicine_id",
            "model_name",
            "demand_date"
        )

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    if duplicate_backtests > 0:

        raise RuntimeError(
            "Duplicate backtest predictions detected"
        )


    # ==========================================
    # 12. SAVE MODEL PARAMETERS
    # ==========================================

    models_df.write.mode("overwrite").parquet(
        f"{MODEL_PATH}/model_parameters"
    )


    # ==========================================
    # 13. SAVE BACKTEST RESULTS
    # ==========================================

    backtest_df.select(

        "medicine_id",
        "medicine_name",
        "model_name",
        "model_version",
        "demand_date",
        "forecast_origin_date",
        "forecast_horizon_day",
        "actual_demand",
        "predicted_demand",
        "forecast_error",
        "absolute_error",
        "squared_error",
        "absolute_percentage_error"

    ).write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/backtest_results"
    )


    # ==========================================
    # 14. SAVE MODEL EVALUATION RESULTS
    # ==========================================

    evaluation_df.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/model_evaluation"
    )

    best_models_df.write.mode("overwrite").parquet(
        f"{MODEL_PATH}/best_models"
    )


    # ==========================================
    # 15. VERIFY SAVED OUTPUTS
    # ==========================================

    expected_outputs = {

        f"{MODEL_PATH}/model_parameters":
            model_count,

        f"{OUTPUT_PATH}/backtest_results":
            backtest_count,

        f"{OUTPUT_PATH}/model_evaluation":
            evaluation_count,

        f"{MODEL_PATH}/best_models":
            best_model_count
    }

    for path, expected in expected_outputs.items():

        actual = spark.read.parquet(path).count()

        if actual != expected:

            raise RuntimeError(
                f"Output reconciliation failed: {path}"
            )

        print(f"{path}: {actual} records - PASS")


    # ==========================================
    # 16. DISPLAY MODEL PARAMETERS
    # ==========================================

    print("\nForecasting model parameters")

    models_df.select(

        "medicine_id",
        "medicine_name",
        "model_name",
        "window_days",
        "model_prediction"

    ).orderBy(
        "medicine_id",
        "model_name"
    ).show(20, truncate=False)


    # ==========================================
    # 17. DISPLAY BACKTEST PREDICTIONS
    # ==========================================

    print("\nHistorical backtest results")

    backtest_df.select(

        "medicine_id",
        "demand_date",
        "model_name",
        "actual_demand",
        "predicted_demand",
        "forecast_error"

    ).orderBy(
        "medicine_id",
        "demand_date",
        "model_name"
    ).show(20, truncate=False)


    # ==========================================
    # 18. DISPLAY MODEL EVALUATION
    # ==========================================

    print("\nModel accuracy evaluation")

    evaluation_df.select(

        "medicine_id",
        "medicine_name",
        "model_name",
        "mae",
        "rmse",
        "mape",
        "wape",
        "forecast_bias",
        "model_rank",
        "is_best_model"

    ).orderBy(
        "medicine_id",
        "model_rank"
    ).show(20, truncate=False)


    # ==========================================
    # 19. BEST MODEL DISTRIBUTION
    # ==========================================

    print("\nBest model distribution")

    best_models_df.groupBy(
        "model_name"
    ).count().show(truncate=False)


    # ==========================================
    # 20. OVERALL MODEL PERFORMANCE
    # ==========================================

    print("\nOverall model performance")

    (
        backtest_df

        .groupBy("model_name")

        .agg(

            F.count("*")
                .alias("predictions"),

            F.round(
                F.avg("absolute_error"), 4
            ).alias("overall_mae"),

            F.round(
                F.sqrt(F.avg("squared_error")), 4
            ).alias("overall_rmse"),

            F.sum("absolute_error")
                .alias("total_absolute_error"),

            F.sum("actual_demand")
                .alias("total_actual_demand")
        )

        .withColumn(

            "overall_wape",

            F.when(
                F.col("total_actual_demand") > 0,

                F.round(
                    F.col("total_absolute_error")
                    * 100
                    / F.col("total_actual_demand"),
                    4
                )
            )
        )

        .show(truncate=False)
    )


    # ==========================================
    # 21. FINAL EXECUTION SUMMARY
    # ==========================================

    print("\n========================================")
    print("FORECAST MODEL TRAINING SUMMARY")
    print("========================================")

    print("Total medicines:", medicine_count)
    print("Training records:", training_count)
    print("Testing records:", testing_count)
    print("Model types: MA7, MA30")
    print("Model parameters:", model_count)
    print("Backtest predictions:", backtest_count)
    print("Evaluation records:", evaluation_count)
    print("Selected best models:", best_model_count)
    print("Duplicate backtests:", duplicate_backtests)

    print("Chronological validation: PASS")
    print("Model validation: PASS")
    print("Backtest reconciliation: PASS")
    print("Output reconciliation: PASS")
    print("Execution status: SUCCESS")

    print("========================================")

finally:

    spark.stop()

