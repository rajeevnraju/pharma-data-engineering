import sys
import uuid

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/app/pharma/forecasting/config")

from snowflake_config import get_snowflake_options

OUTPUT_PATH = "/app/pharma/forecasting/output"

EXECUTION_ID = str(uuid.uuid4())

START_TIMESTAMP = datetime.now(
    timezone.utc
).replace(tzinfo=None)

FORECAST_DAYS = 30
TOTAL_MODELS = 2

spark = (
    SparkSession.builder
    .appName("PharmaForecastSnowflakeLoad")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

sf_options = get_snowflake_options()

SF_FORMAT = "net.snowflake.spark.snowflake"

stats = {
    "source_record_count": None,
    "valid_record_count": None,
    "invalid_record_count": None,
    "total_medicines": None,
    "eligible_medicines": None,
    "skipped_medicines": None,
    "training_record_count": None,
    "test_record_count": None,
    "forecast_record_count": 0,
    "backtest_record_count": 0,
    "evaluation_record_count": 0
}


# ==========================================
# 1. COMMON SNOWFLAKE FUNCTIONS
# ==========================================

def read_snowflake(query):

    return (
        spark.read
        .format(SF_FORMAT)
        .options(**sf_options)
        .option("query", query)
        .load()
    )


def snowflake_count(table_name):

    query = f"""
        SELECT COUNT(*) AS RECORD_COUNT
        FROM PHARMA_DB.ANALYTICS.{table_name}
        WHERE EXECUTION_ID = '{EXECUTION_ID}'
    """

    return int(
        read_snowflake(query).first()[0]
    )


def validate_unique(df, keys):

    if df.filter(
        F.col(keys[0]).isNull()
    ).count() > 0:

        raise RuntimeError(
            f"Null identifier: {keys}"
        )

    duplicates = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicates > 0:

        raise RuntimeError(
            f"Duplicate records detected: {keys}"
        )


def write_snowflake(df, table_name):

    expected_count = df.count()

    existing_count = snowflake_count(table_name)

    if existing_count > 0:

        raise RuntimeError(
            f"Execution already exists in {table_name}"
        )

    uppercase_df = df.toDF(
        *[column.upper() for column in df.columns]
    )

    (
        uppercase_df.write
        .format(SF_FORMAT)
        .options(**sf_options)
        .option("dbtable", table_name)
        .option("column_mapping", "name")
        .option("column_mismatch_behavior", "ignore")
        .option("column_mismatch_behavior", "ignore")
        .mode("append")
        .save()
    )

    actual_count = snowflake_count(table_name)

    if actual_count != expected_count:

        raise RuntimeError(
            f"{table_name} reconciliation failed: "
            f"expected={expected_count}, "
            f"actual={actual_count}"
        )

    print(
        f"{table_name}: "
        f"{actual_count} records loaded - PASS"
    )

    return actual_count


# ==========================================
# 2. EXECUTION AUDIT FUNCTION
# ==========================================

def write_execution_log(status, error_message=None):

    end_timestamp = datetime.now(
        timezone.utc
    ).replace(tzinfo=None)

    schema = """
        execution_id string,
        pipeline_name string,
        start_timestamp timestamp,
        end_timestamp timestamp,
        source_view string,
        source_record_count long,
        valid_record_count long,
        invalid_record_count long,
        total_medicines long,
        eligible_medicines long,
        skipped_medicines long,
        training_record_count long,
        test_record_count long,
        forecast_horizon_days long,
        total_models long,
        forecast_record_count long,
        backtest_record_count long,
        evaluation_record_count long,
        status string,
        error_message string
    """

    log_df = spark.createDataFrame(
        [(
            EXECUTION_ID,
            "PHARMA_DEMAND_FORECASTING_LOAD",
            START_TIMESTAMP,
            end_timestamp,
            "PHARMA_DB.ANALYTICS.VW_FORECAST_INPUT",
            stats["source_record_count"],
            stats["valid_record_count"],
            stats["invalid_record_count"],
            stats["total_medicines"],
            stats["eligible_medicines"],
            stats["skipped_medicines"],
            stats["training_record_count"],
            stats["test_record_count"],
            FORECAST_DAYS,
            TOTAL_MODELS,
            stats["forecast_record_count"],
            stats["backtest_record_count"],
            stats["evaluation_record_count"],
            status,
            error_message
        )],
        schema=schema
    )

    write_snowflake(
        log_df,
        "FORECAST_EXECUTION_LOG"
    )


try:

    print("\nExecution ID:", EXECUTION_ID)


    # ==========================================
    # 3. READ LOCAL PARQUET DATASETS
    # ==========================================

    forecast_df = spark.read.parquet(
        f"{OUTPUT_PATH}/future_forecast_results"
    ).cache()

    backtest_df = spark.read.parquet(
        f"{OUTPUT_PATH}/backtest_results"
    ).cache()

    evaluation_df = spark.read.parquet(
        f"{OUTPUT_PATH}/model_evaluation"
    ).cache()

    history_df = spark.read.parquet(
        f"{OUTPUT_PATH}/validated_demand"
    )

    rejected_df = spark.read.parquet(
        f"{OUTPUT_PATH}/rejected_records"
    )

    quality_df = spark.read.parquet(
        f"{OUTPUT_PATH}/data_quality_summary"
    )

    training_df = spark.read.parquet(
        f"{OUTPUT_PATH}/training_data"
    )

    testing_df = spark.read.parquet(
        f"{OUTPUT_PATH}/testing_data"
    )


    # ==========================================
    # 4. COLLECT EXECUTION STATISTICS
    # ==========================================

    clean_count = quality_df.agg(
        F.sum("history_days")
    ).first()[0] or 0

    rejected_count = rejected_df.count()

    medicine_count = (
        history_df
        .select("medicine_id")
        .distinct()
        .count()
    )

    total_medicines = (
        quality_df.select("medicine_id")
        .unionByName(
            rejected_df.select("medicine_id")
        )
        .filter(
            F.col("medicine_id").isNotNull()
            & (F.col("medicine_id") != "")
        )
        .distinct()
        .count()
    )

    stats["source_record_count"] = (
        int(clean_count) + rejected_count
    )

    stats["valid_record_count"] = int(clean_count)

    stats["invalid_record_count"] = rejected_count

    stats["total_medicines"] = total_medicines

    stats["eligible_medicines"] = medicine_count

    stats["skipped_medicines"] = (
        total_medicines - medicine_count
    )

    stats["training_record_count"] = (
        training_df.count()
    )

    stats["test_record_count"] = (
        testing_df.count()
    )

    if medicine_count == 0:

        raise RuntimeError(
            "No eligible medicines"
        )


    # ==========================================
    # 5. VALIDATE SOURCE RECORD COUNTS
    # ==========================================

    expected_predictions = (
        medicine_count
        * FORECAST_DAYS
        * TOTAL_MODELS
    )

    expected_evaluations = (
        medicine_count * TOTAL_MODELS
    )

    if forecast_df.count() != expected_predictions:

        raise RuntimeError(
            "Invalid future forecast count"
        )

    if backtest_df.count() != expected_predictions:

        raise RuntimeError(
            "Invalid backtest count"
        )

    if evaluation_df.count() != expected_evaluations:

        raise RuntimeError(
            "Invalid evaluation count"
        )

    if forecast_df.filter(
        F.col("is_selected_model")
    ).count() != medicine_count * FORECAST_DAYS:

        raise RuntimeError(
            "Invalid selected forecast count"
        )

    if evaluation_df.filter(
        F.col("is_best_model")
    ).count() != medicine_count:

        raise RuntimeError(
            "Invalid best model count"
        )

    print("Source validation: PASS")


    # ==========================================
    # 6. PREPARE FUTURE FORECAST RESULTS
    # ==========================================

    forecast_df = (

        forecast_df

        .withColumn(
            "execution_id",
            F.lit(EXECUTION_ID)
        )

        .withColumn(
            "forecast_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    "execution_id",
                    "medicine_id",
                    "model_name",
                    F.col("forecast_date").cast("string")
                ),
                256
            )
        )

        .withColumn(
            "created_timestamp",
            F.lit(START_TIMESTAMP)
        )

        .select(
            "forecast_id",
            "execution_id",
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
            "source_system",
            "created_timestamp"
        )
    )

    validate_unique(
        forecast_df,
        ["forecast_id"]
    )


    # ==========================================
    # 7. PREPARE BACKTEST RESULTS
    # ==========================================

    backtest_df = (

        backtest_df

        .withColumn(
            "execution_id",
            F.lit(EXECUTION_ID)
        )

        .withColumn(
            "backtest_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    "execution_id",
                    "medicine_id",
                    "model_name",
                    F.col("demand_date").cast("string")
                ),
                256
            )
        )

        .withColumn(
            "created_timestamp",
            F.lit(START_TIMESTAMP)
        )

        .select(
            "backtest_id",
            "execution_id",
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
            "absolute_percentage_error",
            "created_timestamp"
        )
    )

    validate_unique(
        backtest_df,
        ["backtest_id"]
    )


    # ==========================================
    # 8. PREPARE MODEL EVALUATION RESULTS
    # ==========================================

    evaluation_df = (

        evaluation_df

        .withColumn(
            "execution_id",
            F.lit(EXECUTION_ID)
        )

        .withColumn(
            "evaluation_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    "execution_id",
                    "medicine_id",
                    "model_name"
                ),
                256
            )
        )

        .withColumn(
            "evaluation_timestamp",
            F.lit(START_TIMESTAMP)
        )

        .select(
            "evaluation_id",
            "execution_id",
            "medicine_id",
            "medicine_name",
            "model_name",
            "model_version",
            "training_start_date",
            "training_end_date",
            "test_start_date",
            "test_end_date",
            "training_record_count",
            "test_record_count",
            "total_actual_demand",
            "total_predicted_demand",
            "mae",
            "rmse",
            "mape",
            "wape",
            "forecast_bias",
            "model_rank",
            "is_best_model",
            "evaluation_timestamp"
        )
    )

    validate_unique(
        evaluation_df,
        ["evaluation_id"]
    )


    # ==========================================
    # 9. LOAD FUTURE FORECAST RESULTS
    # ==========================================

    stats["forecast_record_count"] = (
        write_snowflake(
            forecast_df,
            "FORECAST_RESULTS"
        )
    )


    # ==========================================
    # 10. LOAD BACKTEST RESULTS
    # ==========================================

    stats["backtest_record_count"] = (
        write_snowflake(
            backtest_df,
            "FORECAST_BACKTEST_RESULTS"
        )
    )


    # ==========================================
    # 11. LOAD MODEL EVALUATION RESULTS
    # ==========================================

    stats["evaluation_record_count"] = (
        write_snowflake(
            evaluation_df,
            "FORECAST_MODEL_EVALUATION"
        )
    )


    # ==========================================
    # 12. WRITE SUCCESS AUDIT LOG
    # ==========================================

    write_execution_log("SUCCESS")


    # ==========================================
    # 13. FINAL EXECUTION SUMMARY
    # ==========================================

    print("\n========================================")
    print("SNOWFLAKE FORECAST LOAD SUMMARY")
    print("========================================")

    print("Execution ID:", EXECUTION_ID)

    for key, value in stats.items():

        print(f"{key}: {value}")

    print("Forecast horizon days:", FORECAST_DAYS)
    print("Total model types:", TOTAL_MODELS)

    print("Duplicate ID validation: PASS")
    print("Snowflake reconciliation: PASS")
    print("Execution status: SUCCESS")

    print("========================================")


except Exception as error:

    # Check whether partial writes reached Snowflake.

    for key, table in [

        ("forecast_record_count",
         "FORECAST_RESULTS"),

        ("backtest_record_count",
         "FORECAST_BACKTEST_RESULTS"),

        ("evaluation_record_count",
         "FORECAST_MODEL_EVALUATION")
    ]:

        try:

            stats[key] = snowflake_count(table)

        except Exception:

            stats[key] = None

    try:

        # Avoid recording a second audit row if
        # the original audit write already succeeded.

        if snowflake_count(
            "FORECAST_EXECUTION_LOG"
        ) == 0:

            write_execution_log(
                "FAILED",
                type(error).__name__
                + ": Forecast loading failed"
            )

    except Exception as audit_error:

        print(
            "Audit logging failed:",
            type(audit_error).__name__
        )

    print("Failed execution ID:", EXECUTION_ID)

    raise

finally:

    spark.stop()

