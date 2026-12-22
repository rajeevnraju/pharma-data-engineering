import snowflake.connector

connection = snowflake.connector.connect(
    account="YPEYVDG-IQ68228",
    user="RAJEEVNARICHAN@GMAIL.COM",
    authenticator="SNOWFLAKE_JWT",
    private_key_file="/app/pharma/snowflake/keys/rsa_key.p8",
    warehouse="COMPUTE_WH",
    database="PHARMA_DB",
    schema="RAW",
    role="SYSADMIN"
)

try:
    cursor = connection.cursor()

    print("Connected to Snowflake")

    print("Uploading historical sales file...")

    cursor.execute("""
        PUT file:///app/pharma/data/historical/medicine_sales.jsonl
        @PHARMA_DB.RAW.HISTORICAL_STAGE
        AUTO_COMPRESS = TRUE
        OVERWRITE = FALSE
    """)

    for row in cursor.fetchall():
        print(row)

    print("Loading historical sales into RAW table...")

    cursor.execute("""
        COPY INTO PHARMA_DB.RAW.RAW_HISTORICAL_SALES
        (RECORD_DATA, SOURCE_FILE)
        FROM (
            SELECT $1, METADATA$FILENAME
            FROM @PHARMA_DB.RAW.HISTORICAL_STAGE
        )
        FILES = ('medicine_sales.jsonl.gz')
        FILE_FORMAT = (
            FORMAT_NAME = 'PHARMA_DB.RAW.FF_JSON_STREAM'
        )
        ON_ERROR = 'ABORT_STATEMENT'
    """)

    for row in cursor.fetchall():
        print(row)

    cursor.execute("""
        SELECT COUNT(*)
        FROM PHARMA_DB.RAW.RAW_HISTORICAL_SALES
    """)

    count = cursor.fetchone()[0]

    print("Historical sales record count:", count)

    if count == 50000:
        print("Historical sales validation PASSED")
    else:
        raise RuntimeError("Historical sales count mismatch")

finally:
    connection.close()
