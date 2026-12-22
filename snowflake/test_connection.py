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

    cursor.execute("""
        SELECT
            CURRENT_USER(),
            CURRENT_ROLE(),
            CURRENT_WAREHOUSE(),
            CURRENT_DATABASE(),
            CURRENT_SCHEMA()
    """)

    print("Snowflake connection successful!")
    print("Session details:", cursor.fetchone())

    cursor.execute("SELECT COUNT(*) FROM RAW_MEDICINES")
    print("Medicine record count:", cursor.fetchone()[0])

finally:
    connection.close()
