FROM aviation-python:1.2

RUN pip install --no-cache-dir \
    "snowflake-connector-python>=3.12,<4.0" \
    snowflake-ingest

RUN python -c "import snowflake.connector; import snowflake.ingest; print('Import validation successful')"

WORKDIR /app/pharma
