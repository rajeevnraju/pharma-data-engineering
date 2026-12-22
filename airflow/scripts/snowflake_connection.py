from pathlib import Path

import snowflake.connector

from cryptography.hazmat.primitives import serialization


def get_connection():

    key_path = Path(
        "/app/pharma/snowflake/keys/rsa_key.p8"
    )

    private_key = serialization.load_pem_private_key(
        key_path.read_bytes(),
        password=None,
    )

    private_key_bytes = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    return snowflake.connector.connect(
        account="YPEYVDG-IQ68228",
        user="RAJEEVNARICHAN@GMAIL.COM",
        private_key=private_key_bytes,
        authenticator="SNOWFLAKE_JWT",
        warehouse="COMPUTE_WH",
        database="PHARMA_DB",
        schema="RAW",
        role="SYSADMIN",
        login_timeout=30,
        network_timeout=60,
        session_parameters={
            "TIMEZONE": "UTC",
            "QUERY_TAG": "PHARMA_AIRFLOW_VALIDATION",
            "STATEMENT_TIMEOUT_IN_SECONDS": 120,
        },
    )

