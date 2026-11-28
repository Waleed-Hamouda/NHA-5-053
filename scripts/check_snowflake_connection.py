"""Checks the Snowflake key-pair connection configured in .env."""
import os

import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

with snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
    role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "IOT_WH"),
    database=os.getenv("SNOWFLAKE_DATABASE", "IOT_DB"),
    schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
) as conn:
    row = conn.cursor().execute(
        "SELECT CURRENT_USER(), CURRENT_ACCOUNT(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()"
    ).fetchone()
    print("Connected:", row)
