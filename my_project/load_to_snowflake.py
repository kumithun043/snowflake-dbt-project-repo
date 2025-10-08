import json
import zipfile
import os
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import logging
import tempfile
import shutil
import csv

# -------------------------------------------------
# LOGGING CONFIGURATION
# -------------------------------------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# -------------------------------------------------
# LOAD TABLE SCHEMA FROM CSV
# -------------------------------------------------
def load_table_schema(schema_csv_path):
    """Reads table_schema.csv -> {table_name: {column_name: sql_type}}"""
    schema = {}
    with open(schema_csv_path, mode="r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            table = row["TABLE"].upper()
            column = row["COLUMN"].upper()
            sql_type = row["TYPE"].upper()
            if table not in schema:
                schema[table] = {}
            schema[table][column] = sql_type
    return schema


# -------------------------------------------------
# UPLOAD FUNCTION
# -------------------------------------------------
def upload_json_zip_to_snowflake(zip_file_path, schema_csv_path):
    conn = None
    temp_dir = None

    try:
        # ---------------------------------------------
        # SNOWFLAKE CONNECTION FROM DEVCONTAINER ENV
        # ---------------------------------------------
        connection_params = {
            "user": os.environ["SNOW_USER"],
            "password": os.environ["SNOW_PWD"],
            "account": os.environ["SNOW_ACCOUNT"],
            "warehouse": os.environ["SNOW_WAREHOUSE"],
            "database": os.environ["SNOW_DATABASE"],
            "schema": os.environ["SNOW_SCHEMA"]
        }

        conn = snowflake.connector.connect(**connection_params)
        cursor = conn.cursor()

        db = connection_params["database"]
        schema = connection_params["schema"]
        logger.info(f"Connected to Snowflake: {db}.{schema}")

        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {db}.{schema}")
        cursor.execute(f"USE DATABASE {db}")
        cursor.execute(f"USE SCHEMA {schema}")
        cursor.close()

        # ---------------------------------------------
        # LOAD TABLE SCHEMA DEFINITIONS
        # ---------------------------------------------
        table_schema = load_table_schema(schema_csv_path)
        logger.info(f"Loaded schema definitions for {len(table_schema)} tables")

        # ---------------------------------------------
        # UNZIP THE DATA FILES
        # ---------------------------------------------
        temp_dir = tempfile.mkdtemp()
        with zipfile.ZipFile(zip_file_path, "r") as zip_ref:
            zip_ref.extractall(temp_dir)
        logger.info(f"Extracted files to {temp_dir}")

        # ---------------------------------------------
        # PROCESS EACH JSON FILE
        # ---------------------------------------------
        json_files = [
            os.path.join(root, f)
            for root, _, files in os.walk(temp_dir)
            for f in files if f.lower().endswith(".json")
        ]

        logger.info(f"Found {len(json_files)} JSON files to process")

        for json_file in json_files:
            try:
                with open(json_file, "r", encoding="utf-8") as f:
                    data = json.load(f)

                if isinstance(data, dict):
                    data = [data]
                if not isinstance(data, list) or not data:
                    logger.warning(f"Skipping {json_file}: invalid or empty JSON")
                    continue

                df = pd.json_normalize(data)
                df.columns = [c.upper() for c in df.columns]

                # Add metadata columns
                df["_SOURCE_FILE"] = os.path.basename(json_file)
                df["_LOADED_AT"] = pd.Timestamp.now()

                # Determine table name
                file_name = os.path.splitext(os.path.basename(json_file))[0]
                table_name = "".join(c if c.isalnum() or c == "_" else "_" for c in file_name.upper())

                logger.info(f"Processing {table_name} ({len(df)} rows, {len(df.columns)} columns)")

                # Build CREATE TABLE statement using table_schema.csv
                if table_name in table_schema:
                    cols = table_schema[table_name]
                    col_defs = []
                    for col in df.columns:
                        col_type = cols.get(col, "VARCHAR")
                        col_defs.append(f"{col} {col_type}")
                    ddl = f"CREATE TABLE IF NOT EXISTS {db}.{schema}.{table_name} ({', '.join(col_defs)})"
                    conn.cursor().execute(ddl)
                else:
                    logger.warning(f"No schema found for {table_name}, creating with VARCHAR columns")
                    col_defs = [f"{col} VARCHAR" for col in df.columns]
                    ddl = f"CREATE TABLE IF NOT EXISTS {db}.{schema}.{table_name} ({', '.join(col_defs)})"
                    conn.cursor().execute(ddl)

                conn.cursor().execute(f"USE DATABASE {db}")
                conn.cursor().execute(f"USE SCHEMA {schema}")

                # Insert using write_pandas
                success, nchunks, nrows, _ = write_pandas(
                    conn=conn,
                    df=df,
                    table_name=table_name,
                    chunk_size=10000,
                    quote_identifiers=False
                )

                if success:
                    logger.info(f"✅ Loaded {nrows} rows into {db}.{schema}.{table_name}")
                else:
                    logger.error(f"❌ Failed to load {json_file}")

            except Exception as e:
                logger.error(f"Error processing {json_file}: {e}")
                continue

    except Exception as e:
        logger.error(f"Upload failed: {e}")
        raise

    finally:
        if conn:
            conn.close()
            logger.info("Disconnected from Snowflake")
        if temp_dir and os.path.exists(temp_dir):
            shutil.rmtree(temp_dir)
            logger.info("Cleaned up temporary files")


# -------------------------------------------------
# RUN
# -------------------------------------------------
if __name__ == "__main__":
    zip_file_path = "input/data.zip"            # Path to data.zip in your project
    schema_csv_path = "table_schema.csv"        # CSV with TABLE, COLUMN, TYPE
    upload_json_zip_to_snowflake(zip_file_path, schema_csv_path)
    print("✅ Upload completed successfully!")
