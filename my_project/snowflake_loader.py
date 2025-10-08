from __future__ import annotations
from pathlib import Path
import os
import re
import sys
import tempfile
import zipfile
import glob
import csv
import json
import time
import snowflake.connector
from snowflake.connector import DictCursor

### CONFIGURATION ###

input_directory_path = "input/"
output_directory_path = "output/"

# Snowflake connection parameters (read from environment variables)
SNOWFLAKE_ACCOUNT = os.getenv('SNOW_ACCOUNT')
SNOWFLAKE_USER = os.getenv('SNOW_USER')
SNOWFLAKE_PASSWORD = os.getenv('SNOW_PWD')
SNOWFLAKE_DATABASE = 'SFPRACTICE'
SNOWFLAKE_SCHEMA = 'RAW'
SNOWFLAKE_WAREHOUSE = 'COMPUTE_WH'

# Internal stage name for uploading files
INTERNAL_STAGE_NAME = 'JSON_DATA_STAGE'

# For cleaning zip files
zip_pattern = '*.zip'
non_data_zip_pattern = re.compile(r"^(?!(data_|cleaned_)).*\.zip$")
data_zip_pattern = 'data_*.zip'

# Configuration file paths
table_schema_path = "table_schema.csv"

# Tables that should NOT be deduplicated
transaction_tables = []

### END OF CONFIGURATION ###

input_directory = Path(input_directory_path)
output_directory = Path(output_directory_path)

def measure_time(func):
    """Decorator to measure execution time of functions."""
    def wrapper(*args, **kwargs):
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        execution_time = end_time - start_time
        print(f"⏱️  Execution time for {func.__name__}: {execution_time:.2f} seconds")
        return result
    return wrapper


# ============================================================================
# SECTION 1: JSON CLEANING FUNCTIONS
# ============================================================================

trailing_comma_pattern = re.compile(r':,')
trailing_braces_pattern = re.compile(r':}')
control_character_pattern = re.compile(r'[\x00-\x1f\x7f-\x9f]')
invalid_date_pattern = re.compile(r':\"--\"')

def clean_line(line):
    """Clean a single line of JSON by fixing common malformations."""
    line = trailing_comma_pattern.sub(":0,", line)
    line = trailing_braces_pattern.sub(":0}", line)
    line = control_character_pattern.sub('', line)
    line = invalid_date_pattern.sub(':null', line)
    return line


@measure_time
def clean_zip_file(zip_file, chunk_size=100):
    """Clean all JSON files inside a zip archive."""
    with tempfile.TemporaryDirectory() as temp_dir:
        with zipfile.ZipFile(zip_file, "r") as zip_ref:
            zip_ref.extractall(temp_dir)
        
        clean_files_dir = Path(temp_dir) / "clean_files"
        clean_files_dir.mkdir(parents=True, exist_ok=True)
        
        for json_file_path in glob.glob(f"{temp_dir}/*.json"):
            clean_file_path = clean_files_dir / Path(json_file_path).name
            
            with open(json_file_path, "r") as input_file, \
                 open(clean_file_path, "w") as output_file:
                while True:
                    chunk = input_file.readlines(chunk_size)
                    if not chunk:
                        break
                    cleaned_lines = [clean_line(line) for line in chunk]
                    output_file.writelines(cleaned_lines)
        
        original_directory = zip_file.parent
        new_filename = f"data_{zip_file.name}"
        clean_zip_path = original_directory / new_filename
        
        with zipfile.ZipFile(clean_zip_path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as zip_ref:
            for clean_file_path in clean_files_dir.glob("*.json"):
                zip_ref.write(clean_file_path, arcname=clean_file_path.name)
        
        try:
            zip_file.rename(zip_file.with_stem(f"cleaned_{zip_file.stem}"))
        except:
            filepath, filename = os.path.split(str(zip_file))
            os.rename(str(zip_file), os.path.join(filepath, f"cleaned_{filename}"))


@measure_time
def clean_zip_files(zip_files):
    """Clean multiple zip files."""
    for zip_file in zip_files:
        zip_file_path = Path(zip_file)
        print(f"🧹 Cleaning zip file: {zip_file_path.name}")
        clean_zip_file(zip_file_path)


# ============================================================================
# SECTION 2: SNOWFLAKE CONNECTION & SETUP
# ============================================================================

def get_snowflake_connection():
    """Establish connection to Snowflake."""
    print("🔌 Connecting to Snowflake...")
    
    if not all([SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD]):
        raise ValueError(
            "Missing Snowflake credentials! Please set: "
            "SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD"
        )
    
    try:
        conn = snowflake.connector.connect(
            account=SNOWFLAKE_ACCOUNT,
            user=SNOWFLAKE_USER,
            password=SNOWFLAKE_PASSWORD,
            warehouse=SNOWFLAKE_WAREHOUSE,
            database=SNOWFLAKE_DATABASE,
            schema=SNOWFLAKE_SCHEMA
        )
        print(f"✅ Connected to Snowflake: {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}")
        return conn
    except Exception as e:
        print(f"❌ Failed to connect to Snowflake: {str(e)}")
        raise


@measure_time
def setup_snowflake_stage(conn):
    """
    Create internal stage in Snowflake for uploading JSON files.
    
    DETAILED EXPLANATION OF STAGING:
    ================================
    
    Snowflake uses a "stage" as an intermediate location between your local files
    and the final table. Think of it as a "loading dock" for your data.
    
    Types of Stages:
    1. Internal Stage: Storage managed by Snowflake (what we're using)
    2. External Stage: Points to S3/Azure/GCS buckets
    
    Why Staging is Needed:
    - Snowflake doesn't directly read from your local filesystem
    - Staging allows bulk operations (faster than row-by-row INSERT)
    - Provides intermediate checkpoint for troubleshooting
    - Enables data transformation during load
    
    FILE_FORMAT: Tells Snowflake how to parse the staged files
    STRIP_OUTER_ARRAY: Required when JSON is an array of objects [{ }, { }]
    """
    cursor = conn.cursor()
    
    try:
        # Create file format for JSON arrays
        # STRIP_OUTER_ARRAY = TRUE is CRITICAL for array-style JSON files
        create_format_sql = f"""
        CREATE OR REPLACE FILE FORMAT JSON_ARRAY_FORMAT
        TYPE = 'JSON'
        STRIP_OUTER_ARRAY = TRUE
        COMMENT = 'Format for JSON files with array of objects'
        """
        cursor.execute(create_format_sql)
        print(f"📝 Created file format: JSON_ARRAY_FORMAT")
        
        # Create internal stage using the file format
        create_stage_sql = f"""
        CREATE STAGE IF NOT EXISTS {INTERNAL_STAGE_NAME}
        FILE_FORMAT = JSON_ARRAY_FORMAT
        COMMENT = 'Stage for loading JSON data files'
        """
        cursor.execute(create_stage_sql)
        print(f"📦 Created/verified internal stage: {INTERNAL_STAGE_NAME}")
        
        # Verify stage exists by listing it
        cursor.execute("SHOW STAGES")
        stages = cursor.fetchall()
        print(f"   Available stages: {[s[1] for s in stages]}")
        
    except Exception as e:
        print(f"⚠️  Warning: Could not create stage: {str(e)}")
    finally:
        cursor.close()


# ============================================================================
# SECTION 3: TABLE SCHEMA MANAGEMENT
# ============================================================================

def load_table_schema():
    """Load table schema from CSV file."""
    table_schema = {}
    
    if not os.path.exists(table_schema_path):
        print(f"⚠️  Warning: {table_schema_path} not found. Using VARCHAR as default type.")
        return table_schema
    
    with open(table_schema_path, "r") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            key = f"{row['TABLE'].upper()}-{row['COLUMN'].upper()}"
            table_schema[key] = row['TYPE']
    
    print(f"📋 Loaded schema for {len(table_schema)} column definitions")
    return table_schema


def lookup_field_type(table_schema, table_name, field_name):
    """Look up the SQL data type for a given table and field."""
    key = f"{table_name.upper()}-{field_name.upper()}"
    return table_schema.get(key, "VARCHAR")


def get_table_columns_from_json(json_file_path):
    """Extract column names from a JSON file by reading the first record."""
    try:
        with open(json_file_path, 'r') as f:
            data = json.load(f)
            if isinstance(data, list) and len(data) > 0:
                return list(data[0].keys())
            return []
    except Exception as e:
        print(f"⚠️  Error reading JSON file {json_file_path}: {str(e)}")
        return []


# ============================================================================
# SECTION 4: TABLE CREATION
# ============================================================================

@measure_time
def create_snowflake_tables(conn, data_zip_files, table_schema):
    """Create Snowflake tables based on JSON files found in zip archives."""
    cursor = conn.cursor()
    table_headers = {}
    
    if not data_zip_files:
        print("⚠️  No data zip files found.")
        return table_headers
    
    first_zip = data_zip_files[0]
    print(f"🔍 Analyzing structure from: {first_zip.name}")
    
    with tempfile.TemporaryDirectory() as temp_dir:
        with zipfile.ZipFile(first_zip, "r") as zip_ref:
            zip_ref.extractall(temp_dir)
        
        for json_file_path in glob.glob(f"{temp_dir}/*.json"):
            file_name = os.path.basename(json_file_path)
            table_name = file_name.split(".")[0].upper()
            
            print(f"\n📊 Processing table: {table_name}")
            
            columns = get_table_columns_from_json(json_file_path)
            if not columns:
                print(f"⚠️  Skipping {table_name}: No columns found")
                continue
            
            table_fields = {}
            field_specs = []
            
            for column in columns:
                field_type = lookup_field_type(table_schema, table_name, column)
                table_fields[column.upper()] = field_type
                field_spec = f"{column.upper()} {field_type}"
                field_specs.append(field_spec)
            
            table_headers[table_name] = table_fields
            
            create_table_sql = f"""
            CREATE OR REPLACE TABLE {table_name} (
                {', '.join(field_specs)}
            )
            """
            
            print(f"🏗️  Creating table: {table_name}")
            print(f"   Columns: {len(field_specs)}")
            
            try:
                cursor.execute(create_table_sql)
                print(f"✅ Table {table_name} created successfully")
            except Exception as e:
                print(f"❌ Error creating table {table_name}: {str(e)}")
                continue
    
    cursor.close()
    return table_headers


# ============================================================================
# SECTION 5: DATA LOADING - IMPROVED VERSION WITH DIAGNOSTICS
# ============================================================================

@measure_time
def load_data_to_snowflake(conn, data_zip_files, table_headers):
    """
    Load data from JSON files into Snowflake tables.
    
    DETAILED EXPLANATION OF THE LOADING PROCESS:
    =============================================
    
    The loading happens in 3 stages:
    
    STAGE 1: LOCAL EXTRACTION
    -------------------------
    - Extract JSON files from zip to local temp directory
    - Files are now on your local filesystem
    
    STAGE 2: UPLOAD TO SNOWFLAKE STAGE (PUT command)
    ------------------------------------------------
    - PUT command uploads local file to Snowflake's internal stage
    - File is compressed automatically (gzip)
    - File now lives in Snowflake's cloud storage (S3/Azure/GCS)
    - Syntax: PUT file://local_path @stage_name/folder/
    
    IMPORTANT: PUT in Python Connector
    ----------------------------------
    - PUT is supported in snowflake-connector-python
    - However, it's less reliable than SnowSQL's PUT
    - Some versions have bugs with file paths
    - Alternative: Use Snowflake's PUT via cursor.execute()
    
    STAGE 3: LOAD INTO TABLE (COPY INTO command)
    ---------------------------------------------
    - COPY INTO reads from stage and loads into table
    - Parses JSON according to FILE_FORMAT
    - Performs bulk insert (parallel, optimized)
    - Returns statistics (rows loaded, errors, etc.)
    
    Why This 3-Stage Approach?
    ---------------------------
    1. Separation of concerns (upload vs load)
    2. Can retry COPY without re-uploading
    3. Can inspect staged files before loading
    4. Enables parallel loading of multiple files
    5. Better error handling and debugging
    """
    cursor = conn.cursor()
    
    for zip_file in data_zip_files:
        print(f"\n{'='*80}")
        print(f"📦 Processing zip file: {zip_file.name}")
        print(f"{'='*80}")
        
        with tempfile.TemporaryDirectory() as temp_dir:
            # STAGE 1: Extract JSON files to local temp directory
            print(f"📂 Extracting files to: {temp_dir}")
            with zipfile.ZipFile(zip_file, "r") as zip_ref:
                zip_ref.extractall(temp_dir)
            
            json_files = glob.glob(f"{temp_dir}/*.json")
            print(f"   Found {len(json_files)} JSON files")
            
            for json_file_path in json_files:
                file_name = os.path.basename(json_file_path)
                table_name = file_name.split(".")[0].upper()
                
                if table_name not in table_headers:
                    print(f"⚠️  Skipping {table_name}: Table not created")
                    continue
                
                print(f"\n📥 Loading data into table: {table_name}")
                print(f"   Source file: {file_name}")
                
                try:
                    # STAGE 2: Upload file to Snowflake internal stage
                    # ================================================
                    # PUT syntax: PUT file://local_path @stage_name/subfolder/
                    # - file:// prefix tells Snowflake it's a local file
                    # - @stage_name references the internal stage
                    # - subfolder organizes files by table
                    # - AUTO_COMPRESS=FALSE because we want to control compression
                    # - OVERWRITE=TRUE replaces existing file
                    
                    # Convert to absolute path and normalize for cross-platform
                    abs_path = os.path.abspath(json_file_path)
                    
                    # Use forward slashes even on Windows (Snowflake expects this)
                    normalized_path = abs_path.replace('\\', '/')
                    
                    put_sql = f"""
                    PUT file://{normalized_path} 
                    @{INTERNAL_STAGE_NAME}/{table_name}/ 
                    AUTO_COMPRESS=FALSE 
                    OVERWRITE=TRUE
                    """
                    
                    print(f"   📤 Uploading to stage: @{INTERNAL_STAGE_NAME}/{table_name}/")
                    print(f"   Local path: {normalized_path}")
                    
                    cursor.execute(put_sql)
                    put_result = cursor.fetchall()
                    
                    # Check PUT results
                    if put_result:
                        status = put_result[0]
                        print(f"   PUT Status: {status[6]}")  # Status is in column 6
                        if status[6] != 'UPLOADED' and status[6] != 'SKIPPED':
                            print(f"   ⚠️  PUT Warning: {status}")
                    
                    # Verify file is in stage
                    list_sql = f"LIST @{INTERNAL_STAGE_NAME}/{table_name}/"
                    cursor.execute(list_sql)
                    staged_files = cursor.fetchall()
                    print(f"   ✅ Files in stage: {len(staged_files)}")
                    for staged_file in staged_files:
                        print(f"      - {staged_file[0]}")
                    
                    # STAGE 3: Load data from stage into table
                    # ========================================
                    # COPY INTO syntax breakdown:
                    # - FROM @stage_name: Source location
                    # - FILE_FORMAT: How to parse the file
                    #   * STRIP_OUTER_ARRAY = TRUE: Tells Snowflake to treat file as array of objects
                    #   * Without this, it expects newline-delimited JSON (one object per line)
                    # - MATCH_BY_COLUMN_NAME: Match JSON keys to table columns (case insensitive)
                    # - ON_ERROR: CONTINUE = skip bad rows, ABORT = stop on first error
                    # - PURGE: Remove file from stage after successful load
                    
                    copy_sql = f"""
                    COPY INTO {table_name}
                    FROM @{INTERNAL_STAGE_NAME}/{table_name}/
                    FILE_FORMAT = JSON_ARRAY_FORMAT
                    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                    ON_ERROR = 'CONTINUE'
                    PURGE = TRUE
                    """
                    
                    print(f"   📊 Executing COPY INTO...")
                    result = cursor.execute(copy_sql)
                    
                    # Parse COPY INTO results
                    # Column structure: file, status, rows_parsed, rows_loaded, error_limit, errors_seen, first_error, ...
                    load_stats = cursor.fetchall()
                    
                    if load_stats:
                        total_rows_loaded = 0
                        total_errors = 0
                        
                        for stat in load_stats:
                            file_name_staged = stat[0]
                            status = stat[1]
                            rows_parsed = stat[2]
                            rows_loaded = stat[3]
                            errors_seen = stat[5]
                            first_error = stat[6] if len(stat) > 6 else None
                            
                            total_rows_loaded += rows_loaded
                            total_errors += errors_seen
                            
                            print(f"\n   📊 Load Statistics:")
                            print(f"      File: {file_name_staged}")
                            print(f"      Status: {status}")
                            print(f"      Rows Parsed: {rows_parsed}")
                            print(f"      Rows Loaded: {rows_loaded}")
                            print(f"      Errors: {errors_seen}")
                            
                            if first_error:
                                print(f"      ⚠️  First Error: {first_error}")
                        
                        if total_rows_loaded > 0:
                            print(f"\n   ✅ Successfully loaded {total_rows_loaded} rows into {table_name}")
                        else:
                            print(f"\n   ⚠️  WARNING: No rows loaded into {table_name}!")
                            print(f"   This could mean:")
                            print(f"      1. JSON format doesn't match table schema")
                            print(f"      2. All rows had errors")
                            print(f"      3. File is empty")
                            
                            # Debug: Show sample data from JSON
                            print(f"\n   🔍 Debugging - Sample JSON data:")
                            with open(json_file_path, 'r') as f:
                                sample = json.load(f)
                                if isinstance(sample, list) and len(sample) > 0:
                                    print(f"      First record: {json.dumps(sample[0], indent=2)[:200]}...")
                                    print(f"      Total records in file: {len(sample)}")
                    
                    else:
                        print(f"   ⚠️  No statistics returned from COPY INTO")
                    
                except Exception as e:
                    print(f"   ❌ Error loading {table_name}: {str(e)}")
                    print(f"   Error type: {type(e).__name__}")
                    
                    # Additional debugging
                    import traceback
                    print(f"\n   Stack trace:")
                    print(traceback.format_exc())
                    continue
    
    cursor.close()


# ============================================================================
# SECTION 6: DEDUPLICATION
# ============================================================================

@measure_time
def deduplicate_snowflake_tables(conn, table_headers):
    """Remove duplicate rows from tables using Snowflake's QUALIFY clause."""
    cursor = conn.cursor()
    
    print(f"\n{'='*80}")
    print("🔄 Starting deduplication process")
    print(f"{'='*80}")
    
    for table_name in table_headers.keys():
        if table_name in transaction_tables:
            print(f"⏭️  Skipping {table_name}: Transaction table (duplicates allowed)")
            continue
        
        print(f"\n🔍 Deduplicating table: {table_name}")
        
        try:
            # Check row counts
            count_sql = f"SELECT COUNT(*) as total FROM {table_name}"
            cursor.execute(count_sql)
            result = cursor.fetchone()
            total_rows = result[0]
            
            if total_rows == 0:
                print(f"   ⚠️  Table is empty, skipping deduplication")
                continue
            
            print(f"   Total rows before dedup: {total_rows}")
            
            # Get column list for PARTITION BY
            columns = ', '.join(table_headers[table_name].keys())
            
            # Create deduplicated temp table
            dedup_sql = f"""
            CREATE OR REPLACE TABLE {table_name}_TEMP AS
            SELECT *
            FROM {table_name}
            QUALIFY ROW_NUMBER() OVER (PARTITION BY {columns} ORDER BY {columns}) = 1
            """
            
            cursor.execute(dedup_sql)
            
            # Count rows in temp table
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}_TEMP")
            unique_rows = cursor.fetchone()[0]
            
            duplicates = total_rows - unique_rows
            
            if duplicates == 0:
                print(f"   ✅ No duplicates found")
                cursor.execute(f"DROP TABLE {table_name}_TEMP")
            else:
                print(f"   Found {duplicates} duplicates")
                
                # Swap tables
                swap_sql = f"ALTER TABLE {table_name} SWAP WITH {table_name}_TEMP"
                cursor.execute(swap_sql)
                
                # Drop old table
                drop_sql = f"DROP TABLE {table_name}_TEMP"
                cursor.execute(drop_sql)
                
                print(f"   ✅ Removed {duplicates} duplicates, kept {unique_rows} unique rows")
            
        except Exception as e:
            print(f"   ❌ Error deduplicating {table_name}: {str(e)}")
            continue
    
    cursor.close()


# ============================================================================
# SECTION 7: MAIN EXECUTION
# ============================================================================

@measure_time
def main():
    """Main execution function that orchestrates the entire ETL process."""
    overall_start = time.time()
    
    print("="*80)
    print("🚀 STARTING SNOWFLAKE DATA LOADER")
    print("="*80)
    
    # Create directories
    input_directory.mkdir(parents=True, exist_ok=True)
    output_directory.mkdir(parents=True, exist_ok=True)
    
    # Find zip files
    zip_files = list(input_directory.glob(zip_pattern))
    if not zip_files:
        print("❌ No zip files found in input directory.")
        sys.exit(0)
    
    zip_files.sort(key=lambda x: x.name)
    
    # Clean non-data zip files
    non_data_zip_files = [
        zip_file for zip_file in zip_files 
        if re.match(non_data_zip_pattern, zip_file.name)
    ]
    
    if non_data_zip_files:
        print(f"\n📋 Found {len(non_data_zip_files)} zip files to clean")
        clean_zip_files(non_data_zip_files)
    
    # Get data zip files
    data_zip_files = list(input_directory.glob(data_zip_pattern))
    if not data_zip_files:
        print("❌ No data zip files found after cleaning.")
        sys.exit(0)
    
    data_zip_files.sort(key=lambda x: x.name)
    print(f"\n📦 Found {len(data_zip_files)} data zip files to process")
    
    # Connect to Snowflake
    conn = get_snowflake_connection()
    
    try:
        # Setup stage
        setup_snowflake_stage(conn)
        
        # Load schema
        table_schema = load_table_schema()
        
        # Create tables
        table_headers = create_snowflake_tables(conn, data_zip_files, table_schema)
        
        if not table_headers:
            print("❌ No tables created. Exiting.")
            return
        
        print(f"\n✅ Created {len(table_headers)} tables")
        
        # Load data
        load_start = time.time()
        load_data_to_snowflake(conn, data_zip_files, table_headers)
        load_time = time.time() - load_start
        
        # Deduplicate
        if len(data_zip_files) >= 1:
            dedup_start = time.time()
            deduplicate_snowflake_tables(conn, table_headers)
            dedup_time = time.time() - dedup_start
        else:
            dedup_time = 0
        
        # Summary
        total_time = time.time() - overall_start
        
        print("\n" + "="*80)
        print("📊 EXECUTION SUMMARY")
        print("="*80)
        print(f"⏱️  Data Loading Time: {load_time:.2f} seconds")
        print(f"⏱️  Deduplication Time: {dedup_time:.2f} seconds")
        print(f"⏱️  Total Execution Time: {total_time:.2f} seconds")
        print(f"📦 Processed {len(data_zip_files)} zip files")
        print(f"📊 Created/Updated {len(table_headers)} tables")
        print("✅ Process completed successfully!")
        print("="*80)
        
    except Exception as e:
        print(f"\n❌ Fatal error: {str(e)}")
        import traceback
        print(traceback.format_exc())
        raise
    finally:
        if conn:
            conn.close()
            print("\n🔌 Snowflake connection closed")


if __name__ == "__main__":
    main()