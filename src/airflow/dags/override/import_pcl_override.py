import json
from typing import Any, Dict, List

from airflow.models import Variable
from airflow.models.dag import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from cosmos import DbtTestLocalOperator
from include.constants import dbt_executable, dbt_root_path
from include.profiles import profile_config
from pendulum import today
from rhetorik.operators.default_dbt_macro_operator import DbtMacroOperator
from rhetorik.operators.ms_teams_webhook_operator import on_failure, on_success

DAG_ID = "import_pcl_override"

# Load configuration from Airflow Variables
pcl_config = Variable.get("pcl_import_config", deserialize_json=True, default_var={})

# Configuration with fallbacks
TABLE_NAME = pcl_config.get("table_name", "PCL_MRRT_OVERRIDE")
SNOWFLAKE_SCHEMA = pcl_config.get("snowflake_schema", "WH_MICROSERVICES")
SNOWFLAKE_DATABASE = pcl_config.get("snowflake_database", "RHETORIKDB_DEV")
SNOWFLAKE_CONN_ID = pcl_config.get("snowflake_conn_id", "snowflake_data_transformer")
PROFILE_ASSEMBLED = pcl_config.get(
    "profile_assembled", "rhetorikdb_dev.leadneuron.ln_profile__assembled_partner"
)

# DAG arguments
default_args = {
    "owner": "data-team",
    "provide_context": True,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 0,
    "on_success_callback": on_success,
    "on_failure_callback": on_failure,
}


def generate_input_id(input_data: Dict) -> str:
    """
    Generate a consistent hash ID for the input data to use as unique key.
    This matches the INPUT_ID field in the PCL table.
    """
    import hashlib

    # Sort keys to ensure consistent hashing regardless of input order
    normalized_json = json.dumps(input_data, sort_keys=True, separators=(",", ":"))
    return hashlib.md5(normalized_json.encode("utf-8")).hexdigest()


def process_csv_data(**context) -> Dict[str, Any]:
    """
    Process CSV data from JSON configuration.
    Expected JSON format: {"csv_data": "csv content with \\n for newlines"}
    Expected CSV columns:
    - company_domain (optional)
    - company_linkedin_url (optional)
    - company_name (optional)
    - company_rep_id (optional)
    - logs (optional, JSON string)

    Note: input_id will be auto-generated from input data
    """
    import io

    import pandas as pd

    try:
        # Get CSV data from DAG run configuration
        dag_run = context.get("dag_run")
        if not dag_run or not dag_run.conf:
            raise ValueError("No DAG run configuration provided")

        # Parse JSON input to get CSV data
        raw_input = dag_run.conf.get("csv_data")
        if not raw_input:
            raise ValueError(
                "No CSV data provided in DAG run configuration parameter 'csv_data'"
            )

        # Parse the JSON to extract csv_data field
        try:
            parsed_input = json.loads(raw_input)
            if isinstance(parsed_input, dict) and "csv_data" in parsed_input:
                csv_data_str = parsed_input["csv_data"]
                print("Successfully parsed JSON configuration")
            else:
                raise ValueError(
                    'Invalid JSON format. Expected: {"csv_data": "your csv data"}'
                )
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON format: {str(e)}")

        # Handle escaped newlines
        csv_data_str = csv_data_str.replace("\\n", "\n")

        print(f"CSV data extracted: {len(csv_data_str)} characters")
        print(f"First 200 chars of CSV: {repr(csv_data_str[:200])}")

        # Use Python's csv module for better handling of quoted JSON fields
        import csv

        csv_buffer = io.StringIO(csv_data_str)
        csv_reader = csv.DictReader(csv_buffer)

        # Convert to list of dictionaries
        rows = list(csv_reader)
        print(f"Parsed {len(rows)} rows")
        print(
            f"Columns: {list(csv_reader.fieldnames) if csv_reader.fieldnames else []}"
        )

        # Basic validation - expected columns
        expected_columns = [
            "company_domain",
            "company_linkedin_url",
            "company_name",
            "company_rep_id",
            "logs",
        ]

        # Process each row
        processed_records = []
        records_processed = 0

        for i, row in enumerate(rows):
            # Debug: print the raw row data
            print(f"Row {i} raw data: {row}")

            # Build input object from company data
            input_data = {}
            if row.get("company_domain") and row["company_domain"].strip():
                input_data["company_domain"] = (
                    str(row["company_domain"]).lower().strip()
                )
            if row.get("company_linkedin_url") and row["company_linkedin_url"].strip():
                input_data["company_linkedin_url"] = str(
                    row["company_linkedin_url"]
                ).strip()
            if row.get("company_name") and row["company_name"].strip():
                input_data["company_name"] = str(row["company_name"]).lower().strip()

            # Build output object
            output_data = {}
            if row.get("company_rep_id") and row["company_rep_id"].strip():
                output_data["company_rep_id"] = str(row["company_rep_id"]).strip()

            # Build logs object
            logs_data = {}
            if row.get("logs") and row["logs"].strip():
                try:
                    # Try to parse logs as JSON
                    logs_str = str(row["logs"]).strip()
                    if logs_str and logs_str not in ["", "nan", "None"]:
                        logs_data = json.loads(logs_str)
                except json.JSONDecodeError as e:
                    print(
                        f"Warning: Could not parse logs as JSON for row {i}: {logs_str}. Using as string. Error: {e}"
                    )
                    logs_data = {"raw_logs": logs_str}

            # Validate that we have at least some input data
            if not input_data:
                print(f"Warning: Row {i} has no input data, skipping")
                continue

            # Always generate input_id from input data
            input_id = generate_input_id(input_data)
            records_processed += 1
            print(f"Row {i}: Generated INPUT_ID '{input_id}' from input data")

            processed_record = {
                "input": input_data,
                "output": output_data,
                "logs": logs_data,
                "input_id": input_id,
            }

            processed_records.append(processed_record)

        record_count = len(processed_records)

        if record_count == 0:
            raise ValueError("No valid records found in CSV data")

        # Store processed data in XCom for next task
        context["task_instance"].xcom_push(
            key="processed_data", value=processed_records
        )
        context["task_instance"].xcom_push(key="record_count", value=record_count)

        print(f"Successfully processed {record_count} records from CSV")

        return {
            "status": "success",
            "record_count": record_count,
        }

    except pd.errors.ParserError as e:
        raise Exception(f"Invalid CSV format: {str(e)}")
    except Exception as e:
        raise Exception(f"Failed to process CSV data: {str(e)}")


def insert_data_to_raw_table(**context) -> Dict[str, Any]:
    """
    Insert the processed JSON data into Snowflake raw table.
    Since this is a raw table, we do simple inserts without duplicate checking.
    """
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    # Get processed data from previous task
    processed_data = context["task_instance"].xcom_pull(key="processed_data")
    record_count = context["task_instance"].xcom_pull(key="record_count")

    if not processed_data:
        raise Exception("No processed data found in XCom")

    snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

    try:
        return _insert_to_raw_table(snowflake_hook, processed_data)
    except Exception as e:
        raise Exception(f"Failed to insert data into Snowflake raw table: {str(e)}")


def _insert_to_raw_table(snowflake_hook, processed_data: List[Dict]) -> Dict[str, Any]:
    """Insert records into raw table - no duplicate checking needed for raw data"""

    records_inserted = 0

    for record in processed_data:
        # Escape single quotes in JSON strings for Snowflake
        input_json = json.dumps(record["input"]).replace("'", "''")
        output_json = json.dumps(record["output"]).replace("'", "''")
        logs_json = json.dumps(record["logs"]).replace("'", "''")

        # Use proper Snowflake syntax with SELECT and PARSE_JSON
        insert_sql = f"""
        INSERT INTO {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME} 
        (INPUT_ID, INPUT, OUTPUT, LOGS, ADDED_DT, LAST_PROCESSED_DT, FORCE_REPROCESS, WH_VERSION)
        SELECT 
            '{record['input_id']}',
            PARSE_JSON('{input_json}'),
            PARSE_JSON('{output_json}'),
            PARSE_JSON('{logs_json}'),
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP(),
            true,
            1
        """

        try:
            snowflake_hook.run(insert_sql)
            records_inserted += 1
            print(f"Inserted record with INPUT_ID: {record['input_id']}")
        except Exception as e:
            print(f"Failed to insert record with INPUT_ID {record['input_id']}: {e}")
            continue

    print(f"Successfully inserted {records_inserted} records into raw table")
    return {
        "status": "success",
        "records_inserted": records_inserted,
        "records_updated": 0,
    }


def _insert_only(snowflake_hook, processed_data: List[Dict]) -> Dict[str, Any]:
    """Insert new records only, skip duplicates based on INPUT_ID"""

    records_inserted = 0
    records_skipped = 0

    for record in processed_data:
        # Use INSERT with WHERE NOT EXISTS to prevent duplicates
        insert_sql = f"""
        INSERT INTO {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME} 
        (INPUT_ID, INPUT, OUTPUT, LOGS, ADDED_DT, LAST_PROCESSED_DT, FORCE_REPROCESS, WH_VERSION)
        SELECT 
            '{record['input_id']}',
            PARSE_JSON('{json.dumps(record['input'])}'),
            PARSE_JSON('{json.dumps(record['output'])}'),
            PARSE_JSON('{json.dumps(record['logs'])}'),
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP(),
            true,
            1 
        WHERE NOT EXISTS (
            SELECT 1 FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}
            WHERE INPUT_ID = '{record['input_id']}'
        )
        """

        try:
            result = snowflake_hook.run(insert_sql, return_last=True)

            # Check if the record was actually inserted
            check_sql = f"""
            SELECT COUNT(*) FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}
            WHERE INPUT_ID = '{record['input_id']}' AND ADDED_DT::date = CURRENT_DATE
            """

            count_result = snowflake_hook.get_first(check_sql)
            if count_result and count_result[0] > 0:
                records_inserted += 1
                print(f"Inserted new record with INPUT_ID: {record['input_id']}")
            else:
                records_skipped += 1
                print(f"Skipped duplicate INPUT_ID: {record['input_id']}")

        except Exception as e:
            print(f"Failed to insert record with INPUT_ID {record['input_id']}: {e}")
            records_skipped += 1
            continue

    print(
        f"Successfully processed {records_inserted + records_skipped} records ({records_inserted} inserted, {records_skipped} skipped duplicates)"
    )
    return {
        "status": "success",
        "records_inserted": records_inserted,
        "records_updated": 0,
        "records_skipped": records_skipped,
    }


def _update_only(snowflake_hook, processed_data: List[Dict]) -> Dict[str, Any]:
    """Update existing records only"""
    records_updated = 0
    for record in processed_data:
        # Use dollar-quoted strings for JSON consistency
        update_sql = f"""
        UPDATE {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}
        SET 
            OUTPUT = PARSE_JSON('{json.dumps(record['output'])}'),
            LOGS = PARSE_JSON('{json.dumps(record['logs'])}'),
            LAST_PROCESSED_DT = CURRENT_TIMESTAMP(),
            FORCE_REPROCESS = true,
            WH_VERSION = WH_VERSION + 1
        WHERE INPUT_ID = '{record['input_id']}'
        """

        snowflake_hook.run(update_sql)
        records_updated += 1

    print(f"Successfully updated {records_updated} records")
    return {
        "status": "success",
        "records_inserted": 0,
        "records_updated": records_updated,
    }


def _full_upsert(snowflake_hook, processed_data: List[Dict], context) -> Dict[str, Any]:
    """Full upsert using MERGE statement to prevent duplicates"""

    records_updated = 0
    records_inserted = 0

    for record in processed_data:
        # Use MERGE statement to handle duplicates properly
        # This will update if INPUT_ID exists, insert if it doesn't
        merge_sql = f"""
        MERGE INTO {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME} AS target
        USING (
            SELECT 
                '{record['input_id']}' AS input_id,
                PARSE_JSON('{json.dumps(record['input'])}') AS input,
                PARSE_JSON('{json.dumps(record['output'])}') AS output,
                PARSE_JSON('{json.dumps(record['logs'])}') AS logs
        ) AS source
        ON target.INPUT_ID = source.input_id
        WHEN MATCHED THEN
            UPDATE SET 
                OUTPUT = source.output,
                LOGS = source.logs,
                LAST_PROCESSED_DT = CURRENT_TIMESTAMP(),
                FORCE_REPROCESS = true,
                WH_VERSION = target.WH_VERSION + 1
        WHEN NOT MATCHED THEN
            INSERT (INPUT_ID, INPUT, OUTPUT, LOGS, ADDED_DT, LAST_PROCESSED_DT, FORCE_REPROCESS, WH_VERSION)
            VALUES (source.input_id, source.input, source.output, source.logs, 
                   CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), true, 1)
        """

        try:
            result = snowflake_hook.run(merge_sql, return_last=True)

            # Check if it was an insert or update by querying the table
            # (Snowflake MERGE doesn't return affected rows info directly)
            check_sql = f"""
            SELECT 
                CASE 
                    WHEN ADDED_DT::date = CURRENT_DATE THEN 'inserted'
                    ELSE 'updated'
                END as operation_result
            FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}
            WHERE INPUT_ID = '{record['input_id']}'
            """

            operation_result = snowflake_hook.get_first(check_sql)
            if operation_result and operation_result[0] == "inserted":
                records_inserted += 1
                print(f"Inserted new record with INPUT_ID: {record['input_id']}")
            else:
                records_updated += 1
                print(f"Updated existing record with INPUT_ID: {record['input_id']}")

        except Exception as e:
            print(f"Failed to upsert record with INPUT_ID {record['input_id']}: {e}")
            # Continue with other records
            continue

    print(
        f"Successfully processed {records_updated + records_inserted} records ({records_inserted} inserted, {records_updated} updated)"
    )

    return {
        "status": "success",
        "records_inserted": records_inserted,
        "records_updated": records_updated,
        "operation": "upsert",
    }


with DAG(
    dag_id=DAG_ID,
    schedule=None,  # Manual trigger only
    start_date=today("UTC").add(days=-2),
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    tags=["rhetorik", "csv-import", "pcl", "override"],
    description="Import CSV data with JSON columns into Snowflake PCL table",
    params={
        "csv_data": Param(
            default='{"csv_data": "company_domain,company_linkedin_url,company_name,company_rep_id,logs\\nmicrosoft.com,https://www.linkedin.com/company/microsoft,Microsoft Corporation,comp-microsoft-001,\\"{\\"previous_matches\\": [], \\"processing_time\\": \\"2025-01-15T14:30:00Z\\", \\"confidence_score\\": 0.95}\\"\\napple.com,https://www.linkedin.com/company/apple,Apple Inc,comp-apple-003,\\"{\\"previous_matches\\": [{\\"company_rep_id\\": \\"old-apple-id\\", \\"last_match_date\\": \\"2024-12-01T10:00:00Z\\"}], \\"processing_time\\": \\"2025-01-15T14:32:00Z\\", \\"confidence_score\\": 0.92}\\""}',
            type="string",
            description="JSON object with csv_data field containing CSV with columns: company_domain, company_linkedin_url, company_name, company_rep_id, logs (JSON). input_id will be auto-generated.",
            format="textarea",
        ),
        "added_dt_filter": Param(
            default=None,
            type=["null", "string"],
            description="Date filter for PIT population in YYYY-MM-DD format. Defaults to DAG execution date if not provided.",
        ),
    },
) as dag:

    # Process CSV data
    process_csv_task = PythonOperator(
        task_id="process_csv_data",
        python_callable=process_csv_data,
        provide_context=True,
    )

    # Insert data into Snowflake raw table
    insert_data_task = PythonOperator(
        task_id="insert_data_to_raw_table",
        python_callable=insert_data_to_raw_table,
        provide_context=True,
    )

    # Run DBT operation to merge raw data into final table
    dbt_merge_task = DbtMacroOperator(
        task_id="dbt_merge_pcl_override",
        macro_name="merge_pcl_mrrt_override",
    )

    # Run DBT tests on the PCL_MRRT source table to validate data quality
    validate_import = DbtTestLocalOperator(
        task_id="validate_import",
        dbt_executable_path=str(dbt_executable),
        project_dir=str(dbt_root_path),
        profile_config=profile_config,
        select="source:wh_microservices.PCL_MRRT",
    )

    # Populate PIT with PCL filter using user-provided date or DAG run date
    populate_pit_task = DbtMacroOperator(
        task_id="populate_pit_with_pcl_filter",
        macro_name="populate_pit_with_pcl_filter",
        args={
            "profile_assembled": PROFILE_ASSEMBLED,
            "added_dt_filter": "{{ params.added_dt_filter if params.added_dt_filter is not none else ds }}",  # User param or DAG execution date
        },
    )

    # Task dependencies
    (
        process_csv_task
        >> insert_data_task
        >> dbt_merge_task
        >> validate_import
        >> populate_pit_task
    )
