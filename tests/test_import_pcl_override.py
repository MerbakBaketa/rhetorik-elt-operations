import json
import os
# Import the functions we want to test
import sys
from unittest.mock import MagicMock

import pytest
from airflow.models import Variable

# Add paths for Airflow DAG modules (append, not insert, to preserve venv priority)
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src', 'airflow'))
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src', 'airflow', 'dags'))

from override.import_pcl_override import (
    generate_input_id,
    process_csv_data,
    _insert_only,
    _update_only,
    _full_upsert,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA,
    TABLE_NAME
)


class TestImportPclOverride:
    """Test cases for the PCL CSV import DAG"""

    def test_generate_input_id_consistency(self):
        """Test that generate_input_id produces consistent results"""
        input_data1 = {
            'company_domain': 'microsoft.com',
            'company_linkedin_url': 'https://www.linkedin.com/company/microsoft',
            'company_name': 'microsoft corporation'
        }
        
        input_data2 = {
            'company_name': 'microsoft corporation',
            'company_domain': 'microsoft.com',
            'company_linkedin_url': 'https://www.linkedin.com/company/microsoft'
        }
        
        # Same data in different order should produce same hash
        id1 = generate_input_id(input_data1)
        id2 = generate_input_id(input_data2)
        
        assert id1 == id2
        assert len(id1) == 32  # MD5 hash length
        assert id1 == '70348b09746b4568160ebe3a3d0b11da'  # Expected hash for this input

    def test_generate_input_id_different_data(self):
        """Test that different input data produces different hashes"""
        input_data1 = {'company_domain': 'microsoft.com'}
        input_data2 = {'company_domain': 'google.com'}
        
        id1 = generate_input_id(input_data1)
        id2 = generate_input_id(input_data2)
        
        assert id1 != id2

    def test_process_csv_data_basic(self):
        """Test basic CSV processing functionality"""
        # Mock CSV data with input_id column
        test_csv = """input_id,company_domain,company_linkedin_url,company_name,company_rep_id,logs
,microsoft.com,https://www.linkedin.com/company/microsoft,Microsoft Corporation,comp-irwe-123,"{""previous_matches"":[]}"
70348b09746b4568160ebe3a3d0b11da,google.com,https://www.linkedin.com/company/google,Google LLC,comp-abcd-456,
,apple.com,,Apple Inc,comp-wxyz-789,"{""test"":""value""}"
"""
        
        # Wrap CSV in JSON format as expected by new implementation
        test_json = json.dumps({"csv_data": test_csv})
        
        # Mock context with DAG run configuration
        mock_dag_run = MagicMock()
        mock_dag_run.conf = {'csv_data': test_json}
        mock_context = {
            'dag_run': mock_dag_run,
            'task_instance': MagicMock()
        }
        
        # Call the function
        result = process_csv_data(**mock_context)
        
        # Verify results
        assert result['status'] == 'success'
        assert result['record_count'] == 3
        
        # Verify XCom pushes were called
        mock_context['task_instance'].xcom_push.assert_any_call(
            key='record_count', value=3
        )
        
        # Get the processed data from the XCom push call
        processed_data_call = [
            call for call in mock_context['task_instance'].xcom_push.call_args_list
            if call[1]['key'] == 'processed_data'
        ][0]
        processed_data = processed_data_call[1]['value']
        
        assert len(processed_data) == 3
        
        # Check first record structure (microsoft record)
        first_record = processed_data[0]
        assert 'input' in first_record
        assert 'output' in first_record
        assert 'logs' in first_record
        assert 'input_id' in first_record
        
        # Verify input data
        assert first_record['input']['company_domain'] == 'microsoft.com'
        assert first_record['input']['company_linkedin_url'] == 'https://www.linkedin.com/company/microsoft'
        assert first_record['input']['company_name'] == 'microsoft corporation'
        
        # Verify output data
        assert first_record['output']['company_rep_id'] == 'comp-irwe-123'
        
        # Verify logs data (should be parsed as JSON)
        assert first_record['logs']['previous_matches'] == []
        
        # Verify input_id is generated
        assert len(first_record['input_id']) == 32  # MD5 hash length
        
        # Check that all records have input_ids generated from input data
        for record in processed_data:
            assert len(record['input_id']) == 32  # All should have MD5 hashes

    def test_process_csv_data_missing_columns(self):
        """Test CSV processing with missing columns"""
        # CSV with only some columns
        test_csv = """company_domain,company_name
microsoft.com,Microsoft Corporation
google.com,Google LLC"""
        
        # Wrap CSV in JSON format
        test_json = json.dumps({"csv_data": test_csv})
        
        # Mock context with DAG run configuration
        mock_dag_run = MagicMock()
        mock_dag_run.conf = {'csv_data': test_json}
        mock_context = {
            'dag_run': mock_dag_run,
            'task_instance': MagicMock()
        }
        
        # Call the function
        result = process_csv_data(**mock_context)
        
        # Verify results
        assert result['status'] == 'success'
        assert result['record_count'] == 2
        
        # Get processed data
        processed_data_call = [
            call for call in mock_context['task_instance'].xcom_push.call_args_list
            if call[1]['key'] == 'processed_data'
        ][0]
        processed_data = processed_data_call[1]['value']
        
        # Check that missing fields are handled properly
        first_record = processed_data[0]
        assert 'company_domain' in first_record['input']
        assert 'company_name' in first_record['input']
        assert 'company_linkedin_url' not in first_record['input']
        assert first_record['output'] == {}  # No company_rep_id provided
        assert first_record['logs'] == {}   # No logs provided

    def test_process_csv_data_invalid_json_logs(self):
        """Test CSV processing with invalid JSON in logs column"""
        test_csv = """company_domain,company_name,logs
microsoft.com,Microsoft Corporation,invalid_json_here
google.com,Google LLC,"{""valid"":""json""}"
"""
        
        # Wrap CSV in JSON format
        test_json = json.dumps({"csv_data": test_csv})
        
        # Mock context with DAG run configuration
        mock_dag_run = MagicMock()
        mock_dag_run.conf = {'csv_data': test_json}
        mock_context = {
            'dag_run': mock_dag_run,
            'task_instance': MagicMock()
        }
        
        # Call the function
        result = process_csv_data(**mock_context)
        
        # Should still succeed, but invalid JSON should be stored as raw string
        assert result['status'] == 'success'
        assert result['record_count'] == 2
        
        # Get processed data
        processed_data_call = [
            call for call in mock_context['task_instance'].xcom_push.call_args_list
            if call[1]['key'] == 'processed_data'
        ][0]
        processed_data = processed_data_call[1]['value']
        
        # First record should have invalid JSON stored as raw_logs
        first_record = processed_data[0]
        assert first_record['logs']['raw_logs'] == 'invalid_json_here'
        
        # Second record should have valid JSON parsed
        second_record = processed_data[1]
        assert second_record['logs']['valid'] == 'json'

    def test_process_csv_data_from_dag_config(self):
        """Test CSV processing from DAG run configuration"""
        test_csv = """company_domain,company_name
example.com,Example Corp"""
        
        # Wrap CSV in JSON format
        test_json = json.dumps({"csv_data": test_csv})
        
        # Mock context with DAG config
        mock_dag_run = MagicMock()
        mock_dag_run.conf = {'csv_data': test_json}
        mock_context = {
            'dag_run': mock_dag_run,
            'task_instance': MagicMock()
        }
        
        # Call the function
        result = process_csv_data(**mock_context)
        
        # Verify it worked
        assert result['status'] == 'success'
        assert result['record_count'] == 1

    def test_process_csv_data_no_valid_records(self):
        """Test CSV processing when no valid records are found"""
        # CSV with headers but no input data
        test_csv = """company_domain,company_name
,
,"""
        
        # Wrap CSV in JSON format
        test_json = json.dumps({"csv_data": test_csv})
        
        # Mock context with DAG run configuration
        mock_dag_run = MagicMock()
        mock_dag_run.conf = {'csv_data': test_json}
        mock_context = {
            'dag_run': mock_dag_run,
            'task_instance': MagicMock()
        }
        
        # Should raise exception for no valid records
        with pytest.raises(Exception) as exc_info:
            process_csv_data(**mock_context)
        
        assert "No valid records found in CSV data" in str(exc_info.value)

    def test_process_csv_data_no_input_provided(self):
        """Test CSV processing when no input is provided"""
        # Mock context without DAG config
        mock_context = {
            'dag_run': None,
            'task_instance': MagicMock()
        }
        
        # Should raise exception for no input
        with pytest.raises(Exception) as exc_info:
            process_csv_data(**mock_context)
        
        assert "No DAG run configuration provided" in str(exc_info.value)

    def test_process_csv_data_input_id_logic(self):
        """Test that all records get input_id generated from input data"""
        test_csv = """input_id,company_domain,company_name,company_rep_id
abc123,microsoft.com,Microsoft Corporation,comp-1
,google.com,Google LLC,comp-2
xyz789,apple.com,Apple Inc,comp-3
 ,facebook.com,Facebook Inc,comp-4"""
        
        # Wrap CSV in JSON format
        test_json = json.dumps({"csv_data": test_csv})
        
        # Mock context with DAG run configuration
        mock_dag_run = MagicMock()
        mock_dag_run.conf = {'csv_data': test_json}
        mock_context = {
            'dag_run': mock_dag_run,
            'task_instance': MagicMock()
        }
        
        result = process_csv_data(**mock_context)
        
        # Should have 4 records with all input_ids generated from input data
        assert result['status'] == 'success'
        assert result['record_count'] == 4
        
        # Get processed data
        processed_data_call = [
            call for call in mock_context['task_instance'].xcom_push.call_args_list
            if call[1]['key'] == 'processed_data'
        ][0]
        processed_data = processed_data_call[1]['value']
        
        # All records should have input_ids generated from their input data (not using CSV input_id column)
        for i, record in enumerate(processed_data):
            assert len(record['input_id']) == 32  # All should be MD5 hashes
            assert 'input' in record
            assert 'output' in record
            assert 'logs' in record
            
            # Verify that input_id is generated from input data, not from CSV column
            expected_input_id = generate_input_id(record['input'])
            assert record['input_id'] == expected_input_id

    def test_insert_only_sql_generation(self):
        """Test that _insert_only generates correct SQL with WHERE NOT EXISTS to prevent duplicates"""
        # Sample test data
        test_data = [
            {
                'input_id': 'test123',
                'input': {'company_domain': 'test.com', 'company_name': 'test corp'},
                'output': {'company_rep_id': 'comp-001'},
                'logs': {'processing_time': '2025-01-15T14:30:00Z', 'confidence': 0.95}
            }
        ]
        
        # Mock Snowflake hook to capture SQL
        mock_hook = MagicMock()
        # Mock the get_first method to return a count of 1 (record was inserted)
        mock_hook.get_first.return_value = [1]
        
        # Call the function
        result = _insert_only(mock_hook, test_data)
        
        # Verify the hook.run was called with correct SQL
        assert mock_hook.run.called
        sql_call = mock_hook.run.call_args[0][0]  # First positional argument is the SQL
        
        # Verify SQL structure includes WHERE NOT EXISTS
        assert "INSERT INTO" in sql_call
        assert f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}" in sql_call
        assert "'test123'" in sql_call  # Direct string interpolation for input_id
        assert "PARSE_JSON('" in sql_call  # Single-quoted strings for JSON
        assert "')" in sql_call
        assert 'CURRENT_TIMESTAMP()' in sql_call
        assert "WHERE NOT EXISTS" in sql_call  # Duplicate prevention

        # Verify specific JSON content is properly embedded
        assert '{"company_domain": "test.com", "company_name": "test corp"}' in sql_call
        assert '{"company_rep_id": "comp-001"}' in sql_call
        assert '{"processing_time": "2025-01-15T14:30:00Z", "confidence": 0.95}' in sql_call

        # Verify return value
        assert result['status'] == 'success'
        assert result['records_inserted'] == 1
        assert result['records_updated'] == 0
        assert result['records_skipped'] == 0

    def test_update_only_sql_generation(self):
        """Test that _update_only generates correct SQL with dollar-quoted strings"""
        # Sample test data
        test_data = [
            {
                'input_id': 'existing123',
                'input': {'company_domain': 'existing.com'},
                'output': {'company_rep_id': 'updated-comp-001'},
                'logs': {'last_updated': '2025-01-15T15:00:00Z'}
            }
        ]

        # Mock Snowflake hook to capture SQL
        mock_hook = MagicMock()

        # Call the function
        result = _update_only(mock_hook, test_data)

        # Verify the hook.run was called with correct SQL
        assert mock_hook.run.called
        sql_call = mock_hook.run.call_args[0][0]  # First positional argument is the SQL

        # Verify SQL structure
        assert "UPDATE" in sql_call
        assert f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}" in sql_call
        assert "SET" in sql_call
        assert "OUTPUT = PARSE_JSON('" in sql_call
        assert "LOGS = PARSE_JSON('" in sql_call
        assert "WHERE INPUT_ID = 'existing123'" in sql_call
        assert "LAST_PROCESSED_DT = CURRENT_TIMESTAMP()" in sql_call
        assert "WH_VERSION = WH_VERSION + 1" in sql_call

        # Verify specific JSON content is properly embedded
        assert '{"company_rep_id": "updated-comp-001"}' in sql_call
        assert '{"last_updated": "2025-01-15T15:00:00Z"}' in sql_call

        # Verify return value
        assert result['status'] == 'success'
        assert result['records_inserted'] == 0
        assert result['records_updated'] == 1

    def test_full_upsert_sql_generation(self):
        """Test that _full_upsert generates correct MERGE SQL to prevent duplicates"""
        # Sample test data with both insert and update operations
        test_data = [
            {
                'input_id': 'new123',
                'input': {'company_domain': 'new.com'},
                'output': {'company_rep_id': 'new-comp-001'},
                'logs': {'created': '2025-01-15T14:30:00Z'},
                'operation_type': 'insert'
            },
            {
                'input_id': 'existing456',
                'input': {'company_domain': 'existing.com'},
                'output': {'company_rep_id': 'updated-comp-002'},
                'logs': {'updated': '2025-01-15T15:00:00Z'},
                'operation_type': 'update'
            }
        ]

        # Mock Snowflake hook to capture SQL calls
        mock_hook = MagicMock()
        # Mock get_first to return 'updated' for both records
        mock_hook.get_first.return_value = ['updated']
        mock_context = {}

        # Call the function
        result = _full_upsert(mock_hook, test_data, mock_context)

        # Verify hook.run was called twice (once for each record)
        assert mock_hook.run.call_count == 2

        # Get both SQL calls
        sql_calls = [call[0][0] for call in mock_hook.run.call_args_list]

        # Both calls should be MERGE statements (new implementation)
        for sql_call in sql_calls:
            assert "MERGE INTO" in sql_call
            assert f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{TABLE_NAME}" in sql_call
            assert "WHEN MATCHED THEN" in sql_call
            assert "WHEN NOT MATCHED THEN" in sql_call
            assert "INSERT (" in sql_call
            assert "UPDATE SET" in sql_call

        # First MERGE should contain the new123 data
        first_merge = sql_calls[0]
        assert "'new123'" in first_merge
        assert '\'{"company_domain": "new.com"}\'' in first_merge
        assert '\'{"company_rep_id": "new-comp-001"}\'' in first_merge
        assert '\'{"created": "2025-01-15T14:30:00Z"}\'' in first_merge

        # Second MERGE should contain the existing456 data
        second_merge = sql_calls[1]
        assert "'existing456'" in second_merge
        assert '\'{"company_domain": "existing.com"}\'' in second_merge
        assert '\'{"company_rep_id": "updated-comp-002"}\'' in second_merge
        assert '\'{"updated": "2025-01-15T15:00:00Z"}\'' in second_merge
        
        # Verify return value (both should be counted as updates due to our mock)
        assert result['status'] == 'success'
        assert result['records_inserted'] == 0
        assert result['records_updated'] == 2
        assert result['operation'] == 'upsert'

    def test_sql_generation_with_complex_json(self):
        """Test SQL generation with complex JSON data including nested objects and special characters"""
        test_data = [
            {
                'input_id': 'complex123',
                'input': {
                    'company_domain': 'complex.com',
                    'company_name': 'complex "quoted" & special chars',
                    'metadata': {'source': 'api', 'version': 1.2}
                },
                'output': {
                    'company_rep_id': 'comp-complex-001',
                    'processing_info': {
                        'status': 'processed',
                        'warnings': ['missing field', 'low confidence']
                    }
                },
                'logs': {
                    'timestamps': ['2025-01-15T14:30:00Z', '2025-01-15T14:31:00Z'],
                    'errors': [],
                    'debug_info': 'processing completed successfully'
                }
            }
        ]
        
        # Mock Snowflake hook
        mock_hook = MagicMock()
        
        # Test with _insert_only
        result = _insert_only(mock_hook, test_data)
        
        # Verify the SQL was generated and contains complex JSON properly escaped
        assert mock_hook.run.called
        sql_call = mock_hook.run.call_args[0][0]
        
        # Verify that complex JSON structures are properly handled
        assert "PARSE_JSON('" in sql_call
        assert '"metadata": {"source": "api", "version": 1.2}' in sql_call
        assert '"warnings": ["missing field", "low confidence"]' in sql_call
        assert '"timestamps": ["2025-01-15T14:30:00Z", "2025-01-15T14:31:00Z"]' in sql_call
        
        # Verify no SQL injection issues with special characters (JSON escapes quotes)
        assert 'complex \\"quoted\\" & special chars' in sql_call
        assert "processing completed successfully" in sql_call
        
        assert result['status'] == 'success'