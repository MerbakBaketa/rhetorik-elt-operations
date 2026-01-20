#!/usr/bin/env python3
"""
CSV to JSON Converter for PCL Override DAG

This script converts a CSV file into the JSON format expected by the import_pcl_override DAG.
The output JSON will have the format: {"csv_data": "csv content with \\n for newlines"}

Usage:
    python csv_to_json_converter.py input.csv output.json
    python csv_to_json_converter.py input.csv  # outputs to stdout

Expected CSV columns:
- input_id (optional) - MD5 hash of input JSON, if empty will be generated
- company_domain (optional)
- company_linkedin_url (optional)  
- company_name (optional)
- company_rep_id (optional)
- logs (optional, JSON string)
"""

import argparse
import csv
import json
import sys
from pathlib import Path


def convert_csv_to_json(csv_file_path, output_file_path=None):
    """
    Convert CSV file to JSON format expected by PCL override DAG.

    Args:
        csv_file_path (str): Path to input CSV file
        output_file_path (str, optional): Path to output JSON file. If None, prints to stdout.
    """
    try:
        # Read and validate CSV using DictReader
        with open(csv_file_path, "r", encoding="utf-8") as csv_file:
            # First, read raw content for JSON wrapper
            csv_file.seek(0)
            csv_content = csv_file.read()
            
            # Validate CSV has content
            if not csv_content.strip():
                raise ValueError("CSV file is empty")
            
            # Now parse with DictReader for validation
            csv_file.seek(0)
            csv_reader = csv.DictReader(csv_file)
            
            # Get column info
            if not csv_reader.fieldnames:
                raise ValueError("CSV file has no headers")
            
            actual_columns = set(csv_reader.fieldnames)
            
            # Validate expected columns are present
            expected_columns = {
                "input_id",
                "company_domain", 
                "company_linkedin_url",
                "company_name",
                "company_rep_id",
                "logs",
            }
            
            # Check if we have at least some expected columns
            if not actual_columns.intersection(expected_columns):
                print(
                    f"Warning: No expected columns found. Expected: {sorted(expected_columns)}, Found: {sorted(actual_columns)}"
                )
            
            # Count rows and validate data
            rows = list(csv_reader)
            if len(rows) == 0:
                raise ValueError("CSV file has no data rows")
                
            # Basic data validation
            rows_with_company_data = 0
            for row in rows:
                if any(row.get(field, "").strip() for field in ["company_domain", "company_name", "company_linkedin_url"]):
                    rows_with_company_data += 1
                    
            if rows_with_company_data == 0:
                print("Warning: No rows contain company data (domain, name, or LinkedIn URL)")
            
            print(f"✅ Validated CSV: {len(rows)} data rows, {len(actual_columns)} columns")
            print(f"   Columns: {', '.join(sorted(actual_columns))}")
            print(f"   Rows with company data: {rows_with_company_data}/{len(rows)}")

        # Create JSON wrapper
        json_wrapper = {"csv_data": csv_content}

        # Convert to JSON string with proper formatting
        json_string = json.dumps(json_wrapper, ensure_ascii=False, indent=2)

        # Output result
        if output_file_path:
            with open(output_file_path, "w", encoding="utf-8") as output_file:
                output_file.write(json_string)
            print(f"✅ Successfully converted {csv_file_path} -> {output_file_path}")

            # Show preview of what was created
            print(f"\nPreview of converted JSON (first 200 chars):")
            print(json_string[:200] + "..." if len(json_string) > 200 else json_string)

        else:
            print(json_string)

    except FileNotFoundError:
        print(f"❌ Error: CSV file '{csv_file_path}' not found")
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"❌ Error creating JSON: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)


def validate_csv_content(csv_content):
    """
    Validate CSV content and provide helpful feedback.

    Args:
        csv_content (str): Raw CSV content

    Returns:
        dict: Validation results with warnings and info
    """
    import io

    results = {"valid": True, "warnings": [], "info": {}}

    try:
        # Parse CSV to get basic info
        csv_buffer = io.StringIO(csv_content)
        csv_reader = csv.DictReader(csv_buffer)

        rows = list(csv_reader)

        results["info"]["total_rows"] = len(rows)
        results["info"]["columns"] = list(csv_reader.fieldnames or [])

        # Check for input_id patterns
        input_id_stats = {"provided": 0, "empty": 0}
        for row in rows:
            input_id = row.get("input_id", "").strip()
            if input_id:
                input_id_stats["provided"] += 1
            else:
                input_id_stats["empty"] += 1

        results["info"]["input_id_stats"] = input_id_stats

        # Generate warnings
        if input_id_stats["provided"] == 0:
            results["warnings"].append(
                "All records will be treated as inserts (no input_id provided)"
            )
        elif input_id_stats["empty"] == 0:
            results["warnings"].append(
                "All records will be treated as updates (all have input_id)"
            )
        else:
            results["warnings"].append(
                f"Mixed operations: {input_id_stats['provided']} updates, {input_id_stats['empty']} inserts"
            )

        # Check for required data
        required_fields = ["company_domain", "company_name", "company_linkedin_url"]
        rows_with_data = 0
        for row in rows:
            if any(row.get(field, "").strip() for field in required_fields):
                rows_with_data += 1

        if rows_with_data == 0:
            results["warnings"].append(
                "No rows have company data (domain, name, or LinkedIn URL)"
            )
            results["valid"] = False

    except Exception as e:
        results["warnings"].append(f"CSV parsing error: {e}")
        results["valid"] = False

    return results


def main():
    parser = argparse.ArgumentParser(
        description="Convert CSV file to JSON format for PCL override DAG",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    # Convert CSV to JSON file
    python csv_to_json_converter.py data.csv output.json
    
    # Convert CSV and output to stdout (for piping)
    python csv_to_json_converter.py data.csv
    
    # Validate CSV first
    python csv_to_json_converter.py data.csv --validate-only
        """,
    )

    parser.add_argument("csv_file", help="Input CSV file path")
    parser.add_argument(
        "json_file",
        nargs="?",
        help="Output JSON file path (optional, defaults to stdout)",
    )
    parser.add_argument(
        "--validate-only", action="store_true", help="Only validate CSV, don't convert"
    )

    args = parser.parse_args()

    # Check if input file exists
    csv_path = Path(args.csv_file)
    if not csv_path.exists():
        print(f"❌ Error: CSV file '{args.csv_file}' does not exist")
        sys.exit(1)

    # Validate first if requested
    if args.validate_only:
        with open(args.csv_file, "r", encoding="utf-8") as f:
            csv_raw_content = f.read()

        validation = validate_csv_content(csv_raw_content)

        print(f"📋 CSV Validation Results for: {args.csv_file}")
        print(f"   Rows: {validation['info'].get('total_rows', 0)}")
        print(f"   Columns: {', '.join(validation['info'].get('columns', []))}")

        if validation["info"].get("input_id_stats"):
            stats = validation["info"]["input_id_stats"]
            print(
                f"   Input ID stats: {stats['provided']} provided, {stats['empty']} empty"
            )

        if validation["warnings"]:
            print("\n⚠️  Warnings:")
            for warning in validation["warnings"]:
                print(f"   • {warning}")

        if validation["valid"]:
            print("\n✅ CSV is valid and ready for conversion")
        else:
            print("\n❌ CSV has issues that may prevent successful processing")
            sys.exit(1)

        return

    # Convert the file
    convert_csv_to_json(args.csv_file, args.json_file)


if __name__ == "__main__":
    main()
