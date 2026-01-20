#!/bin/bash

# Astronomer Airflow Startup Script
# Usage: ./start_airflow.sh [environment] [variables_file]

set -e  # Exit on any error

# Configuration
DEFAULT_ENV="dev"
DEFAULT_VARIABLES_FILE="src/airflow/variables.dev.json"
ASTRO_PROJECT_NAME="airflow-project"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Functions
print_info() {
    echo -e "${BLUE}ℹ️  $1${NC}"
}

print_success() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

print_header() {
    echo -e "${BLUE}"
    echo "=================================================="
    echo "🚀 Astronomer Airflow Startup Script"
    echo "=================================================="
    echo -e "${NC}"
}

# Helper function to get webserver container
get_webserver_container() {
    local webserver_container
    webserver_container=$(docker ps --format "{{.Names}}" | grep -E "(webserver|airflow.*webserver)" | head -n1)

    if [ -z "$webserver_container" ]; then
        webserver_container=$(docker ps --format "{{.Names}}" | grep airflow | head -n1)
    fi

    if [ -z "$webserver_container" ]; then
        print_error "Could not find Airflow container. Available containers:"
        docker ps --format "table {{.Names}}\t{{.Image}}"
        exit 1
    fi

    echo "$webserver_container"
}

check_prerequisites() {
    print_info "Checking prerequisites..."

    # Check if astro CLI is installed
    if ! command -v astro &> /dev/null; then
        print_error "Astronomer CLI not found. Please install it first:"
        echo "curl -sSL install.astronomer.io | sudo bash -s"
        exit 1
    fi

    # Determine the Astro project directory
    if [ -d "src/airflow" ]; then
        ASTRO_PROJECT_DIR="$(pwd)/src/airflow"
    elif [ -d "../src/airflow" ]; then
        ASTRO_PROJECT_DIR="$(cd ../src/airflow && pwd)"
    elif [ -d "../../src/airflow" ]; then
        ASTRO_PROJECT_DIR="$(cd ../../src/airflow && pwd)"  
    elif [ -d "dags" ]; then
        ASTRO_PROJECT_DIR="$(pwd)"
    else
        print_error "Astro project directory not found. Looking for src/airflow or dags directory."
        exit 1
    fi

    print_info "Using Astro project directory: $ASTRO_PROJECT_DIR"
    print_success "Prerequisites check passed"
}

import_connections() {
    local env_files=($@)

    print_info "Importing Airflow connections from environment files..."

    if [ ${#env_files[@]} -eq 0 ]; then
        print_warning "No environment files provided for connections, skipping"
        return 0
    fi

    # Wait for Airflow to be ready before importing connections
    wait_for_airflow

    local connection_count=0
    local webserver_container=$(get_webserver_container)
    print_info "Using container: $webserver_container"

    # Process each env file
    for env_file in "${env_files[@]}"; do
        if [ ! -f "$env_file" ]; then
            print_warning "Environment file not found, skipping: $env_file"
            continue
        fi

        print_info "Processing connections from: $env_file"

        # Extract connection variables (lines starting with AIRFLOW_CONN_)
        local connection_vars=$(grep "^AIRFLOW_CONN_" "$env_file" 2>/dev/null || true)


        if [ -z "$connection_vars" ]; then
            print_info "No connection variables found in $env_file"
            continue
        fi

        # Count number of connection variables
        local conn_count=$(echo "$connection_vars" | wc -l)
        print_info "Found $conn_count connection variables in $env_file"

        echo "DEBUG: Connection variables content:"
        echo "$connection_vars"
        echo "DEBUG: --- End of connection variables ---"


        # Process each connection variable
        while IFS= read -r line; do
            echo "DEBUG: Processing line: $line"  # Debug line

            if [[ $line =~ ^AIRFLOW_CONN_([^=]+)=(.+)$ ]]; then
                local conn_id="${BASH_REMATCH[1]}"
                local conn_uri="${BASH_REMATCH[2]}"
                echo "DEBUG: Found connection $conn_id with URI: $conn_uri"  # Debug line

                # Convert connection ID to lowercase
                conn_id=$(echo "$conn_id" | tr '[:upper:]' '[:lower:]')

                # Remove quotes if present
                conn_uri=$(echo "$conn_uri" | sed 's/^["'\'']//' | sed 's/["'\'']$//')

                # Check if this is a file reference (file://...)
                if [[ $conn_uri == file://* ]]; then
                    echo "DEBUG: Processing file connection: $conn_id"  # Debug line
                    local conn_file=${conn_uri#file://}
                    
                    # If the connection file path is relative, make it relative to the env file directory
                    if [[ ! "$conn_file" = /* ]]; then
                        local env_file_dir=$(dirname "$env_file")
                        conn_file="$env_file_dir/$conn_file"
                    fi
                    
                    print_info "Importing JSON connection from file: $conn_file"
                    print_info "Importing connection: $conn_id"
                    local json_content=$(cat "$conn_file" 2>/dev/null)

                    if [ -n "$json_content" ]; then
                        echo "DEBUG: Executing docker command..."
                        # Properly escape JSON content by writing to a temp file inside the container
                        local temp_json_file="/tmp/conn_${conn_id}.json"
                        if echo "$json_content" | docker exec -i "$webserver_container" tee "$temp_json_file" > /dev/null && \
                           docker exec "$webserver_container" bash -c "airflow connections add '$conn_id' --conn-json \"\$(cat $temp_json_file)\" && rm -f $temp_json_file" > /dev/null 2>&1; then
                            print_success "  Connection '$conn_id' imported successfully from JSON file"
                            ((connection_count++))
                            echo "DEBUG: Connection imported successfully"

                        else
                            print_warning "  Failed to import JSON connection '$conn_id' from $conn_file"
                            echo "DEBUG: Docker command failed"
                            # Clean up temp file if it exists
                            docker exec "$webserver_container" rm -f "$temp_json_file" > /dev/null 2>&1 || true
                        fi
                    else
                        print_warning "  Could not read JSON file: $conn_file"
                        echo "DEBUG: Empty JSON content"

                    fi
                    echo "DEBUG: Finished processing file connection: $conn_id"  # Debug line

                fi

            else
                # Skip lines that don't match the expected pattern
                echo "DEBUG: Skipping line that doesn't match AIRFLOW_CONN_ pattern: $line"
           fi
           echo "DEBUG: End of loop iteration"

        done <<< "$connection_vars"
    done

    if [ $connection_count -gt 0 ]; then
        print_success "Imported $connection_count connection(s)"
        # List connections
        print_info "Current Airflow connections:"
        docker exec -i "$webserver_container" bash -c "airflow connections list --output table" 2>/dev/null || print_warning "Could not list connections"
    else
        print_warning "No connections were imported"
    fi
}

wait_for_airflow() {
    local max_attempts=60
    local attempt=1

    print_info "Waiting for Airflow webserver to be ready..."

    # Get the webserver container
    local webserver_container=$(docker ps -q -f name=webserver 2>/dev/null | head -n 1)

    if [ -z "$webserver_container" ]; then
        print_error "Could not find webserver container"
        return 1
    fi

    while [ $attempt -le $max_attempts ]; do
        # Use docker exec to curl from inside the container (works in all environments)
        if docker exec "$webserver_container" curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/health 2>/dev/null | grep -q "200"; then
            print_success "Airflow webserver is ready!"
            return 0
        fi

        # Try from host (for local development with port forwarding)
        if curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/health 2>/dev/null | grep -q "200"; then
            print_success "Airflow webserver is ready on localhost!"
            return 0
        fi

        # Every 10 attempts, show container logs to debug
        if [ $((attempt % 10)) -eq 0 ]; then
            print_info "Still waiting... Checking webserver logs:"
            docker logs "$webserver_container" --tail 20 2>&1 | tail -5 || true
        fi

        print_info "Attempt $attempt/$max_attempts - Airflow not ready yet, waiting 5 seconds..."
        sleep 5
        ((attempt++))
    done

    print_error "Airflow webserver did not become ready within expected time"
    print_info "Last 50 lines of webserver logs:"
    docker logs "$webserver_container" --tail 50 2>&1 || true
    return 1
}


import_variables() {
    local variables_file=$1
    local env_files=(${@:2})  # Get all arguments after the first one
    local env_args=""

    print_info "Importing Airflow variables from: $variables_file"

    if [ ! -f "$variables_file" ]; then
        print_error "Variables file not found: $variables_file"
        exit 1
    fi
    
    # Convert relative paths to absolute paths before changing directories
    variables_file="$(realpath "$variables_file")"
    local abs_env_files=()
    for env_file in "${env_files[@]}"; do
        if [ -f "$env_file" ]; then
            abs_env_files+=("$(realpath "$env_file")")
        else
            print_warning "Environment file not found, skipping: $env_file"
        fi
    done

    # Prepare environment file arguments if any (excluding AIRFLOW_CONN_ variables)  
    if [ ${#abs_env_files[@]} -gt 0 ]; then
        print_info "Adding environment files (excluding AIRFLOW_CONN_ variables):"
        for env_file in "${abs_env_files[@]}"; do
            print_info "  - $env_file"
            
            # Create temporary env file without AIRFLOW_CONN_ variables
            local temp_env_file=$(mktemp)
            grep -v "^AIRFLOW_CONN_" "$env_file" > "$temp_env_file" 2>/dev/null || true
            
            # Only add non-empty temp files
            if [ -s "$temp_env_file" ]; then
                env_args="$env_args --env $temp_env_file"
            else
                rm -f "$temp_env_file"
            fi
        done
    fi

    # Start Astro containers if not running
    print_info "Starting Astronomer containers..."
    cd "$ASTRO_PROJECT_DIR"
    if [ -n "$env_args" ]; then
        eval "astro dev start $env_args"
        
        # Clean up temporary files (they don't have consistent names since we use mktemp)
    else
        astro dev start
    fi

    # Wait for containers to be ready
    wait_for_airflow

    # Import variables using docker exec directly
    print_info "Importing variables into Airflow..."

    # Find the webserver container - try different naming patterns
    local webserver_container
    webserver_container=$(docker ps --format "{{.Names}}" | grep -E "(webserver|airflow.*webserver)" | head -n1)

    if [ -z "$webserver_container" ]; then
        print_info "Trying alternative container search..."
        webserver_container=$(docker ps --format "{{.Names}}" | grep airflow | head -n1)
    fi

    if [ -z "$webserver_container" ]; then
        print_error "Could not find Airflow container. Available containers:"
        docker ps --format "table {{.Names}}\t{{.Image}}"
        exit 1
    fi

    print_info "Using container: $webserver_container"

    # Copy the variables file to the container and import it
    local container_variables_file="/tmp/$(basename "$variables_file")"
    print_info "Copying variables file to container: $container_variables_file"
    
    if docker cp "$variables_file" "$webserver_container:$container_variables_file"; then
        print_success "Variables file copied to container"
        
        # Execute the import command directly in the container
        if docker exec -i "$webserver_container" bash -c "airflow variables import $container_variables_file"; then
            print_success "Variables imported successfully"
            # Clean up the temp file in container
            docker exec -i "$webserver_container" rm -f "$container_variables_file" > /dev/null 2>&1 || true
        else
            print_error "Failed to import variables"
            # Clean up the temp file in container
            docker exec -i "$webserver_container" rm -f "$container_variables_file" > /dev/null 2>&1 || true
            exit 1
        fi
    else
        print_error "Failed to copy variables file to container"
        exit 1
    fi

    # IMPORTANT: Import connections from environment files if provided
    if [ ${#abs_env_files[@]} -gt 0 ]; then
        print_info "Importing connections from environment files..."
        import_connections "${abs_env_files[@]}"
    else
        print_info "No environment files provided, skipping connection import"
    fi
}

start_with_env_files() {
    local env_files=($@)
    local env_args=""

    print_info "Starting Astronomer with environment files (excluding AIRFLOW_CONN_ variables):"

    for env_file in "${env_files[@]}"; do
        if [ ! -f "$env_file" ]; then
            print_error "Environment file not found: $env_file"
            exit 1
        fi

        print_info "  - $env_file"
        
        # Create temporary env file without AIRFLOW_CONN_ variables
        local temp_env_file=$(mktemp)
        grep -v "^AIRFLOW_CONN_" "$env_file" > "$temp_env_file" 2>/dev/null || true
        
        # Only add non-empty temp files
        if [ -s "$temp_env_file" ]; then
            env_args="$env_args --env $temp_env_file"
        else
            rm -f "$temp_env_file"
        fi
    done

    # Execute astro dev start with filtered env files  
    cd "$ASTRO_PROJECT_DIR"
    eval "astro dev start $env_args"

    # Import connections from original environment files
    import_connections "${env_files[@]}"
}

convert_yaml_dir_to_json() {
    local yaml_dir=$1
    local output_file=$2

    print_info "Converting YAML files in '$yaml_dir' to JSON variables file: $output_file"

    if [ ! -d "$yaml_dir" ]; then
        print_error "YAML directory not found: $yaml_dir"
        exit 1
    fi

    # Check if python3 and yq are available
    if ! command -v python3 &> /dev/null; then
        print_error "python3 is required for YAML to JSON conversion"
        exit 1
    fi

    # Create a temporary Python script to handle the conversion
    local temp_script
    temp_script=$(mktemp /tmp/yaml_to_json_XXXXXX.py)
    cat > "$temp_script" << 'EOF'
import os
import sys
import json
import yaml
from pathlib import Path

def convert_yaml_dir_to_json_vars(yaml_dir, output_file):
    variables = {}
    yaml_dir = Path(yaml_dir)
    
    # Find all YAML files recursively
    for yaml_file in yaml_dir.rglob('*.yml'):
        try:
            # Create variable name from relative path
            rel_path = yaml_file.relative_to(yaml_dir)
            var_name = str(rel_path.with_suffix('')).replace('/', '_').replace('-', '_')
            
            # Read and parse YAML
            with open(yaml_file, 'r') as f:
                yaml_content = yaml.safe_load(f)
            
            # Store as JSON string (Airflow variables are stored as strings)
            variables[var_name] = json.dumps(yaml_content)
            print(f"Converted: {yaml_file} -> {var_name}")
            
        except Exception as e:
            print(f"Error processing {yaml_file}: {e}", file=sys.stderr)
    
    # Also check for .yaml files
    for yaml_file in yaml_dir.rglob('*.yaml'):
        try:
            # Create variable name from relative path
            rel_path = yaml_file.relative_to(yaml_dir)
            var_name = str(rel_path.with_suffix('')).replace('/', '_').replace('-', '_')
            
            # Read and parse YAML
            with open(yaml_file, 'r') as f:
                yaml_content = yaml.safe_load(f)
            
            # Store as JSON string (Airflow variables are stored as strings)
            variables[var_name] = json.dumps(yaml_content)
            print(f"Converted: {yaml_file} -> {var_name}")
            
        except Exception as e:
            print(f"Error processing {yaml_file}: {e}", file=sys.stderr)
    
    # Write to output file
    with open(output_file, 'w') as f:
        json.dump(variables, f, indent=2)
    
    print(f"Created JSON variables file with {len(variables)} variables: {output_file}")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python3 script.py <yaml_dir> <output_file>")
        sys.exit(1)
    
    convert_yaml_dir_to_json_vars(sys.argv[1], sys.argv[2])
EOF

    # Run the conversion script
    if python3 "$temp_script" "$yaml_dir" "$output_file"; then
        print_success "Successfully converted YAML files to JSON variables"
        rm -f "$temp_script"
        return 0
    else
        print_error "Failed to convert YAML files to JSON"
        rm -f "$temp_script"
        exit 1
    fi
}

merge_json_variables() {
    local json_file1=$1
    local json_file2=$2
    local output_file=$3

    print_info "Merging JSON variables files: $json_file1 + $json_file2 -> $output_file"

    # Check if both files exist
    if [ ! -f "$json_file1" ]; then
        print_error "JSON file not found: $json_file1"
        exit 1
    fi
    
    if [ ! -f "$json_file2" ]; then
        print_error "JSON file not found: $json_file2"
        exit 1
    fi

    # Create a temporary Python script to handle the merging
    local temp_script
    temp_script=$(mktemp /tmp/merge_json_XXXXXX.py)
    cat > "$temp_script" << 'EOF'
import json
import sys

def merge_json_files(file1, file2, output_file):
    # Read both JSON files
    with open(file1, 'r') as f:
        variables1 = json.load(f)
    
    with open(file2, 'r') as f:
        variables2 = json.load(f)
    
    # Merge the dictionaries (file2 variables will override file1 if there are conflicts)
    merged_variables = {**variables1, **variables2}
    
    # Write merged variables to output file
    with open(output_file, 'w') as f:
        json.dump(merged_variables, f, indent=2)
    
    print(f"Merged {len(variables1)} + {len(variables2)} variables = {len(merged_variables)} total variables")
    
    # Show any conflicts
    conflicts = set(variables1.keys()) & set(variables2.keys())
    if conflicts:
        print(f"Warning: {len(conflicts)} variable(s) were overridden: {', '.join(sorted(conflicts))}")

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Usage: python3 script.py <file1> <file2> <output_file>")
        sys.exit(1)
    
    merge_json_files(sys.argv[1], sys.argv[2], sys.argv[3])
EOF

    # Run the merge script
    if python3 "$temp_script" "$json_file1" "$json_file2" "$output_file"; then
        print_success "Successfully merged JSON variables files"
        rm -f "$temp_script"
        return 0
    else
        print_error "Failed to merge JSON variables files"
        rm -f "$temp_script"
        exit 1
    fi
}

replace_env_placeholders() {
    local input_file=$1
    local output_file=$2
    local environment=$3

    print_info "Replacing {ENV} placeholders with '$environment' in variables file: $input_file -> $output_file"

    if [ ! -f "$input_file" ]; then
        print_error "Input file not found: $input_file"
        exit 1
    fi

    # Create a temporary Python script to handle placeholder replacement
    local temp_script
    temp_script=$(mktemp /tmp/replace_env_XXXXXX.py)
    cat > "$temp_script" << 'EOF'
import json
import sys
import re

def replace_env_placeholders(input_file, output_file, environment):
    # Read the JSON file
    with open(input_file, 'r') as f:
        variables = json.load(f)
    
    replacements_count = 0
    
    # Process each variable
    for var_name, var_value in variables.items():
        if isinstance(var_value, str):
            # Count occurrences before replacement
            occurrences = var_value.count('{ENV}')
            if occurrences > 0:
                # Replace {ENV} with the environment value
                new_value = var_value.replace('{ENV}', environment)
                variables[var_name] = new_value
                replacements_count += occurrences
                print(f"  Replaced {occurrences} placeholder(s) in variable '{var_name}'")
    
    # Write the updated variables to output file
    with open(output_file, 'w') as f:
        json.dump(variables, f, indent=2)
    
    print(f"Total replacements: {replacements_count} {'{ENV}'} placeholder(s) replaced with '{environment}'")

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Usage: python3 script.py <input_file> <output_file> <environment>")
        sys.exit(1)
    
    replace_env_placeholders(sys.argv[1], sys.argv[2], sys.argv[3])
EOF

    # Run the replacement script
    if python3 "$temp_script" "$input_file" "$output_file" "$environment"; then
        print_success "Successfully replaced environment placeholders"
        rm -f "$temp_script"
        return 0
    else
        print_error "Failed to replace environment placeholders"
        rm -f "$temp_script"
        exit 1
    fi
}

cleanup_containers() {
    print_info "Cleaning up existing containers..."
    cd "$ASTRO_PROJECT_DIR"
    astro dev stop > /dev/null 2>&1 || true
    sleep 2
}


show_usage() {
    echo "Usage: $0 [OPTIONS]"
    echo ""
    echo "Options:"
    echo "  -e, --env ENVIRONMENT     Environment name (default: dev)"
    echo "  -v, --variables FILE      Variables JSON file to import"
    echo "  -y, --yaml-dir DIR        Convert YAML files in directory to JSON variables and import"
    echo "  -o, --output FILE         Output file for YAML to JSON conversion (used with -y)"
    echo "  -f, --env-file FILE       Use .env file (can be specified multiple times)"
    echo "  -a, --add-env FILE        Additional .env file (can be specified multiple times)"
    echo "  -j, --json-conn FILE      Import JSON connection file (can be specified multiple times)"
    echo "  -c, --clean               Clean containers before starting"
    echo "  -h, --help                Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0                                    # Start with default settings"
    echo "  $0 -e prod -v variables.prod.json    # Start prod environment"
    echo "  $0 -y config/dbt/qa                  # Convert YAML files to variables and import"
    echo "  $0 -y config/dbt/qa -o qa_vars.json  # Convert YAML files with custom output file"
    echo "  $0 -y config/dbt/qa -v variables.dev.json -f .env.local  # Convert YAML + merge with JSON + env file"
    echo "  $0 -f variables.dev.env              # Start with .env file"
    echo "  $0 -f variables.dev.env -a .env.qa   # Start with multiple env files"
    echo "  $0 -v variables.dev.json -a .env.qa  # Import variables and use .env.qa"
    echo "  $0 -c -v variables.dev.json          # Clean start with variables"
    echo "  $0 -j snowflake_connection.json      # Import JSON connection file"
    echo ""
    echo "Notes:"
    echo "  - Environment variables starting with AIRFLOW_CONN_ will be imported as connections"
    echo "  - Connection variables should be in format: AIRFLOW_CONN_<conn_id>=<connection_uri>"
    echo "  - Example: AIRFLOW_CONN_SNOWFLAKE=snowflake://user:pass@account/?..."
    echo "  - JSON connection files will be imported with connection ID derived from filename"
    echo "  - YAML conversion creates variable names by replacing '/' and '-' with '_' and removing extensions"
    echo "  - {ENV} placeholders in variables are automatically replaced with the environment name (-e option)"
    echo "  - Example: 'database_{ENV}_schema' becomes 'database_dev_schema' when -e dev is used"
}

# Parse command line arguments
ENVIRONMENT="$DEFAULT_ENV"
VARIABLES_FILE=""
YAML_DIR=""
OUTPUT_FILE=""
ENV_FILES=()
ADDITIONAL_ENV_FILES=()
JSON_CONN_FILES=()
CLEAN_CONTAINERS=false

while [[ $# -gt 0 ]]; do
    key="$1"
    case $key in
        -e|--env)
            ENVIRONMENT="$2"
            shift 2
            ;;
        -v|--variables)
            VARIABLES_FILE="$2"
            shift 2
            ;;
        -y|--yaml-dir)
            YAML_DIR="$2"
            shift 2
            ;;
        -o|--output)
            OUTPUT_FILE="$2"
            shift 2
            ;;
        -f|--env-file)
            ENV_FILES+=("$2")
            shift 2
            ;;
        -a|--add-env)
            ADDITIONAL_ENV_FILES+=("$2")
            shift 2
            ;;
        -j|--json-conn)
            JSON_CONN_FILES+=("$2")
            shift 2
            ;;
        -c|--clean)
            CLEAN_CONTAINERS=true
            shift
            ;;
        -h|--help)
            show_usage
            exit 0
            ;;
        *)
            print_error "Unknown option: $1"
            show_usage
            exit 1
            ;;
    esac
done

# Set default variables file if not specified
if [ -z "$VARIABLES_FILE" ] && [ ${#ENV_FILES[@]} -eq 0 ]; then
    VARIABLES_FILE="src/airflow/variables.$ENVIRONMENT.json"
fi

# Main execution
main() {
    print_header

    check_prerequisites

    #copy docker compose override and profile files
    pwd
    cp configured/docker-compose.override.yml ../../src/airflow
    cp configured/profiles.yml ../../src/airflow

    if [ "$CLEAN_CONTAINERS" = true ]; then
        cleanup_containers
    fi

    # Handle different startup scenarios
    if [ -n "$YAML_DIR" ] && [ -n "$VARIABLES_FILE" ]; then
        # Convert YAML directory to JSON variables, merge with existing JSON file, and import
        if [ -z "$OUTPUT_FILE" ]; then
            OUTPUT_FILE="variables_from_yaml.json"
        fi
        convert_yaml_dir_to_json "$YAML_DIR" "$OUTPUT_FILE"
        
        # Merge the YAML-converted variables with the existing JSON variables file
        merge_json_variables "$VARIABLES_FILE" "$OUTPUT_FILE" "variables_merged.json"
        
        # Replace {ENV} placeholders with the actual environment value
        replace_env_placeholders "variables_merged.json" "variables_final.json" "$ENVIRONMENT"
        
        all_env_files=("${ENV_FILES[@]}" "${ADDITIONAL_ENV_FILES[@]}")
        import_variables "variables_final.json" "${all_env_files[@]}"
    elif [ -n "$YAML_DIR" ]; then
        # Convert YAML directory to JSON variables and import
        if [ -z "$OUTPUT_FILE" ]; then
            OUTPUT_FILE="variables_from_yaml.json"
        fi
        convert_yaml_dir_to_json "$YAML_DIR" "$OUTPUT_FILE"
        
        # Replace {ENV} placeholders with the actual environment value
        replace_env_placeholders "$OUTPUT_FILE" "variables_final.json" "$ENVIRONMENT"
        
        all_env_files=("${ENV_FILES[@]}" "${ADDITIONAL_ENV_FILES[@]}")
        import_variables "variables_final.json" "${all_env_files[@]}"
    elif [ ${#ENV_FILES[@]} -gt 0 ] && [ -z "$VARIABLES_FILE" ]; then
        # Start with only environment files
        start_with_env_files "${ENV_FILES[@]}" "${ADDITIONAL_ENV_FILES[@]}"
    elif [ -n "$VARIABLES_FILE" ]; then
        # Import JSON variables (with optional env files) - replace placeholders first
        replace_env_placeholders "$VARIABLES_FILE" "variables_final.json" "$ENVIRONMENT"
        
        all_env_files=("${ENV_FILES[@]}" "${ADDITIONAL_ENV_FILES[@]}")
        import_variables "variables_final.json" "${all_env_files[@]}"
    else
        # Just start normally
        if [ ${#ADDITIONAL_ENV_FILES[@]} -gt 0 ]; then
            print_info "Starting Astronomer with additional env files..."
            start_with_env_files "${ADDITIONAL_ENV_FILES[@]}"
        else
            print_info "Starting Astronomer..."
            cd "$ASTRO_PROJECT_DIR"
            astro dev start

            # Check if any default .env.local file exists and import connections
            if [ -f ".env.local" ]; then
                print_info "Found default .env.local file, importing connections..."
                import_connections ".env.local"
            fi
        fi
    fi

    print_success "Airflow is ready!"
    print_info "Access the Airflow UI at: http://localhost:8080"
    print_info "Username: admin, Password: admin"

    # Show running containers
    echo ""
    print_info "Running containers:"
    docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | grep airflow || echo "No Airflow containers found"
}

# Run main function
main "$@"