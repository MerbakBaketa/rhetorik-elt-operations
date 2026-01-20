#!/bin/bash

# Connection Configuration Script
# Replaces placeholders in JSON connection files with actual values

set -e  # Exit on any error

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
    echo "🔧 Connection Configuration Script"
    echo "=================================================="
    echo -e "${NC}"
}

show_usage() {
    echo "Usage: $0 [OPTIONS]"
    echo ""
    echo "Options:"
    echo "  -u, --user LOGIN_NAME           Snowflake login/username"
    echo "  -s, --schema SCHEMA_NAME        Snowflake schema name"
    echo "  -t, --target DBT_TARGET         dbt target name (default: dev)"
    echo "  -d, --datalake-path DATALAKE_PROJECT_PATH        Datalake project path"
    echo "  -k, --key-file PRIVATE_KEY_PATH Path to private key file"
    echo "  --key-string PRIVATE_KEY_STRING  Private key content as string (for CI environments)"
    echo "  -c, --credentials-file CREDS_MAPPING  AWS credentials mapping: file:path or template:path,template2:path2"
    echo "  -i, --input-dir INPUT_DIR       Directory containing JSON connection files (default: config_template/)"
    echo "  -o, --output-dir OUTPUT_DIR     Output directory for configured files (default: configured/)"
    echo "  -f, --file SPECIFIC_FILE        Configure only a specific file"
    echo "  -h, --help                      Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0 -u ABEGIN -s dev_abegin -k ~/.ssh/snowflake_key.pem"
    echo "  $0 -u ABEGIN -s dev_abegin -k key.pem -c ~/.aws/credentials.json"
    echo "  $0 -u ABEGIN -s dev_abegin -k key.pem -c aws:~/.aws/default.json,aws_s3:~/.aws/s3.json"
    echo "  $0 -u ABEGIN -s prod_schema -k /path/to/key.pem -i config/ -o configured/"
    echo ""
    echo "Credentials mapping format:"
    echo "  Single file: /path/to/credentials.json (applies to all AWS templates)"
    echo "  Per-template: template:path,template2:path2 (e.g., aws:/path1,aws_s3:/path2)"
    echo ""
    echo "Credentials file format (JSON):"
    echo "  {"
    echo "    \"AWS_ACCESS_KEY_ID\": \"your-access-key\","
    echo "    \"AWS_SECRET_ACCESS_KEY\": \"your-secret-key\","
    echo "    \"REGION_NAME\": \"us-east-1\""
    echo "  }"
    echo ""
    echo "The script will:"
    echo "  - Replace \$SNOWFLAKE_LOGIN_NAME with the provided username"
    echo "  - Replace \$SNOWFLAKE_SCHEMA_NAME with the provided schema"
    echo "  - Replace \$DBT_TARGET with the provided dbt target name"
    echo "  - Replace \$SNOWFLAKE_PRIVATE_KEY_CONTENT with the contents of the key file or provided key string"
    echo "  - Replace AWS placeholders with values from credentials file"
    echo "  - Process all .json, .yml, .yaml, and .env files in the input directory (or specific file)"
    echo "  - Output configured files to the output directory"
}

replace_placeholders_json() {
    local input_file=$1
    local output_file=$2
    local login_name=$3
    local schema_name=$4
    local dbt_target=$5
    local private_key_content=$6
    local datalake_project_path=$7
    local aws_access_key_id=$8
    local aws_secret_access_key=$9
    local region_name=${10}

    print_info "Configuring JSON: $input_file -> $output_file"

    # Create a temporary Python script to handle the replacement
    local temp_script
    temp_script=$(mktemp /tmp/configure_connections_XXXXXX.py)
    cat > "$temp_script" << 'EOF'
import json
import sys
import os

def replace_placeholders_recursive(obj, login_name, schema_name, dbt_target, private_key_content, datalake_project_path, aws_access_key_id, aws_secret_access_key, region_name):
    """Recursively replace placeholders in a JSON object"""
    if isinstance(obj, dict):
        return {key: replace_placeholders_recursive(value, login_name, schema_name, dbt_target, private_key_content, datalake_project_path, aws_access_key_id, aws_secret_access_key, region_name)
                for key, value in obj.items()}
    elif isinstance(obj, list):
        return [replace_placeholders_recursive(item, login_name, schema_name, dbt_target, private_key_content, datalake_project_path, aws_access_key_id, aws_secret_access_key, region_name)
                for item in obj]
    elif isinstance(obj, str):
        # Replace placeholders in string values
        result = obj.replace('$SNOWFLAKE_LOGIN_NAME', login_name)
        result = result.replace('$SNOWFLAKE_SCHEMA_NAME', schema_name)
        result = result.replace('$DBT_TARGET', dbt_target)
        result = result.replace('$SNOWFLAKE_PRIVATE_KEY_CONTENT', private_key_content)
        result = result.replace('${DATALAKE_PROJECT_PATH}', datalake_project_path)
        result = result.replace('$AWS_ACCESS_KEY_ID', aws_access_key_id)
        result = result.replace('$AWS_SECRET_ACCESS_KEY', aws_secret_access_key)
        result = result.replace('$REGION_NAME', region_name)
        return result
    else:
        return obj

def replace_placeholders(input_file, output_file, login_name, schema_name, dbt_target, private_key_content, datalake_project_path, aws_access_key_id, aws_secret_access_key, region_name):
    try:
        # Read the JSON file
        with open(input_file, 'r') as f:
            connection_data = json.load(f)
        
        # Replace placeholders recursively
        configured_data = replace_placeholders_recursive(connection_data, login_name, schema_name, dbt_target, private_key_content, datalake_project_path, aws_access_key_id, aws_secret_access_key, region_name)
        
        # Create output directory if it doesn't exist
        os.makedirs(os.path.dirname(output_file), exist_ok=True)
        
        # Write the configured file
        with open(output_file, 'w') as f:
            json.dump(configured_data, f, indent=2)
        
        print(f"Successfully configured: {output_file}")
        return True
        
    except Exception as e:
        print(f"Error configuring {input_file}: {e}", file=sys.stderr)
        return False

if __name__ == "__main__":
    if len(sys.argv) != 11:
        print("Usage: python3 script.py <input_file> <output_file> <login_name> <schema_name> <dbt_target> <private_key_content> <datalake_project_path> <aws_access_key_id> <aws_secret_access_key> <region_name>")
        sys.exit(1)
    
    success = replace_placeholders(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7], sys.argv[8], sys.argv[9], sys.argv[10])
    sys.exit(0 if success else 1)
EOF

    # Run the replacement script
    if python3 "$temp_script" "$input_file" "$output_file" "$login_name" "$schema_name" "$dbt_target" "$private_key_content" "$datalake_project_path" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"; then
        print_success "  Configured successfully"
        rm -f "$temp_script"
        return 0
    else
        print_error "  Failed to configure"
        rm -f "$temp_script"
        return 1
    fi
}

replace_placeholders_text() {
    local input_file=$1
    local output_file=$2
    local login_name=$3
    local schema_name=$4
    local dbt_target=$5
    local private_key_content=$6
    local datalake_project_path=$7
    local aws_access_key_id=$8
    local aws_secret_access_key=$9
    local region_name=${10}

    print_info "Configuring text: $input_file -> $output_file"

    # Create output directory if it doesn't exist
    local output_dir=$(dirname "$output_file")
    mkdir -p "$output_dir"

    # Create a temporary Python script to handle the replacement
    local temp_script
    temp_script=$(mktemp /tmp/configure_text_XXXXXX.py)
    cat > "$temp_script" << 'EOF'
import sys
import os

def replace_placeholders_text(input_file, output_file, login_name, schema_name, dbt_target, private_key_content, datalake_project_path, aws_access_key_id, aws_secret_access_key, region_name):
    try:
        # Read the text file
        with open(input_file, 'r') as f:
            content = f.read()
        
        # Replace placeholders in text content
        content = content.replace('$SNOWFLAKE_LOGIN_NAME', login_name)
        content = content.replace('$SNOWFLAKE_SCHEMA_NAME', schema_name)
        content = content.replace('$DBT_TARGET', dbt_target)
        content = content.replace('$SNOWFLAKE_PRIVATE_KEY_CONTENT', private_key_content)
        content = content.replace('${DATALAKE_PROJECT_PATH}', datalake_project_path)
        content = content.replace('$AWS_ACCESS_KEY_ID', aws_access_key_id)
        content = content.replace('$AWS_SECRET_ACCESS_KEY', aws_secret_access_key)
        content = content.replace('$REGION_NAME', region_name)
        
        # Create output directory if it doesn't exist
        os.makedirs(os.path.dirname(output_file), exist_ok=True)
        
        # Write the configured file
        with open(output_file, 'w') as f:
            f.write(content)
        
        print(f"Successfully configured: {output_file}")
        return True
        
    except Exception as e:
        print(f"Error configuring {input_file}: {e}", file=sys.stderr)
        return False

if __name__ == "__main__":
    if len(sys.argv) != 11:
        print("Usage: python3 script.py <input_file> <output_file> <login_name> <schema_name> <dbt_target> <private_key_content> <datalake_project_path> <aws_access_key_id> <aws_secret_access_key> <region_name>")
        sys.exit(1)
    
    success = replace_placeholders_text(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6], sys.argv[7], sys.argv[8], sys.argv[9], sys.argv[10])
    sys.exit(0 if success else 1)
EOF

    # Run the replacement script
    if python3 "$temp_script" "$input_file" "$output_file" "$login_name" "$schema_name" "$dbt_target" "$private_key_content" "$datalake_project_path" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"; then
        print_success "  Configured successfully"
        rm -f "$temp_script"
        return 0
    else
        print_error "  Failed to configure"
        rm -f "$temp_script"
        return 1
    fi
}

configure_file() {
    local input_file=$1
    local output_file=$2
    local login_name=$3
    local schema_name=$4
    local dbt_target=$5
    local private_key_content=$6
    local datalake_project_path=$7
    local aws_access_key_id=$8
    local aws_secret_access_key=$9
    local region_name=${10}
    
    # Determine file type and use appropriate handler
    case "$input_file" in
        *.json)
            replace_placeholders_json "$input_file" "$output_file" "$login_name" "$schema_name" "$dbt_target" "$private_key_content" "$datalake_project_path" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"
            ;;
        *.yml|*.yaml|*.env|*.local)
            replace_placeholders_text "$input_file" "$output_file" "$login_name" "$schema_name" "$dbt_target" "$private_key_content" "$datalake_project_path" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"
            ;;
        *)
            # Default to text replacement for unknown extensions
            replace_placeholders_text "$input_file" "$output_file" "$login_name" "$schema_name" "$dbt_target" "$private_key_content" "$datalake_project_path" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"
            ;;
    esac
}

# Parse command line arguments
LOGIN_NAME=""
SCHEMA_NAME=""
DBT_TARGET="dev"
PRIVATE_KEY_PATH=""
PRIVATE_KEY_STRING=""
DATALAKE_PROJECT_PATH=""
CREDENTIALS_FILE=""
INPUT_DIR="config_template"
OUTPUT_DIR="configured"
SPECIFIC_FILE=""

while [[ $# -gt 0 ]]; do
    key="$1"
    case $key in
        -u|--user)
            LOGIN_NAME="$2"
            shift 2
            ;;
        -s|--schema)
            SCHEMA_NAME="$2"
            shift 2
            ;;
        -t|--target)
            DBT_TARGET="$2"
            shift 2
            ;;
        -k|--key-file)
            PRIVATE_KEY_PATH="$2"
            shift 2
            ;;
        --key-string)
            PRIVATE_KEY_STRING="$2"
            shift 2
            ;;
        -d|--datalake-path)
            DATALAKE_PROJECT_PATH="$2"
            shift 2
            ;;
        -c|--credentials-file)
            CREDENTIALS_FILE="$2"
            shift 2
            ;;
        -i|--input-dir)
            INPUT_DIR="$2"
            shift 2
            ;;
        -o|--output-dir)
            OUTPUT_DIR="$2"
            shift 2
            ;;
        -f|--file)
            SPECIFIC_FILE="$2"
            shift 2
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

# Validate required parameters
if [ -z "$LOGIN_NAME" ]; then
    print_error "Login name is required (-u/--user)"
    show_usage
    exit 1
fi

if [ -z "$SCHEMA_NAME" ]; then
    print_error "Schema name is required (-s/--schema)"
    show_usage
    exit 1
fi

if [ -z "$PRIVATE_KEY_PATH" ] && [ -z "$PRIVATE_KEY_STRING" ]; then
    print_error "Private key is required (either -k/--key-file or --key-string)"
    show_usage
    exit 1
fi

if [ -n "$PRIVATE_KEY_PATH" ] && [ -n "$PRIVATE_KEY_STRING" ]; then
    print_error "Cannot specify both --key-file and --key-string options"
    show_usage
    exit 1
fi

if [ -z "$DATALAKE_PROJECT_PATH" ]; then
    print_error "Datalake project path is required"
    show_usage
    exit 1
fi

# Handle private key input (file or string)
if [ -n "$PRIVATE_KEY_PATH" ]; then
    # Check if private key file exists
    if [ ! -f "$PRIVATE_KEY_PATH" ]; then
        print_error "Private key file not found: $PRIVATE_KEY_PATH"
        exit 1
    fi
    
    # Read private key content from file
    print_info "Reading private key from: $PRIVATE_KEY_PATH"
    PRIVATE_KEY_CONTENT=$(cat "$PRIVATE_KEY_PATH")
    
    if [ -z "$PRIVATE_KEY_CONTENT" ]; then
        print_error "Private key file is empty or unreadable"
        exit 1
    fi
else
    # Use private key string directly
    print_info "Using private key from string parameter"
    PRIVATE_KEY_CONTENT="$PRIVATE_KEY_STRING"
    
    if [ -z "$PRIVATE_KEY_CONTENT" ]; then
        print_error "Private key string is empty"
        exit 1
    fi
fi

# Parse AWS credentials mapping
# Using space-separated format for compatibility
AWS_CREDENTIALS_MAP=""
DEFAULT_AWS_ACCESS_KEY_ID=""
DEFAULT_AWS_SECRET_ACCESS_KEY=""
DEFAULT_AWS_REGION_NAME=""

get_aws_credentials() {
    local template_name=$1
    local template_basename=$(basename "$template_name" .json)
    
    # Look for specific credentials for this template in the mapping
    local creds_file=""
    if [ -n "$AWS_CREDENTIALS_MAP" ]; then
        # Parse the space-separated mapping format
        local IFS=' '
        for mapping in $AWS_CREDENTIALS_MAP; do
            local map_template=$(echo "$mapping" | cut -d':' -f1)
            if [ "$map_template" = "$template_basename" ]; then
                creds_file=$(echo "$mapping" | cut -d':' -f2-)
                break
            fi
        done
    fi
    
    if [ -n "$creds_file" ]; then
        print_info "Using AWS credentials for $template_basename from: $creds_file" >&2
        
        if [ ! -f "$creds_file" ]; then
            print_error "AWS credentials file not found: $creds_file" >&2
            return 1
        fi
        
        local credentials_json=$(cat "$creds_file")
        local access_key=$(echo "$credentials_json" | python3 -c "import json, sys; data=json.load(sys.stdin); print(data.get('AWS_ACCESS_KEY_ID', ''))")
        local secret_key=$(echo "$credentials_json" | python3 -c "import json, sys; data=json.load(sys.stdin); print(data.get('AWS_SECRET_ACCESS_KEY', ''))")
        local region_name=$(echo "$credentials_json" | python3 -c "import json, sys; data=json.load(sys.stdin); print(data.get('REGION_NAME', 'us-east-1'))")
        
        if [ -z "$access_key" ] || [ -z "$secret_key" ]; then
            print_error "AWS credentials file missing AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY: $creds_file" >&2
            return 1
        fi
        
        echo "$access_key|$secret_key|$region_name"
    else
        # Use default credentials
        echo "$DEFAULT_AWS_ACCESS_KEY_ID|$DEFAULT_AWS_SECRET_ACCESS_KEY|$DEFAULT_AWS_REGION_NAME"
    fi
}

if [ -n "$CREDENTIALS_FILE" ]; then
    # Check if it's a mapping format (contains colons) or single file
    if [[ "$CREDENTIALS_FILE" == *":"* ]]; then
        # Parse mapping format: template:path,template2:path2
        print_info "Parsing AWS credentials mapping"
        IFS=',' read -ra MAPPINGS <<< "$CREDENTIALS_FILE"
        for mapping in "${MAPPINGS[@]}"; do
            if [[ "$mapping" == *":"* ]]; then
                template=$(echo "$mapping" | cut -d':' -f1)
                creds_path=$(echo "$mapping" | cut -d':' -f2-)
                # Expand tilde
                creds_path="${creds_path/#\~/$HOME}"
                # Store in space-separated format: "template:path template2:path2"
                if [ -z "$AWS_CREDENTIALS_MAP" ]; then
                    AWS_CREDENTIALS_MAP="$template:$creds_path"
                else
                    AWS_CREDENTIALS_MAP="$AWS_CREDENTIALS_MAP $template:$creds_path"
                fi
                print_info "  $template -> $creds_path"
            else
                print_warning "Invalid mapping format (expected template:path): $mapping"
            fi
        done
    else
        # Single file - use as default for all AWS templates
        creds_file="${CREDENTIALS_FILE/#\~/$HOME}"
        
        if [ ! -f "$creds_file" ]; then
            print_error "Credentials file not found: $creds_file"
            exit 1
        fi
        
        print_info "Reading default AWS credentials from: $creds_file"
        
        # Use Python to parse the JSON credentials file
        CREDENTIALS_JSON=$(cat "$creds_file")
        DEFAULT_AWS_ACCESS_KEY_ID=$(echo "$CREDENTIALS_JSON" | python3 -c "import json, sys; data=json.load(sys.stdin); print(data.get('AWS_ACCESS_KEY_ID', ''))")
        DEFAULT_AWS_SECRET_ACCESS_KEY=$(echo "$CREDENTIALS_JSON" | python3 -c "import json, sys; data=json.load(sys.stdin); print(data.get('AWS_SECRET_ACCESS_KEY', ''))")
        DEFAULT_AWS_REGION_NAME=$(echo "$CREDENTIALS_JSON" | python3 -c "import json, sys; data=json.load(sys.stdin); print(data.get('REGION_NAME', 'us-east-1'))")
        
        if [ -z "$DEFAULT_AWS_ACCESS_KEY_ID" ] || [ -z "$DEFAULT_AWS_SECRET_ACCESS_KEY" ]; then
            print_warning "AWS credentials file is missing AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY"
        fi
    fi
fi

print_header

print_info "Configuration parameters:"
print_info "  Login Name: $LOGIN_NAME"
print_info "  Schema Name: $SCHEMA_NAME"
if [ -n "$PRIVATE_KEY_PATH" ]; then
    print_info "  Private Key File: $PRIVATE_KEY_PATH"
else
    print_info "  Private Key: [provided as string]"
fi
print_info "  Input Directory: $INPUT_DIR"
print_info "  Output Directory: $OUTPUT_DIR"
print_info "  Datalake path: $DATALAKE_PROJECT_PATH"

if [ -n "$SPECIFIC_FILE" ]; then
    print_info "  Specific File: $SPECIFIC_FILE"
fi

echo ""

# Main execution
main() {
    local success_count=0
    local total_count=0

    if [ -n "$SPECIFIC_FILE" ]; then
        # Configure specific file
        if [ ! -f "$SPECIFIC_FILE" ]; then
            print_error "Specific file not found: $SPECIFIC_FILE"
            exit 1
        fi
        
        local filename=$(basename "$SPECIFIC_FILE")
        local output_file="$OUTPUT_DIR/$filename"
        
        # Get AWS credentials for this specific template
        local aws_creds=""
        local aws_access_key_id=""
        local aws_secret_access_key=""
        local region_name="us-east-1"
        
        if [[ "$filename" == aws*.json ]]; then
            aws_creds=$(get_aws_credentials "$filename")
            if [ $? -eq 0 ] && [ -n "$aws_creds" ]; then
                aws_access_key_id=$(echo "$aws_creds" | cut -d'|' -f1)
                aws_secret_access_key=$(echo "$aws_creds" | cut -d'|' -f2)
                region_name=$(echo "$aws_creds" | cut -d'|' -f3)
            fi
        fi
        
        ((total_count++))
        if configure_file "$SPECIFIC_FILE" "$output_file" "$LOGIN_NAME" "$SCHEMA_NAME" "$DBT_TARGET" "$PRIVATE_KEY_CONTENT" "$DATALAKE_PROJECT_PATH" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"; then
            ((success_count++))
        fi
    else
        # Configure all supported files in input directory
        if [ ! -d "$INPUT_DIR" ]; then
            print_error "Input directory not found: $INPUT_DIR"
            exit 1
        fi
        
        # Create output directory if it doesn't exist
        mkdir -p "$OUTPUT_DIR"
        
        # Process all supported file types
        for file_pattern in "*.json" "*.yml" "*.yaml" "*.env" "*.local" ".env.*"; do
            for config_file in "$INPUT_DIR"/$file_pattern; do
                if [ -f "$config_file" ]; then
                    local filename=$(basename "$config_file")
                    local output_file="$OUTPUT_DIR/$filename"
                    
                    # Get AWS credentials for this specific template
                    local aws_creds=""
                    local aws_access_key_id=""
                    local aws_secret_access_key=""
                    local region_name="us-east-1"
                    
                    if [[ "$filename" == aws*.json ]]; then
                        aws_creds=$(get_aws_credentials "$filename")
                        if [ $? -eq 0 ] && [ -n "$aws_creds" ]; then
                            aws_access_key_id=$(echo "$aws_creds" | cut -d'|' -f1)
                            aws_secret_access_key=$(echo "$aws_creds" | cut -d'|' -f2)
                            region_name=$(echo "$aws_creds" | cut -d'|' -f3)
                        fi
                    fi
                    
                    ((total_count++))
                    if configure_file "$config_file" "$output_file" "$LOGIN_NAME" "$SCHEMA_NAME" "$DBT_TARGET" "$PRIVATE_KEY_CONTENT" "$DATALAKE_PROJECT_PATH" "$aws_access_key_id" "$aws_secret_access_key" "$region_name"; then
                        ((success_count++))
                    fi
                fi
            done
        done
        
        if [ $total_count -eq 0 ]; then
            print_warning "No supported files found in: $INPUT_DIR"
            print_info "Supported extensions: .json, .yml, .yaml, .env, .local"
            exit 1
        fi
    fi

    echo ""
    if [ $success_count -eq $total_count ]; then
        print_success "All $total_count file(s) configured successfully!"
        print_info "Configured files are in: $OUTPUT_DIR"
    else
        print_warning "Configured $success_count out of $total_count files"
        exit 1
    fi
    
    echo ""
    print_info "You can now use these configured connection files with:"
    print_info "  AIRFLOW_CONN_CONNECTION_ID=file://$OUTPUT_DIR/filename.json"
}

# Run main function
main "$@"