# Rhetorik ELT Operations #

This repository is the central repository for all Rhetorik ELT operations 

## Prerequisites ##

Before setting up the project locally, ensure you have:

1. **Python 3.11** (required - the project doesn't support Python 3.13)
2. **Docker Desktop** (for running Astronomer locally)
3. **Snowflake Access** with:
   - Username (your Lightcast email)
   - Dev Snowflake Schema
   - Private key file
   - Access to the datalake project
4. **AWS Credentials** (optional, for AWS-enabled DAGs):
   - AWS Access Key ID and Secret Access Key
   - JSON credentials file(s) for different services (S3, SageMaker, etc.)

## Astronomer dev environment: Run the project locally ##

What you need to start locally is located under the scripts/local directory
```
cd scripts/local
```

### Step 1: Setup Python Environment

```bash
# Create and activate virtual environment with Python 3.11
python3.11 -m venv .venv
source .venv/bin/activate

# Install development dependencies
pip install -r requirements_dev.txt
```

### Step 2: Install Astronomer CLI

```bash
curl -sSL install.astronomer.io | sudo bash -s
```

### Step 3: Setup your configuration templates

To configure your environment, you need 4 required parameters and 1 optional parameter:

#### Required Parameters:
1. Your Snowflake Username (your Lightcast email normally)
2. Your dev Snowflake Schema (the schema you used to initialize your dbt in your datalake project)
3. The path to your Snowflake private key (example ~/dev/snowflake_keys/ABEGIN/ABEGIN_private_key.p8)
4. The location where you have checked out the datalake project, it will be mounted on the Astronomer image (example /Users/alexandre.begin/dev/rhetorik-datalake)

#### Optional Parameter:
5. AWS credentials file(s) for AWS connections (S3, SageMaker, etc.)

#### Basic Setup (Snowflake only):
```bash
./configure-templates.sh -u $SNOWFLAKE_USER -s $SNOWFLAKE_SCHEMA -k $PRIVATE_KEY_PATH -d $DATALAKE_PATH
```

#### With AWS Credentials:
```bash
# Single AWS credentials file for all AWS connections
./configure-templates.sh -u $SNOWFLAKE_USER -s $SNOWFLAKE_SCHEMA -k $PRIVATE_KEY_PATH -d $DATALAKE_PATH -c /path/to/aws/credentials.json

# Different credentials for each AWS service
./configure-templates.sh -u $SNOWFLAKE_USER -s $SNOWFLAKE_SCHEMA -k $PRIVATE_KEY_PATH -d $DATALAKE_PATH -c "aws:/path/to/aws/default.json,aws_s3:/path/to/aws/s3.json,aws_sagemaker:/path/to/aws/sagemaker.json"
```

#### AWS Credentials File Format
If using AWS connections, create JSON files with this format:

```json
{
  "AWS_ACCESS_KEY_ID": "AKIA...",
  "AWS_SECRET_ACCESS_KEY": "your-secret-key",
  "REGION_NAME": "us-east-1"
}
```

The script will use these values to replace the `$AWS_ACCESS_KEY_ID`, `$AWS_SECRET_ACCESS_KEY`, and `$REGION_NAME` placeholders in AWS connection templates.

### Step 4: Start Docker Desktop

Make sure Docker Desktop is running before proceeding:
```bash
# On macOS
open -a Docker
# On other systems, start Docker Desktop manually
# Wait for Docker to fully start (check with: docker ps)
```

### Step 5: Run astronomer locally

Starting your local enviroment requires you to provide the following parameters

1. The path to the dbt config you want to import(Normally you should use  ../../config/dbt/dev)
2. The path to your local env file (Should be ./configured/.env.local)
3. The path to your airflow variable file (Should be ./configured/variables.dev.json)
4. Your dev Snowflake Schema(the schema you used to initialize your dbt in your datalake project)

Run the following command
```
./start-astronomer.sh -y ../../config/dbt/dev/ -f ./configured/.env.local -v ./configured/variables.dev.json -e $SNOWFLAKE_SCHEMA
```

### Access Airflow Locally

Once Astronomer is running, access the Airflow web interface:
- **URL**: http://localhost:8080
- **Username**: admin
- **Password**: admin

### Stop Astronomer
```
./stop-astronomer.sh
```

## Running DAGs Locally ##

### Option 1: Through Airflow Web UI
1. Open http://localhost:8080
2. Navigate to the DAGs tab
3. Find your DAG and click the "Play" button (▶️) to trigger it manually
4. Or toggle the DAG on/off to enable automatic scheduling

### Option 2: Using Airflow CLI
```bash
# Access the Astronomer container
astro dev bash

# Trigger a DAG
airflow dags trigger <dag_id>

# List DAGs
airflow dags list
```

## Common Issues and Solutions ##

### Python Version Issues
If you encounter dependency conflicts, ensure you're using Python 3.11:
```bash
python --version  # Should show Python 3.11.x
```

### Missing Tables Error
If DAGs fail with "table doesn't exist" errors (e.g., `INFOBEL_OFFICE_PIT__PROCESSED`), you may need to:
1. Run source processing DAGs first to create the required tables
2. Or create empty placeholder tables in Snowflake
3. Or modify the DAG to handle missing tables gracefully

### Docker Connection Issues
If Docker commands fail, ensure Docker Desktop is fully started:
```bash
docker ps  # Should return empty list, not connection error
```

Reference: https://www.astronomer.io/docs/astro/cli/run-airflow-locally/

## CI/CD Deployment Process ##

### Automatic Development Deployment
When you push commits to the `master` branch, the pipeline automatically:
1. Runs formatting, linting, and tests
2. Deploys to the development environment
3. Deploys DAGs to Astronomer development workspace

### Deploying a Feature Branch to QA

To test a feature branch in the QA environment before merging:

1. Go to **CI/CD > Pipelines** in GitLab
2. Click **Run pipeline**
3. Select your feature branch from the dropdown
4. Add a variable:
   - **Key**: `DEPLOY_TO_QA`
   - **Value**: `true`
5. Click **Run pipeline**
6. Once the pipeline starts, manually trigger the `prepare_env_qa` job
7. After it completes, manually trigger the `deploy_airflow_qa` job

### Manual Environment Promotion via Tags

To promote code to QA or Production environments:

#### Step 1: Create a Version Tag
1. Go to **Repository > Tags** in GitLab
2. Click **New tag**
3. Enter a tag name (e.g., `v1.0.0`, `v1.2.3`)
4. Select the branch/commit to tag from (usually `master`)
5. Optionally add a release message
6. Click **Create tag**

#### Step 2: Deploy to Environments
Once the tag is created, GitLab automatically creates a pipeline for that tag. Navigate to:
- **Repository > Tags** > click your tag > **Pipelines** tab

You'll see manual deployment jobs for each environment:

**Available Environments:**
- `deploy_dev` + `deploy_airflow_dev` - Development environment
- `deploy_qa` + `deploy_airflow_qa` - QA environment
- `deploy_production` + `deploy_airflow_production` - Production environment

**To deploy:**
1. Click the `prepare_env_[environment]` job (e.g., `prepare_env_qa`)
2. Wait for it to complete (runs tests and creates deployment artifacts)
3. Click the corresponding `deploy_airflow_[environment]` job
4. The DAGs will be deployed to the Astronomer workspace for that environment

**Example Promotion Flow:**
```
master commit → auto-deploys to dev
    ↓
Create tag v1.0.0
    ↓
Tag pipeline created automatically
    ↓
Manual: prepare_env_qa → deploy_airflow_qa
    ↓
Manual: prepare_env_production → deploy_airflow_production
```

**Notes:**
- Each environment deployment is independent - you can deploy to QA without deploying to production
- The same tag can be deployed to multiple environments
- Each deployment runs the full test suite before deploying
- You can re-run deployments by creating a new pipeline on the same tag
- Feature branches can be deployed to QA for testing before merging to master

For detailed production deployment procedures, [refer to this page](https://rhetorik.atlassian.net/wiki/spaces/ENG/pages/3284828161/Production+Deployment#1-%E2%80%93-ELT-Deployment)


## Make a DAG pass tests ##

### Airflow Connection ###

1. Head to rhetorik-elt-operations repo
2. In repository settings, scroll down nav to the bottom and click on the button *Repository variables*
3. Add a new variable, whose name should be AIRFLOW_CONN_MY_VARIABLE, where MY_VARIABLE is the name of your connection.
4. The value should be a fake connection. It doesn't matter if this connection is real or not.

Example: 
```
my-conn-type://login:password@host:port/schema?param1=val1&param2=val2
snowflake://papa:maman@blabla.xx:666/ynapa?extra__snowflake__account=rogers&extra__snowflake__warehouse=rona_lentrepot&extra__snowflake__database=jeanraymonpublisac&extra__snowflake__region=loin&extra__snowflake__role=jambon
```

## Possible issues
### Updating MWAA version and having issues with packages
You get `Broken DAG` errors, with `ModuleNotFoundError: No module named 'moduleName'`,
to fix this issue:

1. You must head in the CloudWatch Log Group. Go in AWS -> MWAA -> select the concerned environment.
2. Scroll down to `Monitoring`
3. Find the log group under `Airflow scheduler log group`
4. You must know the date at which you lastly commit to Rhetorik-ELT-Operations where you changed the requirements **OR** the date you changed Airflow Version
5. Using that date, find corresponding log streams.
6. Attempt to find a log entry like this: `ERROR: Cannot install apache-airflow==2.6.3 and jsonschema~=3.0 because these package versions have conflicting dependencies.`

The solution is to change the requested version in requirements.txt. To have more context you may find under log entry at #6, something like this:

- The conflict is caused by:
- The user requested jsonschema~=3.0
- apache-airflow 2.6.3 depends on jsonschema>=4.0.0

**Warning**: This fix may take some time, fixing each dependency one after one. This may take half a day.

## Additional documentations
- [LakeNeuron Ingestion](/docs/LAKENEURON_INGESTION.md)

### Email Validation Table Setup for Profile Processing
If you encounter errors like `Object 'STG_MONITORING_EMAIL_VALIDATION_LOGS__SELECTED' does not exist` when running profile processing DAGs, you need to create the staging model:

```bash
# Navigate to the dbt project directory
cd rhetorik-datalake/dbt

# Create the staging model
dbt run --select stg_monitoring_email_validation_logs__selected --profiles-dir ~/.dbt
```

This setup is required for DAGs that use email validation functionality, such as `ln_profile_processing`.