echo: .venv test lint format lint-check type-check format-check ci-check generate_dags
.venv:
	@mkdir .venv
	python3 -m venv .venv

install-das:
	pip3 install -r src/dbt_airflow_sync/requirements.txt

install:
	pip3 install -r requirements_dev.txt

generate-dags:
	rm -rf ./src/airflow/dags/generated/
	python3 ./scripts/generate_dags.py -c ./src/airflow/dags.yml -g ./src/airflow/dags/generated -t ./src/airflow/dag_templates
	python3 ./scripts/generate_dags.py -c ./src/airflow/lakeneuron_ingestion_dags.yml -g ./src/airflow/dags/generated/lakeneuron_ingestion -t ./src/airflow/dag_templates

test: generate-dags
	python3 -m airflow db init
	python3 -m pytest --cov=src --cov-fail-under=14 -vv

lint:
	pylint src

format: 
	black src
	isort src --filter-files --profile black

lint-check:
	bash pylint.sh

type-check:
	# MYPYPATH=./src/airflow/dags/ mypy src scripts

format-check:
	black --check src
	isort src --check-only --filter-files --profile black

ci-check: format-check lint-check

deploy-env:
	@if [ -z "$(ENV)" ]; then echo "Error: ENV variable is required (qa, prod)"; exit 1; fi
	@if [ -z "$(ASTRO_DEPLOYMENT_ID)" ]; then echo "Error: ASTRO_DEPLOYMENT_ID environment variable is required"; exit 1; fi
	@if [ ! -f "config/airflow_env/.env.$(ENV)" ]; then echo "Error: Environment file config/airflow_env/.env.$(ENV) not found"; exit 1; fi
	@echo "Deploying $(ENV) environment variables to Astronomer deployment: $(ASTRO_DEPLOYMENT_ID)"
	@while IFS= read -r line || [ -n "$$line" ]; do \
		case "$$line" in \
			""|"#"*) continue ;; \
			AIRFLOW_CONN*) echo "Skipping connection: $${line%%=*}"; continue ;; \
			*"="*) \
				key=$$(echo "$${line%%=*}" | xargs); \
				value=$$(echo "$${line#*=}" | xargs); \
				value=$$(echo "$$value" | sed 's/^"\(.*\)"$$/\1/' | sed "s/^'\(.*\)'$$/\1/"); \
				echo "Setting: $$key"; \
				astro deployment variable update --deployment-id $(ASTRO_DEPLOYMENT_ID) --key "$$key" --value "$$value" --secret=false || echo "Failed to set: $$key"; \
				;; \
		esac; \
	done < config/airflow_env/.env.$(ENV)

deploy-env-qa: 
	@$(MAKE) deploy-env ENV=qa

deploy-env-prod:
	@$(MAKE) deploy-env ENV=prod

deploy-variables:
	@if [ -z "$(ENV)" ]; then echo "Error: ENV variable is required (qa, prod, dev)"; exit 1; fi
	@if [ -z "$(ASTRO_DEPLOYMENT_ID)" ]; then echo "Error: ASTRO_DEPLOYMENT_ID environment variable is required"; exit 1; fi
	@echo "Deploying $(ENV) Airflow variables to Astronomer deployment: $(ASTRO_DEPLOYMENT_ID)"
	# Deploy JSON variables from config/airflow/variables.ENV.json
	@if [ -f "config/airflow/variables.$(ENV).json" ]; then \
		echo "Deploying JSON variables from config/airflow/variables.$(ENV).json"; \
		python3 -c "\
import json, sys; \
data = json.load(open('config/airflow/variables.$(ENV).json')); \
[print(f'{k}###SEPARATOR###{json.dumps(v) if isinstance(v, (dict, list)) else str(v)}') for k, v in data.items()]" | \
		while IFS= read -r line; do \
			key=$$(echo "$$line" | sed 's/###SEPARATOR###.*//'); \
			value=$$(echo "$$line" | sed 's/.*###SEPARATOR###//'); \
			if [ -n "$$key" ] && [ -n "$$value" ]; then \
				echo "Creating JSON variable: $$key"; \
				astro deployment airflow-variable create $(ASTRO_DEPLOYMENT_ID) --key "$$key" --value "$$value" || \
				astro deployment airflow-variable update $(ASTRO_DEPLOYMENT_ID) --key "$$key" --value "$$value" || \
				echo "Failed to set JSON variable: $$key"; \
			fi; \
		done; \
	else \
		echo "Warning: JSON variables file config/airflow/variables.$(ENV).json not found"; \
	fi
	# Deploy YAML variables from config/dbt/ENV/ directory
	@if [ -d "config/dbt/$(ENV)" ]; then \
		echo "Deploying YAML variables from config/dbt/$(ENV)/"; \
		for yaml_file in config/dbt/$(ENV)/*.yaml; do \
			if [ -f "$$yaml_file" ]; then \
				var_name=$$(basename "$$yaml_file" .yaml); \
				echo "Setting Airflow variable: $$var_name"; \
				python3 -c "import yaml" 2>/dev/null || pip3 install pyyaml > /dev/null 2>&1; \
				temp_file=$$(mktemp); \
				sed 's/{ENV}/$(ENV)/g' "$$yaml_file" > "$$temp_file"; \
				json_content=$$(python3 -c "import yaml, json; data = yaml.safe_load(open('$$temp_file')); print(json.dumps(data, separators=(',', ':')))"); \
				rm -f "$$temp_file"; \
				astro deployment airflow-variable create $(ASTRO_DEPLOYMENT_ID) --key "$$var_name" --value "$$json_content" || \
				astro deployment airflow-variable update $(ASTRO_DEPLOYMENT_ID) --key "$$var_name" --value "$$json_content" || \
				echo "Failed to set: $$var_name"; \
			fi; \
		done; \
	else \
		echo "Warning: YAML variables directory config/dbt/$(ENV) not found"; \
	fi

deploy-variables-qa:
	@$(MAKE) deploy-variables ENV=qa

deploy-variables-prod:
	@$(MAKE) deploy-variables ENV=prod

deploy-variables-dev:
	@$(MAKE) deploy-variables ENV=dev

deploy-connections:
	@if [ -z "$(ENV)" ]; then echo "Error: ENV variable is required (qa, prod, dev)"; exit 1; fi
	@if [ -z "$(ASTRO_DEPLOYMENT_ID)" ]; then echo "Error: ASTRO_DEPLOYMENT_ID environment variable is required"; exit 1; fi
	@if [ ! -d "config/connections/$(ENV)" ]; then echo "Error: Connections directory config/connections/$(ENV) not found"; exit 1; fi
	@echo "Creating connections for $(ENV) environment in deployment: $(ASTRO_DEPLOYMENT_ID)"
	# Validate required environment variables for Snowflake connections
	@missing_snowflake_vars=""; \
	for var in DB_CI_USER SCHEMA_NAME SNOWFLAKE_PRIVATE_KEY DB_CI_DBNAME DBT_DATA_INGESTER_ROLE DBT_DATA_PUBLISHER_ROLE DB_CI_ROLE; do \
		if [ -z "$$(eval echo \$$$$var)" ]; then \
			missing_snowflake_vars="$$missing_snowflake_vars $$var"; \
		fi; \
	done; \
	# Validate required environment variables for AWS connections
	@missing_aws_vars=""; \
	for var in AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION; do \
		if [ -z "$$(eval echo \$$$$var)" ]; then \
			missing_aws_vars="$$missing_aws_vars $$var"; \
		fi; \
	done; \
	# Check if we have any Snowflake connection files and validate variables
	@has_snowflake=$$(ls config/connections/$(ENV)/snowflake*.json 2>/dev/null | wc -l); \
	if [ "$$has_snowflake" -gt 0 ] && [ -n "$$missing_snowflake_vars" ]; then \
		echo "Error: Missing required Snowflake environment variables:$$missing_snowflake_vars"; \
		exit 1; \
	fi
	# Check if we have any AWS connection files and validate variables
	@has_aws=$$(ls config/connections/$(ENV)/aws*.json 2>/dev/null | wc -l); \
	if [ "$$has_aws" -gt 0 ] && [ -n "$$missing_aws_vars" ]; then \
		echo "Error: Missing required AWS environment variables:$$missing_aws_vars"; \
		exit 1; \
	fi
	# Create each connection from JSON files (skip Snowflake - handled manually)
	@for json_file in config/connections/$(ENV)/*.json; do \
		if [ -f "$$json_file" ]; then \
			conn_id=$$(basename "$$json_file" .json); \
			case "$$conn_id" in \
				snowflake*) \
					echo "Skipping Snowflake connection: $$conn_id (handled manually)"; \
					continue ;; \
			esac; \
			echo "Creating connection: $$conn_id"; \
			temp_file=$$(mktemp); \
			envsubst < "$$json_file" > "$$temp_file"; \
			conn_type=$$(python3 -c "import json; print(json.load(open('$$temp_file'))['conn_type'])"); \
			conn_login=$$(python3 -c "import json; print(json.load(open('$$temp_file'))['login'])"); \
			conn_extra=$$(python3 -c "import json; print(json.dumps(json.load(open('$$temp_file'))['extra']))"); \
			conn_schema=$$(python3 -c "import json; data=json.load(open('$$temp_file')); print(data.get('schema', ''))"); \
			conn_password=$$(python3 -c "import json; data=json.load(open('$$temp_file')); print(data.get('password', ''))"); \
			if [ -n "$$conn_schema" ]; then \
				astro deployment connection create \
					--deployment-id $(ASTRO_DEPLOYMENT_ID) \
					--conn-id "$$conn_id" \
					--conn-type "$$conn_type" \
					--login "$$conn_login" \
					--schema "$$conn_schema" \
					--extra "$$conn_extra" || \
				echo "Failed to create connection: $$conn_id"; \
			elif [ -n "$$conn_password" ]; then \
				astro deployment connection create \
					--deployment-id $(ASTRO_DEPLOYMENT_ID) \
					--conn-id "$$conn_id" \
					--conn-type "$$conn_type" \
					--login "$$conn_login" \
					--password "$$conn_password" \
					--extra "$$conn_extra" || \
				echo "Failed to create connection: $$conn_id"; \
			else \
				astro deployment connection create \
					--deployment-id $(ASTRO_DEPLOYMENT_ID) \
					--conn-id "$$conn_id" \
					--conn-type "$$conn_type" \
					--login "$$conn_login" \
					--extra "$$conn_extra" || \
				echo "Failed to create connection: $$conn_id"; \
			fi; \
			rm -f "$$temp_file"; \
		fi; \
	done

deploy-connections-dev:
	@$(MAKE) deploy-connections ENV=dev

deploy-connections-qa:
	@$(MAKE) deploy-connections ENV=qa

deploy-connections-prod:
	@$(MAKE) deploy-connections ENV=prod
