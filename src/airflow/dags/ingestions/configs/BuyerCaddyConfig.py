from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from typing import Dict, List, Optional

from rhetorik.config.json_schema_config import JSONSchemaConfig


@dataclass
class BuyerCaddyIngestionConfig(JSONSchemaConfig):
    feed_id: str
    source_name: str
    feed_name: str
    expand_zip: bool
    ftp_conn_id: str
    aws_conn_id: str
    ftp_folder: str
    lakeneuron_ingestion_config_key: str
    poke_interval_in_seconds: float
    timeout_in_seconds: float
    s3_folder: str
    s3_bucket_name: str
    s3_overwrite_file: bool
    s3_add_file_datetime_prefix: bool
    schedule: Optional[str]
    snowflake_ingester_conn_id: str
    snowflake_transformer_conn_id: str
    snowflake_load_command: str
    snowflake_persist_batch_stats_command: Optional[str]
    snowflake_database: str
    snowflake_schema: str
    snowflake_table_name: str
    snowflake_create_table_command: str
    snowflake_create_temp_v1_command: str
    snowflake_create_temp_v2_command: str
    snowflake_create_file_format_command: str
    snowflake_infer_schema_query: str
    snowflake_copy_to_temp_v1_command: str
    snowflake_sample_to_temp_v2_command: str
    snowflake_copy_to_final_command: str
    snowflake_drop_temp_tables_command: str
    snowflake_last_batch_stats_view: str
    zip_password: Optional[str]
    tags: List[str] = field(
        default_factory=lambda: ["lakeneuron", "ingestion", "monthly"]
    )
    notification: Dict[str, Optional[str]] = field(
        default_factory=lambda: {"snowflake_conn_id": None}
    )

    def __post_init__(self):
        """Generate Snowflake queries after initialization based on database and schema."""
        if not all(
            self.validate_identifier(field)
            for field in [self.snowflake_database, self.snowflake_schema]
        ):
            raise ValueError("Invalid database or schema name")
        self.generate_snowflake_queries()

    def validate_identifier(self, value: str) -> bool:
        """Validate that database and schema names contain only alphanumeric characters and underscores."""
        import re

        return bool(re.match(r"^[a-zA-Z0-9_]+$", value))

    def generate_snowflake_queries(self):
        """Generate Snowflake SQL commands using the provided database and schema."""
        table_prefix = f"{self.snowflake_database}.{self.snowflake_schema}"
        self.snowflake_create_table_command = f"CREATE TABLE IF NOT EXISTS {table_prefix}.BUYERCADDY_FEED_TEMP (id VARCHAR, companyId VARCHAR, company VARCHAR, companyDomain VARCHAR, industry VARCHAR, city VARCHAR, state VARCHAR, postalCode VARCHAR, country VARCHAR, phone VARCHAR, revenueRange VARCHAR, employeeRange VARCHAR, vendorDomain VARCHAR, vendor VARCHAR, vendorId VARCHAR, productId VARCHAR, product VARCHAR, shortName VARCHAR, imageUrl VARCHAR, productUrl VARCHAR, publicDetailUrl VARCHAR, reviewCount VARCHAR, starRating VARCHAR, avgRating VARCHAR, mainCategory VARCHAR, mainCategoryId VARCHAR, parentCategoryId VARCHAR, parentCategory VARCHAR, dateFirstVerified VARCHAR, dateLastVerified VARCHAR, intensity VARCHAR, content_hash VARCHAR, batch_name VARCHAR, batch_date DATE, added_dt DATE)"
        self.snowflake_load_command = f"COPY INTO {table_prefix}.BUYERCADDY_FEED_TEMP FROM (SELECT CONCAT('inst-bycd-', $1::string) AS id, $2::string AS companyId, $3::string AS company, $4::string AS companyDomain, $5::string AS industry, $6::string AS city, $7::string AS state, $8::string AS postalCode, $9::string AS country, $10::string AS phone, $11::string AS revenueRange, $12::string AS employeeRange, $13::string AS vendorDomain, $14::string AS vendor, $15::string AS vendorId, $16::string AS productId, $17::string AS product, $18::string AS shortName, $19::string AS imageUrl, $20::string AS productUrl, $21::string AS publicDetailUrl, $22::string AS reviewCount, $23::string AS starRating, $24::string AS avgRating, $25::string AS mainCategory, $26::string AS mainCategoryId, $27::string AS parentCategoryId, $28::string AS parentCategory, $29::string AS dateFirstVerified, $30::string AS dateLastVerified, $31::string AS intensity, MD5_HEX(COALESCE($2::string,'')||COALESCE($3::string,'')||COALESCE($4::string,'')||COALESCE($5::string,'')||COALESCE($6::string,'')||COALESCE($7::string,'')||COALESCE($8::string,'')||COALESCE($9::string,'')||COALESCE($10::string,'')||COALESCE($11::string,'')||COALESCE($12::string,'')||COALESCE($13::string,'')||COALESCE($14::string,'')||COALESCE($15::string,'')||COALESCE($16::string,'')||COALESCE($17::string,'')||COALESCE($18::string,'')||COALESCE($19::string,'')||COALESCE($20::string,'')||COALESCE($21::string,'')||COALESCE($22::string,'')||COALESCE($23::string,'')||COALESCE($24::string,'')||COALESCE($25::string,'')||COALESCE($26::string,'')||COALESCE($27::string,'')||COALESCE($28::string,'')||COALESCE($29::string,'')||COALESCE($31::string,'')) AS content_hash, REGEXP_REPLACE(SPLIT_PART(metadata$filename,'/',2),'\.csv\.gz$','') AS batch_name, CURRENT_DATE() AS batch_date, CURRENT_DATE() AS added_dt FROM @WORKSPACE.s3_datalake/buyer_caddy/) FILE_FORMAT = (type = csv, COMPRESSION = GZIP, skip_header=1, field_optionally_enclosed_by='\"', trim_space=true)"
        self.snowflake_create_temp_v1_command = f"CREATE TABLE IF NOT EXISTS {table_prefix}.BUYER_CADDY_TEMP_v1 (id VARCHAR, companyId VARCHAR, company VARCHAR, companyDomain VARCHAR, industry VARCHAR, city VARCHAR, state VARCHAR, postalCode VARCHAR, country VARCHAR, phone VARCHAR, revenueRange VARCHAR, employeeRange VARCHAR, vendorDomain VARCHAR, vendor VARCHAR, vendorId VARCHAR, productId VARCHAR, product VARCHAR, shortName VARCHAR, imageUrl VARCHAR, productUrl VARCHAR, publicDetailUrl VARCHAR, reviewCount VARCHAR, starRating VARCHAR, avgRating VARCHAR, mainCategory VARCHAR, mainCategoryId VARCHAR, parentCategoryId VARCHAR, parentCategory VARCHAR, dateFirstVerified VARCHAR, dateLastVerified VARCHAR, intensity VARCHAR, content_hash VARCHAR, batch_name VARCHAR, batch_date DATE, added_dt DATE)"
        self.snowflake_create_temp_v2_command = f"CREATE TABLE IF NOT EXISTS {table_prefix}.BUYER_CADDY_TEMP_v2 AS SELECT * FROM {table_prefix}.BUYER_CADDY_TEMP_v1 WHERE 1=0"
        self.snowflake_copy_to_temp_v1_command = f"COPY INTO {table_prefix}.BUYER_CADDY_TEMP_v1 FROM (SELECT CONCAT('inst-bycd-', $1::string) AS id, $2::string AS companyId, $3::string AS company, $4::string AS companyDomain, $5::string AS industry, $6::string AS city, $7::string AS state, $8::string AS postalCode, $9::string AS country, $10::string AS phone, $11::string AS revenueRange, $12::string AS employeeRange, $13::string AS vendorDomain, $14::string AS vendor, $15::string AS vendorId, $16::string AS productId, $17::string AS product, $18::string AS shortName, $19::string AS imageUrl, $20::string AS productUrl, $21::string AS publicDetailUrl, $22::string AS reviewCount, $23::string AS starRating, $24::string AS avgRating, $25::string AS mainCategory, $26::string AS mainCategoryId, $27::string AS parentCategoryId, $28::string AS parentCategory, $29::string AS dateFirstVerified, $30::string AS dateLastVerified, $31::string AS intensity, MD5_HEX(COALESCE($2::string,'')||COALESCE($3::string,'')||COALESCE($4::string,'')||COALESCE($5::string,'')||COALESCE($6::string,'')||COALESCE($7::string,'')||COALESCE($8::string,'')||COALESCE($9::string,'')||COALESCE($10::string,'')||COALESCE($11::string,'')||COALESCE($12::string,'')||COALESCE($13::string,'')||COALESCE($14::string,'')||COALESCE($15::string,'')||COALESCE($16::string,'')||COALESCE($17::string,'')||COALESCE($18::string,'')||COALESCE($19::string,'')||COALESCE($20::string,'')||COALESCE($21::string,'')||COALESCE($22::string,'')||COALESCE($23::string,'')||COALESCE($24::string,'')||COALESCE($25::string,'')||COALESCE($26::string,'')||COALESCE($27::string,'')||COALESCE($28::string,'')||COALESCE($29::string,'')||COALESCE($31::string,'')) AS content_hash, REGEXP_REPLACE(SPLIT_PART(metadata$filename,'/',2),'\.csv\.gz$','') AS batch_name, CURRENT_DATE() AS batch_date, CURRENT_DATE() AS added_dt FROM @WORKSPACE.s3_datalake/buyer_caddy/) FILE_FORMAT = (TYPE = CSV, COMPRESSION = GZIP, SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '\"', TRIM_SPACE = TRUE, ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE)"
        self.snowflake_sample_to_temp_v2_command = f"INSERT INTO {table_prefix}.BUYER_CADDY_TEMP_v2 SELECT * FROM {table_prefix}.BUYER_CADDY_TEMP_v1 SAMPLE (5)"
        self.snowflake_copy_to_final_command = f"INSERT INTO {table_prefix}.BUYERCADDY_FEED_TEMP SELECT * FROM {table_prefix}.BUYER_CADDY_TEMP_v1"
        self.snowflake_create_file_format_command = f"CREATE OR REPLACE FILE FORMAT BUYER_CADDY_CSV_FORMAT TYPE = CSV COMPRESSION = GZIP SKIP_HEADER = 0 PARSE_HEADER = TRUE FIELD_OPTIONALLY_ENCLOSED_BY = '\"' TRIM_SPACE = TRUE ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE REPLACE_INVALID_CHARACTERS = TRUE ENCODING = 'UTF8'"
        self.snowflake_infer_schema_query = f"SELECT COLUMN_NAME FROM TABLE(INFER_SCHEMA(LOCATION => '@WORKSPACE.s3_datalake/buyer_caddy/',FILE_FORMAT => 'BUYER_CADDY_CSV_FORMAT')) ORDER BY ORDER_ID"
        self.snowflake_drop_temp_tables_command = f"DROP TABLE IF EXISTS {table_prefix}.BUYER_CADDY_TEMP_v1; DROP TABLE IF EXISTS {table_prefix}.BUYER_CADDY_TEMP_v2;"

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "feed_id": {"type": "string"},
                "source_name": {"type": "string"},
                "feed_name": {"type": "string"},
                "expand_zip": {"type": "boolean"},
                "ftp_conn_id": {"type": "string"},
                "aws_conn_id": {"type": "string"},
                "ftp_folder": {"type": "string"},
                "lakeneuron_ingestion_config_key": {"type": "string"},
                "poke_interval_in_seconds": {"type": "number"},
                "timeout_in_seconds": {"type": "number"},
                "s3_folder": {"type": "string"},
                "s3_bucket_name": {"type": "string"},
                "s3_overwrite_file": {"type": "boolean"},
                "s3_add_file_datetime_prefix": {"type": "boolean"},
                "schedule": {"type": ["string", "null"]},
                "snowflake_ingester_conn_id": {"type": "string"},
                "snowflake_transformer_conn_id": {"type": "string"},
                "snowflake_load_command": {"type": "string"},
                "snowflake_persist_batch_stats_command": {"type": ["string", "null"]},
                "snowflake_database": {"type": "string"},
                "snowflake_schema": {"type": "string"},
                "snowflake_table_name": {"type": "string"},
                "snowflake_create_table_command": {"type": "string"},
                "snowflake_create_temp_v1_command": {"type": "string"},
                "snowflake_create_temp_v2_command": {"type": "string"},
                "snowflake_create_file_format_command": {"type": "string"},
                "snowflake_infer_schema_query": {"type": "string"},
                "snowflake_copy_to_temp_v1_command": {"type": "string"},
                "snowflake_sample_to_temp_v2_command": {"type": "string"},
                "snowflake_copy_to_final_command": {"type": "string"},
                "snowflake_drop_temp_tables_command": {"type": "string"},
                "snowflake_last_batch_stats_view": {"type": "string"},
                "zip_password": {"type": ["string", "null"]},
                "tags": {"type": "array", "items": {"type": "string"}},
                "notification": {
                    "type": "object",
                    "properties": {"snowflake_conn_id": {"type": ["string", "null"]}},
                    "additionalProperties": {"type": ["string", "null"]},
                },
            },
            "required": [
                "feed_id",
                "source_name",
                "feed_name",
                "expand_zip",
                "ftp_conn_id",
                "aws_conn_id",
                "ftp_folder",
                "lakeneuron_ingestion_config_key",
                "poke_interval_in_seconds",
                "timeout_in_seconds",
                "s3_folder",
                "s3_bucket_name",
                "s3_overwrite_file",
                "s3_add_file_datetime_prefix",
                "snowflake_ingester_conn_id",
                "snowflake_transformer_conn_id",
                "snowflake_load_command",
                "snowflake_database",
                "snowflake_schema",
                "snowflake_table_name",
                "snowflake_create_table_command",
                "snowflake_create_temp_v1_command",
                "snowflake_create_temp_v2_command",
                "snowflake_create_file_format_command",
                "snowflake_infer_schema_query",
                "snowflake_copy_to_temp_v1_command",
                "snowflake_sample_to_temp_v2_command",
                "snowflake_copy_to_final_command",
                "snowflake_drop_temp_tables_command",
                "snowflake_last_batch_stats_view",
            ],
        }

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return {
            "feed_id": "bycd",
            "source_name": "BUYERCADDY",
            "feed_name": "BUYER_CADDY_FEED",
            "expand_zip": True,
            "ftp_conn_id": "sftp_rhetorik",
            "aws_conn_id": "aws_default",
            "ftp_folder": "csv",
            "notification": {
                "teams_webhook_secret": "teams_webhook_secret",
                "snowflake_conn_id": "snowflake_ingester_dev",
            },
            "poke_interval_in_seconds": timedelta(days=1).total_seconds(),
            "timeout_in_seconds": timedelta(days=30).total_seconds(),
            "s3_folder": "buyer_caddy",
            "s3_bucket_name": "rhetorik-datalake-dev",
            "s3_overwrite_file": False,
            "s3_add_file_datetime_prefix": True,
            "snowflake_table_name": "BUYERCADDY_FEED_TEMP",
            "snowflake_database": "RHETORIK_DATALAKE_DEV",
            "snowflake_schema": "BUYERCADDY",
            "snowflake_ingester_conn_id": "snowflake_ingester_default",
            "snowflake_transformer_conn_id": "snowflake_transformer_default",
            "lakeneuron_ingestion_config_key": "lakeneuron_default",
            "schedule": "@monthly",
            "snowflake_persist_batch_stats_command": None,
            "snowflake_last_batch_stats_view": "MONITORING.SIGNALHIRE_LATEST_LINKEDIN_PROFILES_STATS",
            "tags": ["lakeneuron", "ingestion", "monthly"],
            "snowflake_create_table_command": "",
            "snowflake_load_command": "",
            "snowflake_create_temp_v1_command": "",
            "snowflake_create_temp_v2_command": "",
            "snowflake_copy_to_temp_v1_command": "",
            "snowflake_sample_to_temp_v2_command": "",
            "snowflake_copy_to_final_command": "",
            "snowflake_drop_temp_tables_command": "",
            "snowflake_create_file_format_command": "",
            "snowflake_infer_schema_query": "",
        }


@dataclass
class BuyerCaddyDetectionConfig(JSONSchemaConfig):
    feed_id: str
    ftp_conn_id: str
    ftp_folder: str
    poke_interval_in_seconds: float
    timeout_in_seconds: float
    schedule: Optional[str]
    tags: List[str] = field(
        default_factory=lambda: ["lakeneuron", "detection", "monthly"]
    )
    notification: Dict[str, Optional[str]] = field(
        default_factory=lambda: {
            "teams_webhook_secret": None,
            "snowflake_conn_id": None,
        }
    )

    @classmethod
    def get_json_schema(cls) -> Dict:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "feed_id": {"type": "string"},
                "ftp_conn_id": {"type": "string"},
                "ftp_folder": {"type": "string"},
                "poke_interval_in_seconds": {"type": "number"},
                "timeout_in_seconds": {"type": "number"},
                "schedule": {"type": ["string", "null"]},
                "tags": {"type": "array", "items": {"type": "string"}},
                "notification": {
                    "type": "object",
                    "properties": {
                        "teams_webhook_secret": {"type": ["string", "null"]},
                        "snowflake_conn_id": {"type": ["string", "null"]},
                    },
                    "required": ["teams_webhook_secret", "snowflake_conn_id"],
                },
            },
            "required": ["feed_id", "ftp_conn_id", "ftp_folder"],
        }

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return {
            "feed_id": "bycd",
            "ftp_conn_id": "sftp_rhetorik",
            "ftp_folder": "csv",
            "poke_interval_in_seconds": 86400.0,
            "timeout_in_seconds": 2592000.0,
            "schedule": "@monthly",
            "tags": ["lakeneuron", "detection", "monthly"],
            "notification": {"teams_webhook_secret": None, "snowflake_conn_id": None},
        }
