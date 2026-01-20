import os

try:
    from cosmos import ProfileConfig
    from cosmos.profiles import SnowflakePrivateKeyPemProfileMapping
    COSMOS_AVAILABLE = True
except ImportError:
    # Fallback for testing environments where cosmos may not be available
    ProfileConfig = None
    SnowflakePrivateKeyPemProfileMapping = None
    COSMOS_AVAILABLE = False

# Get target from environment variable
target_name = os.getenv("DBT_TARGET", "dev").lower()
schema_name = os.getenv("DBT_SCHEMA", "workspace").upper()

if COSMOS_AVAILABLE:
    profile_config = ProfileConfig(
        profile_name="lakeneuron",
        target_name=target_name,
        profile_mapping=SnowflakePrivateKeyPemProfileMapping(
            conn_id="snowflake_data_transformer", profile_args={"schema": schema_name}
        ),
    )
else:
    # Fallback configuration for testing
    profile_config = None
