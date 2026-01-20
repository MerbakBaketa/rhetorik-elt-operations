from dataclasses import dataclass, field
from typing import Dict

from rhetorik.config.json_schema_config import JSONSchemaConfig

NOTIFCATION_CONFIG_SCHEMA: Dict = {
    "type": "object",
    "properties": {"ms_teams_conn_id": {"type": "string"}},
}


@dataclass
class NotificationConfig(JSONSchemaConfig):
    ms_teams_conn_id: str

    @classmethod
    def get_json_schema(cls) -> Dict:
        return NOTIFCATION_CONFIG_SCHEMA
