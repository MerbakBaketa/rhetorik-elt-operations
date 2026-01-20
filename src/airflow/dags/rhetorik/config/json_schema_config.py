from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Dict, Optional

from dacite import from_dict
from rhetorik.helpers.config_helper import (
    get_config_from_variable,
    get_config_from_variable_yaml,
)


class JSONSchemaConfig(ABC):
    @classmethod
    @abstractmethod
    def get_json_schema(cls) -> Dict:
        pass

    @classmethod
    def get_default_json(cls) -> Optional[Dict]:
        return None

    @classmethod
    def load_from_variable(
        cls, variable_name: str, default_config: Optional[dict] = None
    ):
        return from_dict(
            data_class=cls,
            data=get_config_from_variable(
                variable_name=variable_name,
                config_schema=cls.get_json_schema(),
                default_config=default_config or cls.get_default_json(),
            ),
        )

    @classmethod
    def load_from_variable_yaml(cls, variable_name: str):
        return get_config_from_variable_yaml(variable_name=variable_name)
