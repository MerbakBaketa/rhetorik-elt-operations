from typing import Dict, List, Optional, Union

import yaml
from airflow.models import Variable
from pydantic import BaseModel


class MacroManualConfig(BaseModel):
    name: str
    args: Optional[Dict[str, Union[bool, str, List[str]]]] = None
    flags: Optional[Dict[str, Union[bool, str, List[str]]]] = None


class ModelManualConfig(BaseModel):
    name: str
    flags: Optional[Dict[str, Union[bool, str, List[str]]]] = None


class DbtManualConfig(BaseModel):
    models: List[ModelManualConfig]
    macros: List[MacroManualConfig]

    @classmethod
    def load_from_variable(cls, variable_name: str) -> "DbtManualConfig":
        """
        Load DbtManualConfig from an Airflow variable containing YAML configuration.

        Args:
            variable_name: The name of the Airflow variable containing the YAML config

        Returns:
            DbtManualConfig: The loaded configuration

        Raises:
            ValueError: If the variable doesn't exist or contains invalid YAML
        """
        try:
            yaml_config_str = Variable.get(variable_name)
            raw_config = yaml.safe_load(yaml_config_str)
            return cls(**raw_config)
        except Exception as e:
            raise ValueError(
                f"Failed to load DbtConfig from variable '{variable_name}': {str(e)}"
            )
