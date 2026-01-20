from typing import Dict, List, Optional, Union

import yaml
from airflow.models import Variable
from pydantic import BaseModel


class ModelConfig(BaseModel):
    """Configuration for a dbt model."""

    select: List[str]


class MacroConfig(BaseModel):
    name: str
    entity: Optional[str] = None
    args: Optional[Dict[str, Union[bool, int, str, List[str]]]] = None


class ManuallyJobConfig(BaseModel):
    name: str
    type_job: str
    select: Optional[List[str]] = None
    args: Optional[Dict[str, Union[bool, int, str, List[str]]]] = None


class SourceConfig(BaseModel):
    macros: Optional[Dict[str, Union[MacroConfig, List[MacroConfig]]]] = None
    models: Optional[Dict[str, ModelConfig]] = None
    manually_jobs: Optional[List[ManuallyJobConfig]] = None


class DbtConfig(BaseModel):
    sources: Dict[str, SourceConfig]

    @classmethod
    def load_from_variable(cls, variable_name: str) -> "DbtConfig":
        """
        Load DbtConfig from an Airflow variable containing YAML configuration.

        Args:
            variable_name: The name of the Airflow variable containing the YAML config

        Returns:
            DbtConfig: The loaded configuration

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
