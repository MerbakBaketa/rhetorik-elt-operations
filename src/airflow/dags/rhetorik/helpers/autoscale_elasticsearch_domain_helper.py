import logging
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional

import boto3


class ElasticsearchDomain:
    def __init__(
        self,
        domain_name: str,
        region_name: str,
        stat_to_observe: str,
        metric_name: str,
        period_in_sec: int,
    ):
        self.domain_name: str = domain_name
        self.period_in_sec: int = period_in_sec
        self.stat_to_observe: str = stat_to_observe
        self.metric_name: str = metric_name

        # wanted to add these as static variables but they depend on the instance's domain_name and region_name
        self.es_client = boto3.client("es", region_name=region_name)
        self.cw_client = boto3.client("cloudwatch", region_name=region_name)
        self.sts_client = boto3.client("sts")

    def _get_domain_version(self) -> str:
        domain_settings: Dict[str, Any] = self.es_client.describe_elasticsearch_domain(
            DomainName=self.domain_name
        )
        es_version: Optional[str] = domain_settings.get("DomainStatus", {}).get(
            "ElasticsearchVersion"
        )
        if not (es_version and es_version.strip()):
            raise ValueError(
                f"Elasticsearch domain {self.domain_name} version is unknown"
            )

        return es_version

    def _get_domain_available_instance_types(self) -> List[str]:
        version: str = self._get_domain_version()
        instance_types: Dict[str, Any] = (
            self.es_client.list_elasticsearch_instance_types(
                ElasticsearchVersion=version, DomainName=self.domain_name
            )
        )
        available_instance_types: Optional[List[str]] = instance_types.get(
            "ElasticsearchInstanceTypes"
        )
        if not available_instance_types:
            raise ValueError(
                f"There are no available instance types for elasticsearch domain {self.domain_name}"
            )

        return available_instance_types

    def _get_logged_in_account(self) -> str:
        res: Dict[str, str] = self.sts_client.get_caller_identity()

        account_id: Optional[str] = res.get("Account")
        if not (account_id and account_id.strip()):
            raise ValueError(f"The current AWS account id is unknown")

        return account_id

    def get_domain_status(self, change_id: Optional[int] = None) -> Dict[str, Any]:
        domain_progess: Dict[str, Any] = (
            self.es_client.describe_domain_change_progress(
                DomainName=self.domain_name, ChangeId=change_id
            )
            if change_id is not None
            else self.es_client.describe_domain_change_progress(
                DomainName=self.domain_name
            )
        )
        logging.debug("change_id", change_id)

        status: Optional[str] = domain_progess.get("ChangeProgressStatus", {}).get(
            "Status"
        )
        if not (status and status.strip()):
            raise ValueError(
                f"Elasticsearch domain {self.domain_name} status is unknown"
            )

        progress_stages: List[Dict[str, Any]] = domain_progess.get(
            "ChangeProgressStatus", {}
        ).get("ChangeProgressStages")
        if progress_stages is None:
            raise ValueError(
                f"Elasticsearch domain {self.domain_name} progress stages are unknown"
            )

        return {"status": status, "progress_stages": progress_stages}

    def get_domain_current_instance_type(self) -> str:
        domain_config_settings: Dict[str, Any] = (
            self.es_client.describe_elasticsearch_domain_config(
                DomainName=self.domain_name
            )
        )
        instance_type: Optional[str] = (
            domain_config_settings.get("DomainConfig", {})
            .get("ElasticsearchClusterConfig", {})
            .get("Options", {})
            .get("InstanceType")
        )
        if not (instance_type and instance_type.strip()):
            raise ValueError(
                f"The instance type currently used for nodes in elasticsearch domain {self.domain_name} is unknown"
            )

        return instance_type

    def get_domain_instance_types_by_category(self) -> Optional[List[str]]:
        instance_type_split: List[str] = self.get_domain_current_instance_type().split(
            "."
        )
        available_instance_types: List[str] = (
            self._get_domain_available_instance_types()
        )

        if instance_type_split:
            category_prefix: str = instance_type_split[0]

            instance_types_by_category: List[str] = [
                type
                for type in available_instance_types
                if type.startswith(category_prefix)
            ]
            if instance_types_by_category:
                logging.debug("instance_types_by_category", instance_types_by_category)
                return instance_types_by_category

        return None

    def update_domain(self, config_change: Dict[str, str]) -> str:
        update_response: Dict[str, Any] = (
            self.es_client.update_elasticsearch_domain_config(
                DomainName=self.domain_name, ElasticsearchClusterConfig=config_change
            )
        )
        change_id: Optional[str] = (
            update_response.get("DomainConfig", {})
            .get("ChangeProgressDetails", {})
            .get("ChangeId")
        )
        if not (change_id and change_id.strip()):
            raise ValueError(
                f"The id corresponding to the configuration change made to elasticsearch domain {self.domain_name} is unknown"
            )

        return change_id

    def get_domain_metric_stats(self) -> List[Any]:
        response: Dict[str, Any] = self.cw_client.get_metric_statistics(
            Namespace="AWS/ES",
            MetricName=self.metric_name,
            Dimensions=[
                {"Name": "DomainName", "Value": self.domain_name},
                {"Name": "ClientId", "Value": self._get_logged_in_account()},
            ],
            StartTime=datetime.utcnow() - timedelta(seconds=self.period_in_sec),
            EndTime=datetime.utcnow(),
            Period=self.period_in_sec,
            Statistics=[self.stat_to_observe.capitalize()],
        )

        datapoints: Optional[List[Any]] = response.get("Datapoints")
        if not datapoints:
            raise ValueError(
                f"The CPU utilization for elasticsearch domain {self.domain_name} over the last {self.period_in_sec} seconds is unknown"
            )

        return datapoints


class TaskIds(Enum):
    DO_NOT_UPDATE = "do_not_update_cluster_at_this_time"
    GET_CPU_STATS = "get_cpu_stats_over_last_period"
    UPDATE_CLUSTER = "update_cluster_capacity"
    CONFIG_CHANGE_IN_PROGRESS = "cluster_config_change_in_progress"
    CHECK_CLUSTER_STATUS = "check_elasticsearch_status"


class ScaleDirection(Enum):
    INCREASE = "increase"
    DECREASE = "decrease"
    SCALE_DIRECTION = "scale_direction"
