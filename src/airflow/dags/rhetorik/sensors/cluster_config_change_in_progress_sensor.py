import json
import logging
from datetime import timedelta
from typing import Any, Dict, List, Optional

from airflow.sensors.base import BaseSensorOperator
from airflow.triggers.temporal import TimeDeltaTrigger
from rhetorik.helpers.autoscale_elasticsearch_domain_helper import ElasticsearchDomain
from rhetorik.operators.ms_teams_webhook_operator import on_success


class WaitingOnClusterConfigChange(BaseSensorOperator):
    def __init__(self, domain_to_scale: ElasticsearchDomain, **kwargs):
        super().__init__(**kwargs)
        self.domain_to_scale = domain_to_scale

    def execute(self, context: Dict, event=None):
        try:
            cluster_change_config_json: Optional[str] = context["ti"].xcom_pull(
                key="cluster_change_config"
            )

            cluster_change_config: Optional[Dict[str, Any]] = (
                None
                if cluster_change_config_json is None
                else json.loads(cluster_change_config_json)
            )

            change_id: Optional[int] = (
                cluster_change_config.get("change_id")
                if cluster_change_config is not None
                else None
            )
            domain_progress = self.domain_to_scale.get_domain_status(change_id)

            status: str = domain_progress["status"]
            progress_stages: List[Dict[str, Any]] = domain_progress["progress_stages"]

            if status == "COMPLETED":
                logging.info(
                    f"Cluster {self.domain_to_scale.domain_name} successfully completed its configuration update!"
                )
                _send_teams_notfication(
                    self.domain_to_scale,
                    progress_stages,
                    cluster_change_config,
                    context,
                )
                return
            else:
                logging.info(
                    f"Cluster {self.domain_to_scale.domain_name} is still in status {status}. Will check again in 2 minutes. Here is the step-by-step progress:\n"
                )
                for progress in progress_stages:
                    logging.debug(
                        f"{json.dumps(progress, indent=4, sort_keys=True, default=str)}\n"
                    )

                self.defer(
                    trigger=TimeDeltaTrigger(timedelta(seconds=120)),
                    method_name="execute",
                    timeout=timedelta(hours=10),
                )
        except Exception as e:
            logging.exception(e)


def _send_teams_notfication(
    domain_to_scale: ElasticsearchDomain,
    progress_stages: List[Dict[str, Any]],
    cluster_change_config: Optional[Dict[str, str]],
    context: dict,
):
    cluster_change_start_time = (
        cluster_change_config.get("start_time")
        if cluster_change_config is not None
        else None
    )
    cluster_change_end_time = (
        progress_stages[-1].get("LastUpdated")
        if cluster_change_config is not None
        else None
    )

    start_time = (
        f'that started on {cluster_change_start_time.split(".")[0]} UTC'
        if cluster_change_start_time is not None
        else ""
    )
    end_time = (
        f'on {cluster_change_end_time.strftime("%Y-%m-%d at %H:%M:%S UTC")}'
        if cluster_change_end_time is not None
        else ""
    )

    prev_instance_type = (
        f"from '{cluster_change_config.get('prev_instance_type')}'"
        if cluster_change_config is not None
        else ""
    )
    new_instance_type = (
        f"to '{cluster_change_config.get('new_instance_type')}'"
        if cluster_change_config is not None
        else ""
    )

    message: str = (
        f"The change to the elasticsearch domain `{domain_to_scale.domain_name}`'s configuration {start_time} to change the cluster's instance type `{prev_instance_type}` `{new_instance_type}` completeled successfully {end_time}"
    )
    on_success(context, message)
