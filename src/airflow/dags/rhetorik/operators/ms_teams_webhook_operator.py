import logging
from datetime import datetime
from typing import Optional

from airflow.models.variable import Variable
from airflow.providers.http.operators.http import SimpleHttpOperator
from rhetorik.hooks.ms_teams_webhook_hook import MSTeamsWebhookHook


class MSTeamsWebhookOperator(SimpleHttpOperator):
    template_fields = ("message", "subtitle")

    def __init__(
        self,
        ms_teams_conn_id=None,
        webhook_token=None,
        message="",
        subtitle="",
        button_text="",
        button_url="",
        theme_color="00FF00",
        proxy=None,
        *args,
        **kwargs,
    ):
        super(MSTeamsWebhookOperator, self).__init__(
            endpoint=webhook_token, *args, **kwargs
        )
        self.ms_teams_conn_id = ms_teams_conn_id
        self.webhook_token = webhook_token
        self.message = message
        self.subtitle = subtitle
        self.button_text = button_text
        self.button_url = button_url
        self.theme_color = theme_color
        self.proxy = proxy
        self.hook = None

    def execute(self, context):
        self.hook = MSTeamsWebhookHook(
            self.ms_teams_conn_id,
            self.webhook_token,
            self.message,
            self.subtitle,
            self.button_text,
            self.button_url,
            self.theme_color,
            self.proxy,
        )
        self.hook.execute()
        logging.info("Webhook request sent to MS Teams")


def __get_airflow_log_url(context: dict) -> str:
    dag_id: str = context["dag_run"].dag_id
    task_id: str = context["task_instance"].task_id
    timestamp: datetime = context["ts"]
    airflow_base_url: str = Variable.get("airflow_environment_base_url")
    return f"{airflow_base_url}/log?dag_id={dag_id}&task_id={task_id}&execution_date={timestamp}"


def on_failure(context: dict, message: Optional[str] = None):
    dag_id: str = context["dag_run"].dag_id
    task_id: str = context["task_instance"].task_id
    ms_teams_conn_id: str = context["dag"].default_args["ms_teams_conn_id"]

    teams_notification = MSTeamsWebhookOperator(
        task_id="msteams_notify_failure",
        trigger_rule="all_done",
        message=f"`{dag_id}` has failed on task: `{task_id}`.\n\n{message or ''}",
        button_text="View log",
        button_url=__get_airflow_log_url(context),
        theme_color="FF0000",
        ms_teams_conn_id=ms_teams_conn_id,
    )
    teams_notification.execute(context)


def on_success(context: dict, message: Optional[str] = None):
    dag_id: str = context["dag_run"].dag_id
    task_id: str = context["task_instance"].task_id
    ms_teams_conn_id: str = context["dag"].default_args["ms_teams_conn_id"]

    teams_notification = MSTeamsWebhookOperator(
        task_id="msteams_notify_failure",
        trigger_rule="all_done",
        message=f"`{dag_id}` has succeeded on task: `{task_id}`.\n\n{message or ''}",
        button_text="View log",
        button_url=__get_airflow_log_url(context),
        theme_color="#39C16C",
        ms_teams_conn_id=ms_teams_conn_id,
    )

    teams_notification.execute(context)
