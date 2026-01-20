def build_custom_notify_on_failure(webhook_urls):
    def notify_on_failure(context):
        import os
        import re

        import requests

        task_instance = context["task_instance"]
        task_id = task_instance.task_id
        dag_id = context["dag"].dag_id
        execution_date = context["execution_date"]
        log_url = task_instance.log_url
        exception = context.get("exception", "Unknown error")
        log_base = "/usr/local/airflow/logs"
        execution_date = task_instance.execution_date.isoformat()
        try_number = task_instance.try_number
        log_path = os.path.join(
            log_base, dag_id, task_id, execution_date, f"{try_number}.log"
        )

        errors = [
            {
                "pattern": r"❌ Critical: .+",
                "color": "FF0000",
                "activityTitle": "❌ Critical error task",
            },
            {
                "pattern": r"❌ Error: .+",
                "color": "FF0000",
                "activityTitle": "❌ Error task",
            },
            {
                "pattern": r"❌ Alert: .+",
                "color": "FF0000",
                "activityTitle": "❌ Alert task",
            },
            {
                "pattern": r"⚠️ Warning: .+",
                "color": "FFE599",
                "activityTitle": "⚠️ Warning task",
            },
        ]

        alert_message = "⚠️ Unknown error. No explicit alert message found."
        theme_color = "FF0000"
        activity_title = "❌ Failed task"

        if os.path.exists(log_path):
            try:
                with open(log_path, "r") as f:
                    logs = f.read()

                for error in errors:
                    match = re.search(error.get("pattern"), logs)
                    if match:
                        alert_message = match.group(0)
                        theme_color = error.get("color")
                        activity_title = error.get("activityTitle")

            except Exception as e:
                alert_message += f"(Error reading logs: {e})"

        for url in webhook_urls:
            payload = {
                "@type": "MessageCard",
                "@context": "http://schema.org/extensions",
                "summary": f"Error in the task {task_id}",
                "themeColor": theme_color,
                "sections": [
                    {
                        "activityTitle": f"{activity_title} : {task_id}",
                        "facts": [
                            {"name": "DAG", "value": dag_id},
                            {"name": "Date", "value": str(execution_date)},
                            {"name": "Exception", "value": str(exception)},
                            {"name": "Message", "value": str(alert_message)},
                            {"name": "Logs", "value": f"[View logs]({log_url})"},
                        ],
                        "markdown": True,
                    }
                ],
            }
            try:
                requests.post(url, json=payload)
            except Exception as e:
                print(f"Teams alert sending error : {e}")

    return notify_on_failure
