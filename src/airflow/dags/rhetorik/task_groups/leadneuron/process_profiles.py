from airflow.decorators import task, task_group
from airflow.models.baseoperator import BaseOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import SourceConfig
from rhetorik.config.leadneuron_profile import (
    LNProfilePublisherConfig,
    LNProfileSourceConfig,
)
from rhetorik.helpers.ml_microservices.constants import MLMicroservices
from rhetorik.operators.default_dbt_macro_operator import DbtMacroConfigOperator
from rhetorik.operators.default_dbt_task_group import (
    DbtModelConfigTaskGroup,
    create_dbt_model_sequence,
)
from rhetorik.task_groups.check_snowflake_table_condition_task_group import (
    get_check_snowflake_table_condition_task_group,
)
from rhetorik.task_groups.leadneuron.processing import _get_dc_microservices_tasks
from rhetorik.task_groups.ml_task_group_catalogue import get_ml_microservice_task_group
from utils.build_notify_on_failure import build_custom_notify_on_failure


def run_source_processing(
    source_config: LNProfileSourceConfig,
    snowflake_conn_id: str,
    dc_microservice_config_key: str,
    ml_microservice_config_key: str,
    dbt_config: SourceConfig,
):
    with TaskGroup(
        group_id=f"process_{source_config.source_name}"
    ) as task_group_source:
        start = EmptyOperator(task_id="start")
        macros: dict = dbt_config.macros
        models: dict = dbt_config.models

        @task.branch()
        def should_fill_pit(params=None):
            if params["should_fill_pit"]:
                return [
                    f"process_{source_config.source_name}.fill_{source_config.source_name}_pit_table"
                ]
            return [
                f"process_{source_config.source_name}.check_{source_config.source_name}_pit_count.get_input_table_count"
            ]

        fill_pit_confirmation = should_fill_pit()

        fill_pit_table = DbtMacroConfigOperator(
            task_id=f"fill_{source_config.source_name}_pit_table",
            macro_config=macros["fill_pit"],
        )

        validate_email_macro = macros.get("validate_email_processing", None)
        if validate_email_macro:
            validate_email_check = DbtMacroConfigOperator(
                task_id=f"valide_email_{source_config.source_name}_processing",
                macro_config=macros["validate_email_processing"],
                on_failure_callback=build_custom_notify_on_failure(
                    macros["validate_email_processing"].args["webhook_urls_expression"]
                ),
            )
        else:
            validate_email_check = EmptyOperator(
                task_id=f"skipped_valide_email_{source_config.source_name}_processing",
                trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            )

        email_discrepancy__processing = macros.get("email_discrepancy__processing")
        if email_discrepancy__processing:
            email_discrepancy_running = DbtMacroConfigOperator(
                task_id=f"email_discrepancy_{source_config.source_name}_processing",
                macro_config=macros["email_discrepancy__processing"],
                on_failure_callback=build_custom_notify_on_failure(
                    email_discrepancy__processing.args["webhook_expression"]
                ),
            )
        else:
            email_discrepancy_running = EmptyOperator(
                task_id=f"skipped_email_discrepancy_{source_config.source_name}_processing",
                trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            )

        ensure_pit_table_nonempty = get_check_snowflake_table_condition_task_group(
            snowflake_conn_id=snowflake_conn_id,
            table_query=source_config.pit_table_query,
            task_group_id=f"check_{source_config.source_name}_pit_count",
            variable_key=f"{source_config.source_name}_pit_count",
            ignore_downstream_trigger_rules=False,
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )

        fill_logs = DbtMacroConfigOperator(
            task_id="fill_logs",
            macro_config=macros["fill_logs"],
        )

        prepare_dc_microservices_input = DbtModelConfigTaskGroup(
            group_id=f"{source_config.source_name}_prepare_dc_microservices_input",
            model_config=models["prepare_dc_microservices"],
        )

        @task_group
        def datascience_processing():
            @task_group
            def feed_profile_to_datascience_skill():

                datascience_skill_input = macros.get(
                    "feed_profile_texts_to_datascience_skill"
                )

                if datascience_skill_input is None:
                    return EmptyOperator(
                        task_id=f"skip_{source_config.source_name}_feed_to_datascience"
                    )

                return DbtMacroConfigOperator(
                    task_id=f"{source_config.source_name}_feed_to_datascience_skill",
                    macro_config=datascience_skill_input,
                )

            @task_group
            def feed_job_titles_to_datascience_roc():
                job_titles_input = models.get("job_titles_input_datascience")

                if job_titles_input is None:
                    return EmptyOperator(
                        task_id=f"skip_{source_config.source_name}_jbt_process"
                    )

                prepare_job_titles_input = DbtModelConfigTaskGroup(
                    group_id=f"{source_config.source_name}_jbt_process",
                    model_config=job_titles_input,
                )

                insert_into_datascience = DbtMacroConfigOperator(
                    task_id=f"fill_{source_config.source_name}_pit_table",
                    macro_config=macros["insert_job_titles_datascience"],
                )

                prepare_job_titles_input >> insert_into_datascience

            feed_profile_to_datascience_skill()
            feed_job_titles_to_datascience_roc()

        run_dc_microservices = _get_dc_microservices_tasks(
            dc_microservice_items=source_config.dc_microservices,
            dc_microservice_config_key=dc_microservice_config_key,
        )

        wait_for_dc_microservices = EmptyOperator(
            task_id=f"wait_for_{source_config.source_name}_ms",
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )

        age_process_model = models.get("age_process")
        if age_process_model is None:
            process_age = EmptyOperator(
                task_id=f"skip_{source_config.source_name}_age_process"
            )
        else:
            process_age = DbtModelConfigTaskGroup(
                group_id=f"{source_config.source_name}_age_process",
                model_config=age_process_model,
            )

        run_ml_microservices = [
            get_ml_microservice_task_group(
                task_group_key=MLMicroservices[task_group_config.microservice_id],
                task_group_id=f"run_{task_group_config.batch_prefix}",
                batch_prefix=task_group_config.batch_prefix,
                input_table_query=task_group_config.input_table_query,
                input_table_name=task_group_config.input_table_name,
                transform_job_prefix=task_group_config.transform_job_prefix,
                ml_microservice_config_key=ml_microservice_config_key,
                sagemaker_config=task_group_config.sagemaker_config,
            )
            for task_group_config in source_config.ml_microservices
        ]
        # This "always success" task group ensures that the branch can be skipped if "fill pit" is empty,
        # allowing the use of the NONE_FAILED_MIN_ONE_SUCCESS trigger rule, ensuring proper branching behavior.
        run_ml_microservices.append(EmptyOperator(task_id="ml_ms_always_success"))

        wait_for_ml_microservices = EmptyOperator(
            task_id="wait_for_ml_microservices",
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )

        contact_and_url_process = DbtModelConfigTaskGroup(
            group_id=f"{source_config.source_name}_contact_and_url_task",
            model_config=models["contact_and_url_process"],
        )

        profile_info_process = DbtModelConfigTaskGroup(
            group_id=f"{source_config.source_name}_profile_info_task",
            model_config=models["profile_info_process"],
        )

        profile_data_process = DbtModelConfigTaskGroup(
            group_id=f"{source_config.source_name}_profile_data_task",
            model_config=models["profile_data_process"],
        )

        resume_data_models = models.get("resume_data_process")
        if resume_data_models is None:
            resume_data_process = EmptyOperator(
                task_id=f"skip_{source_config.source_name}_resume_data_task"
            )
        else:
            resume_data_process = DbtModelConfigTaskGroup(
                group_id=f"{source_config.source_name}_resume_data_task",
                model_config=resume_data_models,
            )

        pit_processed_model = DbtModelConfigTaskGroup(
            group_id=f"{source_config.source_name}_profile_processed",
            model_config=models["profile_pit_processed"],
        )

        feed_processing = DbtMacroConfigOperator(
            task_id=f"{source_config.source_name}_complete_feed_processing",
            macro_config=macros["feed_processing"],
        )

        insert_new_rejected_social_links_to_rejected_table = DbtMacroConfigOperator(
            task_id=f"insert_{source_config.source_name}_profile_urls_social_rejected_to_reference_table",
            macro_config=macros["insert_social_rejected"],
        )

        track_failed_last_seen_date = DbtMacroConfigOperator(
            task_id=f"operate_on_{source_config.source_name}_profile_all_time_table",
            macro_config=macros["track_failed_last_seen_date"],
        )

        (
            start
            >> fill_pit_confirmation
            >> fill_pit_table
            >> ensure_pit_table_nonempty
            >> fill_logs
            >> validate_email_check
            >> prepare_dc_microservices_input
            >> run_dc_microservices
            >> wait_for_dc_microservices
            >> process_age
            >> profile_info_process
            >> run_ml_microservices
            >> wait_for_ml_microservices
            >> contact_and_url_process
            >> profile_data_process
            >> resume_data_process
            >> pit_processed_model
            >> email_discrepancy_running
            >> feed_processing
            >> insert_new_rejected_social_links_to_rejected_table
            >> track_failed_last_seen_date
        )

        fill_pit_confirmation >> ensure_pit_table_nonempty
        prepare_dc_microservices_input >> datascience_processing()

        return task_group_source


@task_group(group_id="assemble_profiles")
def assemble_ln_profiles(
    dbt_config: SourceConfig,
    should_fill_pit=True,
):
    macros: dict = dbt_config.macros
    models: dict = dbt_config.models

    fill_profile_run = DbtMacroConfigOperator(
        task_id="fill_ln_profile_pit_table",
        macro_config=macros["fill_pit"],
    )

    @task_group
    def process_profile_rep_id():
        insert_rep_id_related_first_step = DbtMacroConfigOperator(
            task_id="insert_rep_id_related_first_step",
            macro_config=macros["insert_rep_id_related"],
        )
        process_profile_rep_ids = DbtMacroConfigOperator(
            task_id="process_profile_rep_ids",
            macro_config=macros["process_profile_rep_ids"],
        )

        insert_rep_id_related_second_step = DbtMacroConfigOperator(
            task_id="insert_rep_id_related_second_step",
            macro_config=macros["insert_rep_id_related"],
        )
        (
            insert_rep_id_related_first_step
            >> process_profile_rep_ids
            >> insert_rep_id_related_second_step
        )

    process_profile_rep_ids = process_profile_rep_id()

    @task_group
    def profile_linkage():
        profile_to_company_wh_execute = DbtModelConfigTaskGroup(
            group_id="ln_wh_microservices_pcl_archive_to_remove",
            model_config=models["profile_to_company_wh"],
        )

        remove_obsolete = DbtMacroConfigOperator(
            task_id="remove_obsolete_pcl_records",
            macro_config=macros["remove_obsolete"],
        )

        merge_to_wh = DbtMacroConfigOperator(
            task_id="merge_to_wh_microservices_mrrt", macro_config=macros["merge_to_wh"]
        )
        profile_to_company_wh_execute >> remove_obsolete >> merge_to_wh

    profile_to_company_linkage = profile_linkage()

    wait_for_rep_id = EmptyOperator(task_id="_wait_for_rep_id")

    assemble_profile_partner = create_dbt_model_sequence(
        group_id="assemble_ln_profile_partner",
        models=models["ln_profile_assemble_partner"],
    )

    post_assembled_profile_partner = create_dbt_model_sequence(
        group_id="post_assembled_profile_partner",
        models=models["post_assembled_profile_partner"],
    )

    first_task = (
        fill_profile_run >> [*process_profile_rep_ids, *profile_to_company_linkage]
        if should_fill_pit
        else [*process_profile_rep_ids, *profile_to_company_linkage]
    )

    first_task >> wait_for_rep_id
    (wait_for_rep_id >> assemble_profile_partner >> post_assembled_profile_partner)


def launch_publish_dag(publish_config: LNProfilePublisherConfig) -> BaseOperator:
    trigger_dag = TriggerDagRunOperator(
        task_id=f"publish_{publish_config.publisher_name}",
        trigger_dag_id=publish_config.trigger_dag_id,
        wait_for_completion=False,
    )

    return trigger_dag
