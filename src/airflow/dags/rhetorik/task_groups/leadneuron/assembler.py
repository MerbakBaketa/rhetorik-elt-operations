from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from rhetorik.config.dbt_config import SourceConfig
from rhetorik.operators.default_dbt_macro_operator import (
    DbtMacroConfigOperator,
    create_dbt_macro_sequence,
)
from rhetorik.operators.default_dbt_task_group import (
    DbtModelConfigTaskGroup,
    create_dbt_model_sequence,
)


def produce_assembler_channel_task_group(
    assembler_name: str, dbt_config: SourceConfig
) -> TaskGroup:
    macros = dbt_config.macros
    models = dbt_config.models

    with TaskGroup(group_id=assembler_name) as task_group_channel:
        ensure_none_failed = EmptyOperator(
            task_id=f"ensure_none_failed_{assembler_name}",
            trigger_rule=TriggerRule.NONE_FAILED,
        )

        process_assemble = create_dbt_model_sequence(
            group_id=f"process_{assembler_name}",
            models=models["process_assemble"],
        )

        merge_assembled = create_dbt_macro_sequence(
            group_id=f"merge_assembled_{assembler_name}",
            macros=macros["merge_assembled"],
        )

        pre_assemble_model = DbtModelConfigTaskGroup(
            group_id=f"process_pre_{assembler_name}",
            model_config=models["merge_assembled"],
        )

        (
            ensure_none_failed
            >> process_assemble
            >> merge_assembled
            >> pre_assemble_model
        )

        macro_update_office_count = macros.get("update_office_count")
        if macro_update_office_count:
            update_office_count = DbtMacroConfigOperator(
                task_id=f"process_{assembler_name}_{macro_update_office_count.entity}",
                macro_config=macro_update_office_count,
            )
            pre_assemble_model >> update_office_count

    return task_group_channel


def produce_assembler_task_group(
    assembler_name: str, dbt_config: SourceConfig
) -> TaskGroup:
    macros = dbt_config.macros

    assembler_group = f"assemble_{assembler_name}"
    with TaskGroup(group_id=assembler_group) as task_group_assembler:
        fill_assembler_pit = DbtMacroConfigOperator(
            task_id=f"fill_{assembler_name}_pit_table",
            macro_config=macros["fill_pit"],
        )

        rep_ids_macros = macros.get("process_rep_ids")
        if rep_ids_macros is None:
            process_rep_ids = EmptyOperator(
                task_id=f"skip_process_rep_ids_{assembler_name}"
            )
        else:
            process_rep_ids = create_dbt_macro_sequence(
                group_id=f"process_rep_ids_{assembler_name}",
                macros=rep_ids_macros,
            )

        assembler_task_group = produce_assembler_channel_task_group(
            assembler_name=assembler_name,
            dbt_config=dbt_config,
        )

        (fill_assembler_pit >> process_rep_ids >> assembler_task_group)

    return task_group_assembler
