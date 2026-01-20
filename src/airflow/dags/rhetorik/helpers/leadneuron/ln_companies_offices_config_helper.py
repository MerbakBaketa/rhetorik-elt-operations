from rhetorik.datalake.dbt_jobs import G5kDbtJobs, InfobelDbtJobs, RampedUpDbtJobs
from rhetorik.datalake.intermediates import (
    G5kIntermediates,
    InfobelIntermediates,
    RampedUpIntermediates,
)
from rhetorik.datalake.stages import G5kStages, InfobelStages, RampedUpStages
from rhetorik.helpers.datacliniq_microservices.constants import DatacliniqMicroservices
from rhetorik.helpers.leadneuron.constants import LeadneuronGroupIds
from rhetorik.helpers.leadneuron.leadneuron_config_helper import (
    LeadNeuronConfigurationProvider,
)


class RampedUpCompaniesConfig(LeadNeuronConfigurationProvider):
    def get_group_id(self) -> str:
        return LeadneuronGroupIds.RUN_RAMPEDUP_COMPLETE_PROCESSING

    def get_configuration(self, config: dict) -> dict:
        return {
            "check_for_new_records_query": f"select max(added_dt) as added_dt "
            f"from {config['rampedup_schema']}.{RampedUpStages.LATEST_COMPANIES} "
            f"union all "
            f"select max(added_dt) as added_dt "
            f"from {config['rampedup_schema']}.{RampedUpStages.LATEST_TECHNOS}",
            "sensor_state_key": "ln_rampedup_companies_and_offices_last_poke",
            "dc_microservices": {
                DatacliniqMicroservices.PNN: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_PNN,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.PHONE_NUMBER_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_PNN,
                },
                DatacliniqMicroservices.CNN: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_CNN,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.COMPANY_NAME_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_CNN,
                },
                DatacliniqMicroservices.UNP: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_UNP,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.URL_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_UNP,
                },
                DatacliniqMicroservices.DOD: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_DOD,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.DOMAIN_OUTLIER_DETECTION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_DOD,
                    "dependencies": [
                        DatacliniqMicroservices.CNN,
                        DatacliniqMicroservices.UNP,
                    ],
                },
                DatacliniqMicroservices.POD: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_POD,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.PHONE_OUTLIER_DETECTION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_POD,
                    "dependencies": [
                        DatacliniqMicroservices.CNN,
                        DatacliniqMicroservices.PNN,
                    ],
                },
                DatacliniqMicroservices.APAR: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_APAR,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.ADDRESS_PARSER_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_APAR,
                },
                DatacliniqMicroservices.LN: {
                    "batch_prefix": LeadneuronGroupIds.RAMPEDUP_RUN_DC_LN,
                    "input_table_query": f"select input "
                    f"from {config['rampedup_schema']}.{RampedUpIntermediates.DataCliniq.LOCATION_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.RAMPEDUP_RUN_DC_LN,
                    "dependencies": [DatacliniqMicroservices.APAR],
                },
            },
            "prepare_dc_microservices_input_job": {
                "job_id": config["rampedup_prepare_dc_microservices_input_job_id"],
                "job_name": RampedUpDbtJobs.PREPARE_DC_MICROSERVICES_INPUT,
            },
            "process_entities_job": {
                "job_id": config["rampedup_process_companies_and_offices"],
                "job_name": RampedUpDbtJobs.PROCESS_ENTITIES,
            },
        }


class InfobelCompaniesConfig(LeadNeuronConfigurationProvider):
    def get_group_id(self) -> str:
        return LeadneuronGroupIds.RUN_INFOBEL_COMPLETE_PROCESSING

    def get_configuration(self, config: dict) -> dict:
        return {
            "check_for_new_records_query": f"select max(added_dt) as added_dt "
            f"from {config['infobel_schema']}.{InfobelStages.LATEST_COMPANIES}",
            "sensor_state_key": "ln_infobel_companies_and_offices_last_poke",
            "dc_microservices": {
                DatacliniqMicroservices.PNN: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_PNN,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.PHONE_NUMBER_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_PNN,
                },
                DatacliniqMicroservices.CNN: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_CNN,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.COMPANY_NAME_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_CNN,
                },
                DatacliniqMicroservices.UNP: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_UNP,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.URL_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_UNP,
                },
                DatacliniqMicroservices.DOD: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_DOD,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.DOMAIN_OUTLIER_DETECTION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_DOD,
                    "dependencies": [
                        DatacliniqMicroservices.CNN,
                        DatacliniqMicroservices.UNP,
                    ],
                },
                DatacliniqMicroservices.POD: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_POD,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.PHONE_OUTLIER_DETECTION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_POD,
                    "dependencies": [
                        DatacliniqMicroservices.CNN,
                        DatacliniqMicroservices.PNN,
                    ],
                },
                DatacliniqMicroservices.APAR: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_APAR,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.ADDRESS_PARSER_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_APAR,
                },
                DatacliniqMicroservices.LN: {
                    "batch_prefix": LeadneuronGroupIds.INFOBEL_RUN_DC_LN,
                    "input_table_query": f"select input "
                    f"from {config['infobel_schema']}.{InfobelIntermediates.DataCliniq.LOCATION_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.INFOBEL_RUN_DC_LN,
                    "dependencies": [DatacliniqMicroservices.APAR],
                },
            },
            "prepare_dc_microservices_input_job": {
                "job_id": config["infobel_prepare_dc_microservices_input_job_id"],
                "job_name": f"{InfobelDbtJobs.PREPARE_DC_MICROSERVICES_INPUT}",
            },
            "process_entities_job": {
                "job_id": config["infobel_process_companies_and_offices"],
                "job_name": f"{InfobelDbtJobs.PROCESS_ENTITIES}",
            },
        }


class G5kCompaniesConfig(LeadNeuronConfigurationProvider):
    def get_group_id(self) -> str:
        return LeadneuronGroupIds.RUN_G5K_COMPLETE_PROCESSING

    def get_configuration(self, config: dict) -> dict:
        return {
            "check_for_new_records_query": f"select max(added_dt) as added_dt "
            f"from {config['g5k_schema']}.{G5kStages.LATEST_COMPANIES}",
            "sensor_state_key": "ln_g5k_companies_and_offices_last_poke",
            "dc_microservices": {
                DatacliniqMicroservices.PNN: {
                    "batch_prefix": LeadneuronGroupIds.G5K_RUN_DC_PNN,
                    "input_table_query": f"select input "
                    f"from {config['g5k_schema']}.{G5kIntermediates.DataCliniq.PHONE_NUMBER_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.G5K_RUN_DC_PNN,
                },
                DatacliniqMicroservices.CNN: {
                    "batch_prefix": LeadneuronGroupIds.G5K_RUN_DC_CNN,
                    "input_table_query": f"select input "
                    f"from {config['g5k_schema']}.{G5kIntermediates.DataCliniq.COMPANY_NAME_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.G5K_RUN_DC_CNN,
                },
                DatacliniqMicroservices.UNP: {
                    "batch_prefix": LeadneuronGroupIds.G5K_RUN_DC_UNP,
                    "input_table_query": f"select input "
                    f"from {config['g5k_schema']}.{G5kIntermediates.DataCliniq.URL_NORMALIZATION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.G5K_RUN_DC_UNP,
                },
                DatacliniqMicroservices.DOD: {
                    "batch_prefix": LeadneuronGroupIds.G5K_RUN_DC_DOD,
                    "input_table_query": f"select input "
                    f"from {config['g5k_schema']}.{G5kIntermediates.DataCliniq.DOMAIN_OUTLIER_DETECTION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.G5K_RUN_DC_DOD,
                    "dependencies": [
                        DatacliniqMicroservices.CNN,
                        DatacliniqMicroservices.UNP,
                    ],
                },
                DatacliniqMicroservices.POD: {
                    "batch_prefix": LeadneuronGroupIds.G5K_RUN_DC_POD,
                    "input_table_query": f"select input "
                    f"from {config['g5k_schema']}.{G5kIntermediates.DataCliniq.PHONE_OUTLIER_DETECTION_INPUT}",
                    "task_group_id": LeadneuronGroupIds.G5K_RUN_DC_POD,
                    "dependencies": [
                        DatacliniqMicroservices.CNN,
                        DatacliniqMicroservices.PNN,
                    ],
                },
            },
            "prepare_dc_microservices_input_job": {
                "job_id": config["g5k_prepare_dc_microservices_input_job_id"],
                "job_name": f"{G5kDbtJobs.PREPARE_DC_MICROSERVICES_INPUT}",
            },
            "process_entities_job": {
                "job_id": config["g5k_process_companies_and_offices"],
                "job_name": f"{G5kDbtJobs.PROCESS_ENTITIES}",
            },
        }
