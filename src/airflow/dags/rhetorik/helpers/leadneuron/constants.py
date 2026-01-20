class LeadneuronGroupIds:
    ALL_SOURCES_ASSEMBLY: str = "ln_assemble_companies_and_offices"
    RAMPEDUP_RUN_DC_UNP: str = "rampedup_run_dc_unp"
    RAMPEDUP_RUN_DC_CNN: str = "rampedup_run_dc_cnn"
    RAMPEDUP_RUN_DC_PNN: str = "rampedup_run_dc_pnn"
    RAMPEDUP_RUN_DC_DOD: str = "rampedup_run_dc_dod"
    RAMPEDUP_RUN_DC_POD: str = "rampedup_run_dc_pod"
    RAMPEDUP_RUN_DC_APAR: str = "rampedup_run_dc_apar"
    RAMPEDUP_RUN_DC_LN: str = "rampedup_run_dc_ln"

    INFOBEL_RUN_DC_UNP: str = "infobel_run_dc_unp"
    INFOBEL_RUN_DC_CNN: str = "infobel_run_dc_cnn"
    INFOBEL_RUN_DC_PNN: str = "infobel_run_dc_pnn"
    INFOBEL_RUN_DC_DOD: str = "infobel_run_dc_dod"
    INFOBEL_RUN_DC_POD: str = "infobel_run_dc_pod"
    INFOBEL_RUN_DC_APAR: str = "infobel_run_dc_apar"
    INFOBEL_RUN_DC_LN: str = "infobel_run_dc_ln"

    G5K_RUN_DC_CNN: str = "g5k_run_dc_cnn"
    G5K_RUN_DC_UNP: str = "g5k_run_dc_unp"
    G5K_RUN_DC_PNN: str = "g5k_run_dc_pnn"
    G5K_RUN_DC_DOD: str = "g5k_run_dc_dod"
    G5K_RUN_DC_POD: str = "g5k_run_dc_pod"

    RUN_RAMPEDUP_COMPLETE_PROCESSING: str = "run_rampedup_complete_processing"
    RUN_INFOBEL_COMPLETE_PROCESSING: str = "run_infobel_complete_processing"
    RUN_G5K_COMPLETE_PROCESSING: str = "run_g5k_complete_processing"
    RUN_COMPANIES_DEDUPLICATION: str = "run_companies_deduplication"
    RUN_OFFICES_DEDUPLICATION: str = "run_offices_deduplication"
    PREPARE_DC_MICROSERVCES_INPUT: str = "prepare_dc_microservices_input"
    RUN_PROCESSING: str = "run_processing"
    PROCESS_REP_IDS: str = "process_rep_ids"


class LeadneuronTaskIDs:
    CHECK_FOR_NEW_RECORDS: str = "check_for_new_records"
    CHECK_FOR_JBT_PROCESSED: str = "check_for_jbt_processed"
