from rhetorik.config.leadneuron import ApprovalConfig
from rhetorik.sensors.helpers.rhetorik_helper_sensor import (
    RhetorikHelperWaitForApproval,
)

TIME_OUT = 3600 * 12


def approval_operator(
    data: ApprovalConfig, snowflake_conn_id: str = None
) -> RhetorikHelperWaitForApproval:
    return RhetorikHelperWaitForApproval(
        task_id=data.name, poke_interval=data.interval, timeout=TIME_OUT
    )
