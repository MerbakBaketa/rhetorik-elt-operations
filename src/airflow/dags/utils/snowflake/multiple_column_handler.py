from typing import Dict, List

from snowflake.connector.cursor import SnowflakeCursor


def multiple_column_handler(cursor: SnowflakeCursor) -> List[Dict]:
    return [row for row in cursor]
