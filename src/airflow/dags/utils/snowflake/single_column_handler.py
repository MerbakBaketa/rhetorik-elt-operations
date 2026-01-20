from typing import Dict, List

from snowflake.connector.cursor import SnowflakeCursor


def single_column_handler(cursor: SnowflakeCursor) -> List[Dict]:
    values = [col1[0] for col1 in cursor]
    columns = [col[0] for col in cursor.description]

    return [{columns[0]: value} for value in values]
