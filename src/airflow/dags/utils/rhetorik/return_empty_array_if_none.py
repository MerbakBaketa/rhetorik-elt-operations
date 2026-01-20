from typing import Dict, List


def return_empty_array_if_none(data: Dict = None) -> List:
    return data if data is not None else []
