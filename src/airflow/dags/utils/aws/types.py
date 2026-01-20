"""api custom types"""

from dataclasses import dataclass


@dataclass
class AppResponse:
    """App Response"""

    data: dict
    failed: bool = False
    message: str = None
    http_status_code: int = 500


@dataclass
class FieldValue:
    """Field data"""

    field: str
    value: any
