from datetime import datetime


def convert_datetime_string(value: datetime):
    try:
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")
    except ValueError:
        return value.strftime("%Y-%m-%d %H:%M:%S")
