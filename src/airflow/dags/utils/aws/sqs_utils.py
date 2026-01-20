import json
from decimal import Decimal


class DecimalEncoder(json.JSONEncoder):
    """Allow for json.dumps of Decimal type"""

    def default(self, o):
        if isinstance(o, Decimal):
            return float(o)
        return json.JSONEncoder.default(self, o)
