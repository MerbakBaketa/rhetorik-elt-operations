"""SQS class"""

import json
import logging
from dataclasses import dataclass
from datetime import datetime

import boto3
from botocore.exceptions import ClientError
from utils.aws.boto3_wrapper import boto3_connection
from utils.aws.sqs_utils import DecimalEncoder


@dataclass
class SQSWrapper:
    """SQS wrapper implementation"""

    def __init__(self, queue_url: str, region: str = "us-east-1") -> None:
        self.queue_url: str = queue_url
        self.sqs_client = boto3_connection(boto3.client, "sqs", region)

    def push(self, message: dict) -> None:
        """Push a message to the queue"""
        try:
            response = self.sqs_client.send_message(
                QueueUrl=self.queue_url,
                MessageBody=json.dumps(message, ensure_ascii=False, cls=DecimalEncoder),
                MessageAttributes={
                    "timestamp": {
                        "DataType": "String",
                        "StringValue": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    }
                },
            )
            logging.debug("SQS send_message response: %s", response)
        except ClientError as error:
            logging.error(error)
