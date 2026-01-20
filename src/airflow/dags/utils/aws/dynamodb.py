"""Manage access to Dynamo DB"""

import logging
import os
from typing import Any

import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.table import TableResource
from utils.aws.boto3_wrapper import boto3_connection
from utils.aws.types import AppResponse, FieldValue


def get_dynamodb_table_resource(table: str) -> TableResource:
    """Returns a DynamoDB resource for the table"""

    dynamodb = boto3_connection(
        boto3.resource, "dynamodb", os.getenv("REGION", "us-east-1")
    )
    return dynamodb.Table(table)


class DynamodbWrapper:
    """dynamo db wrapper"""

    def get_item(self, table: str, field_id: FieldValue) -> dict[str, Any]:
        """Gets an item from Dynamo DB table"""
        return get_dynamodb_table_resource(table).get_item(
            Key={field_id.field: field_id.value}
        )

    def insert_data_dynamodb(self, item: dict, table: str):
        """insert data into a dynamodb table"""
        response = get_dynamodb_table_resource(table).put_item(Item=item)
        logging.debug(response)

        if response["ResponseMetadata"]["HTTPStatusCode"] != 200:
            logging.info(response["ResponseMetadata"]["HTTPStatusCode"])

    def get_items_by_index(
        self, table: str, key: FieldValue, index: str
    ) -> dict[str, Any]:
        """Gets items from Dynamo DB table"""
        return get_dynamodb_table_resource(table).query(
            IndexName=index, KeyConditionExpression=Key(key.field).eq(key.value)
        )

    def update_data(self, table: str, key_field: FieldValue, data: dict) -> AppResponse:
        """Update dynamodb data for a given table"""

        response = get_dynamodb_table_resource(table).update_item(
            Key={key_field.field: key_field.value},
            UpdateExpression=self.__build_update_expression(data),
            ExpressionAttributeValues=self.__build_expression_attributtes_values(data),
            ExpressionAttributeNames=self.__build_expression_attributtes_names(data),
        )

        status_code = response["ResponseMetadata"]["HTTPStatusCode"]

        if status_code == 200:
            return AppResponse(data={})

        logging.error("dynamodb update error: %s", response)
        return AppResponse(data={}, failed=True, message="Internal Server Error.")

    def __build_expression_attributtes_values(self, data: dict) -> dict:
        """Build expression attributes values"""
        return dict(map(lambda x: (f":{x[0]}", x[1]), data.items()))

    def __build_update_expression(self, data: dict) -> str:
        """Build update expression"""
        data_transformed = [f"#{key}=:{key}" for key in data.keys()]
        return f"""set {", ".join(data_transformed)}"""

    def __build_expression_attributtes_names(self, data: dict) -> dict:
        """Build attributes names expression"""
        return dict(map(lambda key: (f"#{key}", key), data.keys()))
