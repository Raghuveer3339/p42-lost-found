"""AWS clients, created lazily and cached so warm Lambda invocations reuse them."""
import os

import boto3

_cache = {}


def _get(name, factory):
    if name not in _cache:
        _cache[name] = factory()
    return _cache[name]


def ddb_resource():
    return _get("ddb_resource", lambda: boto3.resource("dynamodb"))


def ddb_client():
    return _get("ddb_client", lambda: boto3.client("dynamodb"))


def sqs_client():
    return _get("sqs_client", lambda: boto3.client("sqs"))


def ses_client():
    return _get("ses_client", lambda: boto3.client("ses"))


def table(env_name):
    """The DynamoDB table whose name is stored in the given environment variable."""
    return ddb_resource().Table(os.environ[env_name])


def reset():
    """Used by tests to drop cached clients."""
    _cache.clear()
