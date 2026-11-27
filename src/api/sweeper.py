"""Scheduled function (EventBridge): republishes events stuck in PENDING_PUBLISH."""
import admin
from common import logger


@logger.inject_lambda_context(clear_state=True)
def lambda_handler(event, context):
    return admin.sweep()
