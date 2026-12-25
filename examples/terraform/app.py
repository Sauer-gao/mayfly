import os


def handler(event, context):
    return f"{os.environ['GREETS']} from {context.memory_limit_in_mb} MB"
