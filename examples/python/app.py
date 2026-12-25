"""Says who it is and what an earlier request left behind: nothing, on mayfly."""

import json
import os
import random
import time
import uuid

STARTED = time.time()
served = 0


def handler(event, context):
    global served
    served += 1
    left = os.path.exists("/tmp/left-behind")
    open("/tmp/left-behind", "w").write(json.dumps(event))
    print("event:", json.dumps(event))
    return {
        "hello": event.get("name", "world"),
        "served": served,
        "found_left_behind": left,
        "uuid4": str(uuid.uuid4()),
        "random": random.random(),
        "started_s_ago": round(time.time() - STARTED, 3),
        "remaining_ms": context.get_remaining_time_in_millis(),
        "request_id": context.aws_request_id,
    }
