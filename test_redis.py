from common.redis_support import (
    register_func, get_func,
    register_task, get_task,
    update_status, save_task_result,
    publish_task
)
from common.encode import serialize
from common.data_formatting import CurrStatus

import time
import redis
import uuid

sub = redis.Redis(host="localhost", port=6379, decode_responses=True).pubsub()
sub.subscribe("tasks")


function_id = str(uuid.uuid4())

register_func(function_id, "func_data", "func_payload")

print(get_func(function_id))


task_id = str(uuid.uuid4())

register_task(task_id, function_id, "func_payload", "param_payload")

print(get_task(task_id))

status = CurrStatus("RUNNING")
update_status(task_id, status, worker=None)

print(get_task(task_id))

save_task_result(task_id, "res_payload")

print(get_task(task_id))

publish_task(task_id)


print(sub.get_message(timeout=2))
