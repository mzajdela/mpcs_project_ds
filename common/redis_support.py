#for more on redis: seciton 1.3 of project description
import redis, json
from common.data_formatting import CurrStatus
r = redis.Redis(host="localhost", port=6379, decode_responses=True)


#Depecrated these functions in favor of the ones below
# def store(id, data):
#     r.set(f"task:{id}", json.dumps(data))

# def receive(id):
#     return json.loads(r.get(f"task:{id}"))

def register_func(function_id, name, fn_payload):
    """
    Registers functions to redis
    """
    data = {"function_id":function_id, "name":name, "fn_payload":fn_payload}
    r.set(f"func:{function_id}", json.dumps(data))

def get_func(function_id):
    """
    Gets functions from redis
    """
    return json.loads(r.get(f"func:{function_id}"))

def register_task(task_id, function_id, fn_payload, param_payload):
    """
    Registers tasks to redis
    """
    data = {"task_id":task_id, "function_id":function_id, "fn_payload":fn_payload, "param_payload":param_payload, "status":CurrStatus.QUEUED.value, "result":None, "worker":None}
    r.set(f"task:{task_id}", json.dumps(data))

def get_task(task_id):
    """
    Gets tasks from redis
    """
    return json.loads(r.get(f"task:{task_id}"))

def update_status(task_id, status, worker=None):
    """
    Updates the status of the task
    """
    task = get_task(task_id)
    task["status"] = status.value
    if worker:
        task["worker"] = worker
    r.set(f"task:{task_id}", json.dumps(task))

def save_task_result(task_id, res_payload):
    """
    Saves the results of running the tasks function
    """
    task = get_task(task_id)
    task['result'] = res_payload
    r.set(f"task:{task_id}", json.dumps(task))

def publish_task(task_id):
    """
    Publishes the task to redis
    """
    r.publish("tasks", task_id)