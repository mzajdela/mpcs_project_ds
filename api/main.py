import uuid
import fastapi
from common.encode import serialize, deserialize
from common.redis_support import register_func, get_func, register_task, get_task, update_status, save_task_result,publish_task
from common.data_formatting import CurrStatus
from api.functions import RegisterFn, RegisterFnRep, ExecuteFnReq, ExecuteFnRep, TaskStatusRep, TaskResultRep

app = fastapi.FastAPI()

@app.post("/register_function", response_model=RegisterFnRep)
def register_function(request: RegisterFn):
    """
    Generates a new function_id
    Registers the functions to Redis
    Returns assigned function_id
    """
    function_id = str(uuid.uuid4())

    register_func(function_id, request.name, request.fn_payload)

    return RegisterFnRep(function_id=function_id)

@app.post("/execute_function", response_model=ExecuteFnRep)
def execute_function(request: ExecuteFnReq):
    """
    Creates tasks to be executed
    Checks for a registered function by it's function_id
    Generates a new task_id
    Stores the function payload and serialized parameter in Redis
    Marks the task as Queued
    Publishes the task to Redis
    Returns the task_id
    """
    fn_object = get_func(str(request.function_id))
    task_id = str(uuid.uuid4())
    if fn_object is None:
        raise fastapi.HTTPException(status_code=404, detail="Function not found")
    register_task(task_id, str(request.function_id), fn_object["fn_payload"], request.payload)      #changed from fn_payload to payload

    publish_task(task_id)

    return ExecuteFnRep(task_id=task_id)

@app.get("/status/{task_id}", response_model=TaskStatusRep)
def get_status(task_id):
    """
    Grabs the current status of a task from Redis
    """
    task = get_task(task_id)
    
    #added in check for None
    if task is None:
        raise fastapi.HTTPException(status_code=404, detail="Task not found")

    return TaskStatusRep(task_id=task_id, status=task["status"])



@app.get("/result/{task_id}", response_model=TaskResultRep)
def get_result(task_id):
    """
    Grabs the current status and result of a task from Redis
    """
    task = get_task(task_id)
    
    #added in check for None
    if task is None:
        raise fastapi.HTTPException(status_code=404, detail="Task not found")
    #failed function fault tolerance logic
    if task["status"] == CurrStatus.COMPLETE:
        return TaskResultRep(task_id = task_id, status = task["status"], result = task["result"])
    if task["status"] == CurrStatus.FAILED:
        result = deserialize(task["result"])
        result = f"{type(result).__name__}: {result}"

    else:
        result = None
    return TaskResultRep(task_id = task_id, status = task["status"], result = result)