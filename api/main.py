import uuid
import fastapi
from common.encode import serialize, deserialize
from common.redis_support import save_func, get_func, save_task, get_task, update_status, save_task_result,publish_task
from common.data_formatting import CurrStatus
from api.functions import RegisterFn, RegisterFnRep, ExecuteFnReq, ExecuteFnRep, TaskStatusRep, TaskResultRep

app = fastapi.FastAPI()

@app.post("/register_function", response_model=RegisterFnRep)
def register_function(request: RegisterFn):
    function_id = str(uuid.uuid4())

    save_func(function_id, request.name, request.fn_payload)

    return RegisterFnRep(function_id=function_id)

@app.post("/execute_function", response_model=ExecuteFnRep)
def execute_function(request: ExecuteFnReq):
    fn_object = get_func(str(request.function_id))
    task_id = str(uuid.uuid4())
    if fn_object is None:
        raise fastapi.HTTPException(status_code=404, detail="Function not found")
    save_task(task_id, str(request.function_id), fn_object["fn_payload"], request.fn_payload)

    publish_task(task_id)

    return ExecuteFnRep(task_id=task_id)

@app.get("/status/{task_id}", response_model=TaskStatusRep)
def get_status(task_id):
    task = get_task(task_id)

    return TaskStatusRep(task_id = task_id, status = task["status"])


@app.get("/result/{task_id}", response_model=TaskResultRep)
def get_result(task_id):
    task = get_task(task_id)

    return TaskResultRep(task_id = task_id, status = task["status"], result = task["result"])