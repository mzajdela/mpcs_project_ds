import redis, json
from pydantic import BaseModel
import uuid


class RegisterFn(BaseModel):
    name: str
    fn_payload: str
class RegisterFnRep(BaseModel):
    function_id: uuid.UUID


class ExecuteFnReq(BaseModel):
    function_id: uuid.UUID
    fn_payload: str
class ExecuteFnRep(BaseModel):
    task_id: uuid.UUID

class TaskStatusRep(BaseModel):
    task_id: uuid.UUID
    status: str

class TaskResultRep(BaseModel):
    task_id: uuid.UUID
    status: str
    result: str | None
