import redis, json
from pydantic import BaseModel, JsonValue
import uuid


class RegisterFn(BaseModel):
    name: str
    fn_payload: str
class RegisterFnRep(BaseModel):
    function_id: uuid.UUID


class ExecuteFnReq(BaseModel):
    function_id: uuid.UUID
    payload: str                #changed from fn_payload to payload
class ExecuteFnRep(BaseModel):
    task_id: uuid.UUID

class TaskStatusRep(BaseModel):
    task_id: uuid.UUID
    status: str

class TaskResultRep(BaseModel):
    task_id: uuid.UUID
    status: str
    result:  str | None
