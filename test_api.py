import requests
from common.encode import serialize

BASE = "http://127.0.0.1:8000"

def add(x, y): return x + y
serialized_func = serialize(add)

register_result = requests.post(f"{BASE}/register_function", json={"name":"add", "fn_payload":serialized_func})

print(register_result.json())


serialized_result = serialize((3, 5))


exec_result = requests.post(f"{BASE}/execute_function", json={"function_id":register_result.json()["function_id"], "payload":serialized_result}) #fn_payload changed to payload

print(exec_result.json())

status_result = requests.get(f"{BASE}/status/{exec_result.json()['task_id']}")
print(status_result.json())

result_result = requests.get(f"{BASE}/result/{exec_result.json()['task_id']}")

print(result_result.json())