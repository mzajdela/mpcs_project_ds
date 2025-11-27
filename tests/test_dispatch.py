import time
import json
import pytest
import subprocess
import requests
from multiprocessing import Process
from common.encode import serialize, deserialize
from tests.temp_pull_worker import start_temp_pull_worker
from tests.temp_push_worker import start_temp_push_worker
from dispatcher.local import run_local_dispatcher
from dispatcher.pull import run_pull_dispatcher
from dispatcher.push import run_push_dispatcher
"""
note to future self:
all tests assume:
    - Redis is running on localhost:6379
    - API server is running on 127.0.0.1:8000
    - dispatcher processes are started inside tests
"""


#helpers
def start_local_dispatcher():
    # start the local dispatcher in a child process  
    p = Process(target=run_local_dispatcher, args=(4,))
    p.daemon = False
    p.start()
    
    #give it time to start
    time.sleep(0.5)
    return p


def start_pull_dispatcher():
    # start the pull dispatcher in a child process
    p = Process(target=run_pull_dispatcher, args=(5555,))
    p.daemon = False
    p.start()
    
    #again, give it time to start
    time.sleep(0.5)
    return p


def start_push_dispatcher():
    # start the push dispatcher in a child process
    p = Process(target=run_push_dispatcher, args=(5556,))
    p.daemon = True
    p.start()
    
    #give it time to start
    time.sleep(0.5)
    return p


def register_test_function():
    """a simple add() function for API."""
    def add(x, y):
        return x + y

    payload = serialize(add)

    data = {"name": "add",
        "fn_payload": payload}
    
    r = requests.post("http://127.0.0.1:8000/register_function", json=data)
    
    assert r.status_code == 200
    return r.json()["function_id"]


def execute_test_function(function_id, args):
    """
    Execute a registered function with given args.
    """
    serialized_args = serialize(args)
    
    data = {"function_id": function_id,
        "payload": serialized_args}
    
    r = requests.post("http://127.0.0.1:8000/execute_function", json=data)
    
    assert r.status_code == 200
    return r.json()["task_id"]


def wait_for_task_result(task_id, timeout=5):
    """
    Keep waiting for task result until either complete or timeout
    """
    start = time.time()
    
    while time.time() - start < timeout:
        res = requests.get(f"http://127.0.0.1:8000/result/{task_id}")
        body = res.json()
        
        # check status
        if body["status"] == "COMPLETE":
            return deserialize(body["result"])
        if body["status"] == "FAILED":
            return ("FAILED", body["result"])
        time.sleep(0.1)
        
    return None


#local dispatcher tests
def test_local_dispatcher_basic():
    disp = start_local_dispatcher()

    fn_id = register_test_function()
    task_id = execute_test_function(fn_id, [2, 3])

    result = wait_for_task_result(task_id)
    assert result == 5, f"Expected 5, got {result}"

    disp.terminate()
    disp.join()


def test_local_dispatcher_multiple_tasks():
    disp = start_local_dispatcher()

    fn_id = register_test_function()

    tasks = []
    for i in range(5):
        tasks.append(execute_test_function(fn_id, [i, i]))

    results = []
    for tid in tasks:
        r = wait_for_task_result(tid)
        results.append(r)

    assert results == [0, 2, 4, 6, 8]

    disp.terminate()
    disp.join()


#pull mode tests
def test_pull_dispatcher_basic():
    """
    Will pull dispatcher end to end, if a pull worker is running.
    """
    disp = start_pull_dispatcher()

    worker = Process(target=start_temp_pull_worker, args=(5555,))
    worker.start()

    fn_id = register_test_function()
    task_id = execute_test_function(fn_id, [10, 15])

    result = wait_for_task_result(task_id, timeout=8)
    assert result == 25

    disp.terminate()
    disp.join()


def test_pull_dispatcher_many_tasks():
    """Tests multiple tasks."""
    disp = start_pull_dispatcher()

    fn_id = register_test_function()
    task_ids = [execute_test_function(fn_id, [i, 100]) for i in range(6)]

    results = [wait_for_task_result(t) for t in task_ids]
    assert results == [100 + i for i in range(6)]

    disp.terminate()
    disp.join()


#push tests
def test_push_dispatcher_basic():
    disp = start_push_dispatcher()

    worker = Process(target=start_temp_push_worker, args=(5556, 5557))
    worker.start()

    fn_id = register_test_function()
    task_id = execute_test_function(fn_id, [7, 8])

    result = wait_for_task_result(task_id, timeout=8)
    assert result == 15

    disp.terminate()
    disp.join()

def test_push_dispatcher_worker_failure():
    """
    Fault tolerance test!
    Follows this framework:
        - start a push worker
        - submit a task
        - kill the worker mid-work
        - assert status is classified as FAILED
    """
    disp = start_push_dispatcher()

    fn_id = register_test_function()
    task_id = execute_test_function(fn_id, [100, 200])

    # TODO: after dispatching, kill the worker process
    #should be editted after we add heartbeat detection in dispatcher

    #wait for dispatcher to detect missing heartbeats
    status = requests.get(f"http://127.0.0.1:8000/status/{task_id}").json()
    assert status["status"] in ["FAILED"], "Task should fail if worker dies."

    disp.terminate()
    disp.join()
