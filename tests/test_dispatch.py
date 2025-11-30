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
import os
from tests.test_funcs import add, delayed_add, bad_func
PROJECT_ROOT = os.path.dirname(os.path.dirname(__file__))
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
    p.daemon = False
    p.start()
    
    #give it time to start
    time.sleep(0.5)
    return p


def register_test_function(delayed=False):
    """a simple add() function for API."""
    if delayed:
        payload = serialize(delayed_add)
    else:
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

def start_real_pull_worker():
    return subprocess.Popen(
        ["python", "-m", "worker.pull_worker", "2", "tcp://localhost:5555"],
        cwd=PROJECT_ROOT,
        env=os.environ.copy(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

def start_real_push_worker():
    return subprocess.Popen(
        [
            "python", "-m", "worker.push_worker", "2", "tcp://localhost:5556", "tcp://localhost:5557",
        ],
        cwd=PROJECT_ROOT,
        env=os.environ.copy(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

def register_test_function_raises_exception():

    payload = serialize(bad_func)

    data = {
        "name": "bad_func",
        "fn_payload": payload,
    }

    r = requests.post(
        "http://127.0.0.1:8000/register_function",
        json=data
    )

    assert r.status_code == 200
    return r.json()["function_id"]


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
    worker = start_real_pull_worker()

    fn_id = register_test_function()
    task_id = execute_test_function(fn_id, [10, 15])

    result = wait_for_task_result(task_id, timeout=8)
    assert result == 25

    worker.terminate()
    worker.wait()
    disp.terminate()
    disp.join()


def test_pull_dispatcher_many_tasks():
    """Test Multiple Tasks"""
    disp = start_pull_dispatcher()
    worker = start_real_pull_worker()

    fn_id = register_test_function()
    task_ids = [execute_test_function(fn_id, [i, 100]) for i in range(6)]

    results = [wait_for_task_result(t) for t in task_ids]
    assert results == [100 + i for i in range(6)]

    worker.terminate()
    worker.wait()
    disp.terminate()
    disp.join()



#push tests
def test_push_dispatcher_basic():
    disp = start_push_dispatcher()

    worker = start_real_push_worker()
    time.sleep(1)

    fn_id = register_test_function()
    task_id = execute_test_function(fn_id, [7, 8])

    result = wait_for_task_result(task_id, timeout=8)
    assert result == 15
    worker.terminate()
    worker.wait()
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

    fn_id = register_test_function(delayed=True)
    
    worker = start_real_push_worker()
    time.sleep(0.5)
    task_id = execute_test_function(fn_id, [100, 200])

    start = time.time()
    while time.time() - start < 2:
        status = requests.get(f"http://127.0.0.1:8000/status/{task_id}").json()
        if status["status"] == "RUNNING":
            break
        time.sleep(0.1)
    # after dispatching, kill the worker process
  
    worker.terminate()
    worker.wait()
    time.sleep(3) #wait for dispatcher to detect missing heartbeats
    
    status = requests.get(f"http://127.0.0.1:8000/status/{task_id}").json()
    assert status["status"] in ["FAILED"], "Task should fail if worker dies."

    disp.terminate()
    disp.join()

def test_failed_function_exception_propagation():
    disp = start_local_dispatcher()
    fn_id = register_test_function_raises_exception()
    task_id = execute_test_function(fn_id, [])

    result = wait_for_task_result(task_id)
    assert result[0] == "FAILED"
    assert "ZeroDivisionError" in str(result[1])
    disp.terminate()
    disp.join()
