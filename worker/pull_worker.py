import sys
import time
import zmq
import multiprocessing
from common.encode import deserialize, serialize


def execute_task(task):
    '''
    Execute a single task payload
    '''
    try:
        fn = deserialize(task["fn_payload"])
        args = deserialize(task["args"])
        result = fn(*args)
        return {
            "type": "RESULT",
            "task_id": task["task_id"],
            "result": serialize(result),
        }
    except Exception as e:
        return {
            "type": "RESULT",
            "task_id": task["task_id"],
            "error": serialize(e),
        }


def run_pull_worker(num_workers: int, dispatcher_url: str):
    '''
    Pull worker:
    Requests tasks from dispatcher
    Executes tasks and returns results
    '''
    ctx = zmq.Context()
    socket = ctx.socket(zmq.REQ)
    socket.connect(dispatcher_url)

    #register with dispatcher
    socket.send_json({"type": "REGISTER"})
    socket.recv_json()

    pool = multiprocessing.Pool(processes=num_workers)

    while True:
        #request task from dispatcher
        socket.send_json({"type": "READY"})
        msg = socket.recv_json()

        #check if no tasks available
        if msg.get("no_task"):
            time.sleep(0.05)
            continue

        if "task_id" not in msg:
            continue

        #execute task and get result
        async_result = pool.apply_async(execute_task, (msg,))
        result = async_result.get()

        #send result back to dispatcher
        socket.send_json(result)
        socket.recv_json()


if __name__ == "__main__":

    num_workers = int(sys.argv[1])
    dispatcher_url = sys.argv[2]

    run_pull_worker(num_workers, dispatcher_url)
