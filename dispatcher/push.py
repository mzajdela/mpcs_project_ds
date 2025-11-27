import redis
import zmq
import time
from common.redis_support import get_task, update_status, save_task_result
from common.data_formatting import CurrStatus
from common.encode import serialize, deserialize


def run_push_dispatcher(task_port=5556, result_port=5557):
    """
    Push dispatcher:
    Pushes tasks to workers
    Pulls results from workers
    """

    r = redis.Redis(host="localhost", port=6379, decode_responses=True)

    ctx = zmq.Context()

    #pull from here
    task_socket = ctx.socket(zmq.PUSH)
    task_socket.bind(f"tcp://*:{task_port}")

    #will push to here
    result_socket = ctx.socket(zmq.PULL)
    result_socket.bind(f"tcp://*:{result_port}")

    print(f"Push dispatcher: push on {task_port}, pull on {result_port}")

    pubsub = r.pubsub()
    pubsub.subscribe("tasks")

    pending_tasks: list[str] = []

    while True:
        #read new tasks from redis
        msg = pubsub.get_message()
        
        #check for new tasks
        if msg and msg["type"] == "message":
            task_id = msg["data"]
            pending_tasks.append(task_id)
            print(f"push dispatcher queued task {task_id}")

        #send tasks to workers
        if pending_tasks:
            task_id = pending_tasks.pop(0)
            task_obj = get_task(task_id)

            # send task if xists
            if task_obj:
                update_status(task_id, CurrStatus.RUNNING)

                task_socket.send_json({"task_id": task_id,
                                    "fn_payload": task_obj["fn_payload"],
                                    "args": task_obj["param_payload"],})

                print(f"push dispatcher pushed task {task_id} to workers")

        #recieve results from workers
        if result_socket.poll(timeout=10):
            worker_msg = result_socket.recv_json()
            task_id = worker_msg["task_id"]

            # process result
            if worker_msg.get("error"):
                update_status(task_id, CurrStatus.FAILED)
            else:
                save_task_result(task_id, worker_msg["result"])
                update_status(task_id, CurrStatus.COMPLETE)

            print(f"push dispatcher stored result for {task_id}")

        time.sleep(0.05)
