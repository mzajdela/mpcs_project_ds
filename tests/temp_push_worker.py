import zmq
import time
from common.encode import deserialize, serialize
from common.redis_support import save_task_result, update_status
from common.data_formatting import CurrStatus


def start_temp_push_worker(task_port=5556, result_port=5557):
    """
    temp push worker for tests, will:
      - pull tasks from dispatcher
      - push results to dispatcher
    """

    ctx = zmq.Context()

    task_socket = ctx.socket(zmq.PULL)
    task_socket.connect(f"tcp://127.0.0.1:{task_port}")

    result_socket = ctx.socket(zmq.PUSH)
    result_socket.connect(f"tcp://127.0.0.1:{result_port}")

    while True:
        #get task from dispatcher
        msg = task_socket.recv_json()

        #unpack message
        task_id = msg["task_id"]
        fn_payload = msg["fn_payload"]
        args = deserialize(msg["args"])

        update_status(task_id, CurrStatus.RUNNING)

        #execute function and handle result
        try:
            fn = deserialize(fn_payload)
            result = fn(*args)

            save_task_result(task_id, result)
            update_status(task_id, CurrStatus.COMPLETE)

            #send result back to dispatcher
            result_socket.send_json({"task_id": task_id, "result": serialize(result)})

        #error handling
        except Exception:
            update_status(task_id, CurrStatus.FAILED)

            result_socket.send_json({"task_id": task_id, "error": True})
