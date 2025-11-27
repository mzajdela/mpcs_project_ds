import zmq
import time
from common.encode import deserialize, serialize
from common.redis_support import update_status
from common.data_formatting import CurrStatus


def start_temp_pull_worker(port: int = 5555):
    """
    temp pull worker for tests, will:
        - request tasks from dispatcher
        - send results back to dispatcher
    """
    ctx = zmq.Context()
    socket = ctx.socket(zmq.REQ)
    socket.connect(f"tcp://127.0.0.1:{port}")


    while True:
        #indicate ready for work
        socket.send_json({"type": "READY"})

        msg = socket.recv_json()

        #if nothing available, wait and try again
        if msg.get("no_task"):
            time.sleep(0.05)
            continue

        #error case
        if "task_id" not in msg:
            print("worker got unknown message:", msg)
            continue

        #unpack message
        task_id = msg["task_id"]
        fn_payload = msg["fn_payload"]
        args = deserialize(msg["args"])

        #mark task as running
        update_status(task_id, CurrStatus.RUNNING)

        try:
            #execute and get result
            fn = deserialize(fn_payload)
            result = fn(*args)

            #send result back to dispatcher
            socket.send_json({"type": "RESULT",
                              "task_id": task_id,
                              "result": serialize(result),})

        #error handling
        except Exception:
            #mark task as failed, note error
            update_status(task_id, CurrStatus.FAILED)
            socket.send_json({"type": "RESULT","task_id": task_id,"error": True,})

        #wait, get ack from dispatcher, before next loop
        socket.recv_json()
