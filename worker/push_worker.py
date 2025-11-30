import sys
import time
import zmq
import multiprocessing
import uuid
from common.encode import deserialize, serialize

HEARTBEAT_INTERVAL = .2

def execute_task(task):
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


def run_push_worker(num_workers: int, dispatcher_url: str):
    ctx = zmq.Context()

    worker_id = str(uuid.uuid4()).encode()

    socket = ctx.socket(zmq.DEALER)
    socket.setsockopt(zmq.IDENTITY, worker_id)
    socket.connect(dispatcher_url)

    pool = multiprocessing.Pool(processes=num_workers)

    last_heartbeat = 0
    pending = {}

    socket.send_json({"type": "REGISTER"})

    poller = zmq.Poller()
    poller.register(socket, zmq.POLLIN)

    while True:
        now = time.time()

        if now - last_heartbeat > HEARTBEAT_INTERVAL:
            socket.send_json({"type": "HEARTBEAT"})
            last_heartbeat = now

        socks = dict(poller.poll(timeout=50))

        if socket in socks:
            msg = socket.recv_json()

            if msg.get("type") == "TASK":
                task_id = msg["task_id"]
                async_result = pool.apply_async(execute_task, (msg,))
                pending[task_id] = async_result

        finished = []
        for task_id, async_result in pending.items():
            if async_result.ready():
                result = async_result.get()
                socket.send_json(result)
                finished.append(task_id)

        for task_id in finished:
            pending.pop(task_id)

        time.sleep(0.01)


if __name__ == "__main__":
    num_workers = int(sys.argv[1])
    dispatcher_url = sys.argv[2]
    run_push_worker(num_workers, dispatcher_url)
