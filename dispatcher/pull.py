import redis
import zmq
import time
from common.redis_support import get_task, update_status, save_task_result
from common.data_formatting import CurrStatus


def run_pull_dispatcher(port=5555):
    '''
    Pull dispatcher:
    Receives requests from workers
    Sends tasks to workers
    Receives results from workers
    '''
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)

    ctx = zmq.Context()
    socket = ctx.socket(zmq.REP)
    socket.bind(f"tcp://*:{port}")

    print(f"pull dispatcher listening on {port}")

    #subscribe to channel
    pubsub = r.pubsub()
    pubsub.subscribe("tasks")

    task_queue: list[str] = []

    while True:

        #check for new tasks
        msg = pubsub.get_message()
        if msg and msg["type"] == "message":
            task_id = msg["data"]
            task_queue.append(task_id)
            print(f"[pull dispatcher] queued task {task_id}")

        #handling messagees
        if socket.poll(timeout=100):  
            # this means worker has contacted us
            worker_msg = socket.recv_json()

            #task requested from worker
            if worker_msg.get("type") == "READY":

                if not task_queue:
                    #no tasks to give, so we tell worker to wait
                    socket.send_json({"no_task": True})
                    continue

                #give next task
                task_id = task_queue.pop(0)
                task_obj = get_task(task_id)

                #note that task as running now
                update_status(task_id, CurrStatus.RUNNING)

                #send task to worker
                socket.send_json({"task_id": task_id,
                                "fn_payload": task_obj["fn_payload"],
                                "args": task_obj["param_payload"],})


                #receive worker result 
                result_msg = socket.recv_json()

                #process result
                if (not result_msg.get("error")) and ("result" in result_msg):
                    save_task_result(task_id, result_msg["result"])
                    update_status(task_id, CurrStatus.COMPLETE)
                else:
                    update_status(task_id, CurrStatus.FAILED)

                #ack to reopen REQ/REP cycle
                socket.send_json({"ack": True})
                continue

            #some error handling case
            # if worker sends result without being given a task
            elif worker_msg.get("type") == "RESULT":
                task_id = worker_msg["task_id"]

                if (not worker_msg.get("error")) and ("result" in worker_msg):
                    save_task_result(task_id, worker_msg["result"])
                    update_status(task_id, CurrStatus.COMPLETE)
                else:
                    update_status(task_id, CurrStatus.FAILED)

                socket.send_json({"ack": True})
                continue

            #unknown message type
            else:
                socket.send_json({"unknown": True})

        #waiting before checking for new tasks
        time.sleep(0.05)
